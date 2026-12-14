/**
 * Storage layer. `DirectStore` talks to DynamoDB; `TransactionStore` buffers
 * writes on top of it and commits them with TransactWriteItems.
 */
import {
  DescribeTableCommand,
  ResourceNotFoundException,
  type DynamoDBClient,
} from "@aws-sdk/client-dynamodb";
import {
  BatchGetCommand,
  BatchWriteCommand,
  DeleteCommand,
  DynamoDBDocumentClient,
  GetCommand,
  PutCommand,
  QueryCommand,
  ScanCommand,
  TransactWriteCommand,
  UpdateCommand,
  type TransactWriteCommandInput,
} from "@aws-sdk/lib-dynamodb";
import {
  type Clause,
  type Row,
  ExpressionBuilder,
  canPushDown,
  hasOr,
  isKeyValue,
  matches,
} from "./where.js";

export interface TableMeta {
  name: string;
  /** Partition key attribute of the table (the id column). */
  pk: string;
  pkType: "S" | "N";
  /** Usable GSIs keyed by their partition-key attribute. */
  indexes: Map<string, { indexName: string; type: "S" | "N" }>;
}

export type ScanNotice = (info: { table: string; where: Clause[]; reason: string }) => void;

export interface StoreContext {
  doc: DynamoDBDocumentClient;
  consistentRead: boolean;
  concurrency: number;
  onScan?: ScanNotice;
  /** Extra attributes to add to an item before it is written (e.g. TTL). */
  decorate: (table: string, item: Row) => Row;
  /** Name of the derived TTL attribute, if TTL is enabled. */
  ttlAttribute?: string;
}

export const isConditionalFailure = (e: unknown) =>
  !!e &&
  typeof e === "object" &&
  ((e as any).name === "ConditionalCheckFailedException" ||
    ((e as any).name === "TransactionCanceledException" &&
      ((e as any).CancellationReasons ?? []).some(
        (r: any) => r?.Code === "ConditionalCheckFailed",
      )));

export async function mapLimit<T, R>(items: T[], limit: number, fn: (t: T) => Promise<R>) {
  const out: R[] = new Array(items.length);
  let i = 0;
  const workers = Array.from({ length: Math.min(limit, items.length) }, async () => {
    while (i < items.length) {
      const idx = i++;
      out[idx] = await fn(items[idx]!);
    }
  });
  await Promise.all(workers);
  return out;
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** Remove null / undefined attributes. */
export function compact(row: Row): Row {
  const out: Row = {};
  for (const [k, v] of Object.entries(row)) if (v !== null && v !== undefined) out[k] = v;
  return out;
}

/**
 * Attribute listing the fields that are explicitly null. Null values are not
 * stored as attributes (a GSI key can never be NULL), so this keeps the
 * difference between "null" and "never set" intact.
 */
export const NULLS_ATTR = "_nulls";

const nullFields = (row: Row) =>
  Object.entries(row)
    .filter(([k, v]) => v === null && k !== NULLS_ATTR)
    .map(([k]) => k)
    .sort();

/** Row -> DynamoDB item */
export function encode(row: Row): Row {
  const item = compact(row);
  delete item[NULLS_ATTR];
  const nulls = nullFields(row);
  if (nulls.length) item[NULLS_ATTR] = nulls;
  return item;
}

/** DynamoDB item -> row */
export function decode(item: Row | undefined | null): Row | null {
  if (!item) return null;
  const { [NULLS_ATTR]: nulls, ...row } = item;
  if (Array.isArray(nulls)) for (const k of nulls) if (!(k in row)) row[k] = null;
  return row;
}

const decodeAll = (items: Row[] | undefined) => (items ?? []).map((i) => decode(i)!);

export interface Store {
  meta(table: string): Promise<TableMeta>;
  find(table: string, where: Clause[] | undefined): Promise<Row[]>;
  count(table: string, where: Clause[] | undefined): Promise<number>;
  create(table: string, row: Row): Promise<Row>;
  /** Apply `changes` to an existing row. Returns null if it vanished. */
  patch(table: string, row: Row, changes: Row): Promise<Row | null>;
  remove(table: string, rows: Row[]): Promise<number>;
  /** Delete `row` only if the guarded fields are unchanged. */
  consume(table: string, row: Row, guardFields: string[]): Promise<Row | "conflict" | null>;
  /** Atomically increment / set, guarded by the snapshot of guardFields. */
  increment(
    table: string,
    row: Row,
    guardFields: string[],
    increment: Record<string, number>,
    set: Row | undefined,
  ): Promise<Row | "conflict" | null>;
}

export class DirectStore implements Store {
  private metaCache = new Map<string, Promise<TableMeta>>();
  private warned = new Set<string>();

  constructor(private ctx: StoreContext) {}

  meta(table: string): Promise<TableMeta> {
    let p = this.metaCache.get(table);
    if (!p) {
      p = this.describe(table);
      this.metaCache.set(table, p);
      p.catch(() => this.metaCache.delete(table));
    }
    return p;
  }

  private async describe(table: string): Promise<TableMeta> {
    let res;
    try {
      res = await this.ctx.doc.send(new DescribeTableCommand({ TableName: table }));
    } catch (e) {
      if (e instanceof ResourceNotFoundException || (e as any)?.name === "ResourceNotFoundException") {
        throw new Error(
          `[better-auth-dynamodb] Table "${table}" does not exist. Create it with createTables() or the generated CloudFormation template.`,
        );
      }
      throw e;
    }
    const t = res.Table!;
    const types = new Map(
      (t.AttributeDefinitions ?? []).map((a) => [a.AttributeName!, a.AttributeType as "S" | "N"]),
    );
    const hash = t.KeySchema?.find((k) => k.KeyType === "HASH")?.AttributeName;
    if (!hash) throw new Error(`[better-auth-dynamodb] Table "${table}" has no partition key`);
    if (t.KeySchema!.some((k) => k.KeyType === "RANGE")) {
      throw new Error(
        `[better-auth-dynamodb] Table "${table}" must have a partition key only (no sort key).`,
      );
    }
    const indexes = new Map<string, { indexName: string; type: "S" | "N" }>();
    for (const g of t.GlobalSecondaryIndexes ?? []) {
      if (g.IndexStatus && g.IndexStatus !== "ACTIVE") continue;
      if (g.Projection?.ProjectionType !== "ALL") continue;
      const h = g.KeySchema?.find((k) => k.KeyType === "HASH")?.AttributeName;
      if (!h || indexes.has(h)) continue;
      const type = types.get(h);
      if (type === "S" || type === "N") indexes.set(h, { indexName: g.IndexName!, type });
    }
    const pkType = types.get(hash);
    return { name: table, pk: hash, pkType: pkType === "N" ? "N" : "S", indexes };
  }

  private notifyScan(table: string, where: Clause[], reason: string) {
    if (!this.ctx.onScan) return;
    const key = `${table}|${where.map((w) => `${w.field}:${w.operator}`).join(",")}`;
    if (this.warned.has(key)) return;
    this.warned.add(key);
    this.ctx.onScan({ table, where, reason });
  }

  private keyMatches(type: "S" | "N", v: unknown) {
    return isKeyValue(v) && (type === "S" ? typeof v === "string" : typeof v === "number");
  }

  /** Fetch candidate rows using the cheapest access path, then filter exactly. */
  async find(table: string, where: Clause[] | undefined): Promise<Row[]> {
    const meta = await this.meta(table);
    const w = where ?? [];
    let rows: Row[];

    if (w.length > 0 && !hasOr(w)) {
      const sensitive = w.filter((c) => c.mode !== "insensitive");
      // 1) primary key
      const pkEq = sensitive.find(
        (c) => c.field === meta.pk && c.operator === "eq" && this.keyMatches(meta.pkType, c.value),
      );
      const pkIn = sensitive.find(
        (c) =>
          c.field === meta.pk &&
          c.operator === "in" &&
          Array.isArray(c.value) &&
          c.value.length > 0 &&
          c.value.every((v: unknown) => this.keyMatches(meta.pkType, v)),
      );
      if (pkEq) {
        const r = await this.ctx.doc.send(
          new GetCommand({
            TableName: table,
            Key: { [meta.pk]: pkEq.value },
            ConsistentRead: this.ctx.consistentRead,
          }),
        );
        rows = r.Item ? [decode(r.Item)!] : [];
        return rows.filter((row) => matches(row, w));
      }
      if (pkIn) {
        rows = await this.batchGet(meta, [...new Set(pkIn.value as unknown[])]);
        return rows.filter((row) => matches(row, w));
      }
      // 2) global secondary index
      for (const c of sensitive) {
        const idx = meta.indexes.get(c.field);
        if (!idx) continue;
        if (c.operator === "eq" && this.keyMatches(idx.type, c.value)) {
          rows = await this.queryIndex(meta, idx.indexName, c, [c.value], w);
          return rows.filter((row) => matches(row, w));
        }
        if (
          c.operator === "in" &&
          Array.isArray(c.value) &&
          c.value.length > 0 &&
          c.value.length <= 50 &&
          c.value.every((v: unknown) => this.keyMatches(idx.type, v))
        ) {
          const parts = await mapLimit(
            [...new Set(c.value as unknown[])],
            this.ctx.concurrency,
            (v) => this.queryIndex(meta, idx.indexName, c, [v], w),
          );
          const seen = new Map<unknown, Row>();
          for (const r of parts.flat()) seen.set(r[meta.pk], r);
          return [...seen.values()].filter((row) => matches(row, w));
        }
      }
      // 3) scan with pushed-down filter
      if (w.length) this.notifyScan(table, w, "no usable key or GSI for this where clause");
      rows = await this.scan(table, w.filter(canPushDown));
      return rows.filter((row) => matches(row, w));
    }

    if (w.length) this.notifyScan(table, w, hasOr(w) ? "OR connector" : "no where clause");
    rows = await this.scan(table, []);
    return rows.filter((row) => matches(row, w));
  }

  private async batchGet(meta: TableMeta, ids: unknown[]): Promise<Row[]> {
    const out: Row[] = [];
    const chunks: unknown[][] = [];
    for (let i = 0; i < ids.length; i += 100) chunks.push(ids.slice(i, i + 100));
    await mapLimit(chunks, this.ctx.concurrency, async (chunk) => {
      let keys: Record<string, unknown>[] | undefined = chunk.map((id) => ({ [meta.pk]: id }));
      for (let attempt = 0; keys && keys.length; attempt++) {
        const r = await this.ctx.doc.send(
          new BatchGetCommand({
            RequestItems: {
              [meta.name]: { Keys: keys, ConsistentRead: this.ctx.consistentRead },
            },
          }),
        );
        out.push(...decodeAll(r.Responses?.[meta.name] as Row[]));
        keys = r.UnprocessedKeys?.[meta.name]?.Keys as Record<string, unknown>[] | undefined;
        if (keys?.length) await sleep(Math.min(1000, 25 * 2 ** attempt));
      }
    });
    return out;
  }

  private async queryIndex(
    meta: TableMeta,
    indexName: string,
    keyClause: Clause,
    [value]: unknown[],
    where: Clause[],
  ): Promise<Row[]> {
    const b = new ExpressionBuilder();
    const key = `${b.name(keyClause.field)} = ${b.value(value)}`;
    const filters = where.filter((c) => c !== keyClause && canPushDown(c)).map((c) => b.clause(c));
    const out: Row[] = [];
    let start: Record<string, unknown> | undefined;
    do {
      const r = await this.ctx.doc.send(
        new QueryCommand({
          TableName: meta.name,
          IndexName: indexName,
          KeyConditionExpression: key,
          FilterExpression: filters.length ? filters.join(" AND ") : undefined,
          ExpressionAttributeNames: b.attrNames,
          ExpressionAttributeValues: b.attrValues,
          ExclusiveStartKey: start,
        }),
      );
      out.push(...decodeAll(r.Items as Row[]));
      start = r.LastEvaluatedKey;
    } while (start);
    return out;
  }

  private async scan(table: string, pushdown: Clause[]): Promise<Row[]> {
    const b = new ExpressionBuilder();
    const filters = pushdown.map((c) => b.clause(c));
    const out: Row[] = [];
    let start: Record<string, unknown> | undefined;
    do {
      const r = await this.ctx.doc.send(
        new ScanCommand({
          TableName: table,
          FilterExpression: filters.length ? filters.join(" AND ") : undefined,
          ExpressionAttributeNames: b.attrNames,
          ExpressionAttributeValues: b.attrValues,
          ConsistentRead: this.ctx.consistentRead,
          ExclusiveStartKey: start,
        }),
      );
      out.push(...decodeAll(r.Items as Row[]));
      start = r.LastEvaluatedKey;
    } while (start);
    return out;
  }

  async count(table: string, where: Clause[] | undefined): Promise<number> {
    if (where && where.length) return (await this.find(table, where)).length;
    let n = 0;
    let start: Record<string, unknown> | undefined;
    do {
      const r = await this.ctx.doc.send(
        new ScanCommand({
          TableName: table,
          Select: "COUNT",
          ConsistentRead: this.ctx.consistentRead,
          ExclusiveStartKey: start,
        }),
      );
      n += r.Count ?? 0;
      start = r.LastEvaluatedKey;
    } while (start);
    return n;
  }

  async create(table: string, row: Row): Promise<Row> {
    const meta = await this.meta(table);
    const item = this.ctx.decorate(table, encode(row));
    try {
      await this.ctx.doc.send(
        new PutCommand({
          TableName: table,
          Item: item,
          ConditionExpression: "attribute_not_exists(#pk)",
          ExpressionAttributeNames: { "#pk": meta.pk },
        }),
      );
    } catch (e) {
      if (isConditionalFailure(e)) {
        throw new Error(
          `[better-auth-dynamodb] A row with ${meta.pk}="${String(row[meta.pk])}" already exists in "${table}"`,
        );
      }
      throw e;
    }
    return row;
  }

  /** Build an UpdateExpression for SET / REMOVE / ADD-style increments. */
  private updateExpression(
    b: ExpressionBuilder,
    meta: TableMeta,
    table: string,
    current: Row,
    changes: Row,
    increment?: Record<string, number>,
  ) {
    const sets: string[] = [];
    const removes: string[] = [];
    const nextPreview: Row = { ...current, ...changes };
    for (const [f, d] of Object.entries(increment ?? {})) {
      const n = b.name(f);
      sets.push(`${n} = if_not_exists(${n}, ${b.value(0)}) + ${b.value(d)}`);
      nextPreview[f] = (typeof current[f] === "number" ? current[f] : 0) + d;
    }
    for (const [f, v] of Object.entries(changes)) {
      if (f === meta.pk) {
        if (v !== undefined && v !== current[meta.pk]) {
          throw new Error("[better-auth-dynamodb] The id of a row cannot be changed");
        }
        continue;
      }
      if (increment && f in increment) continue;
      if (v === null || v === undefined) removes.push(b.name(f));
      else sets.push(`${b.name(f)} = ${b.value(v)}`);
    }
    // keep the list of explicit nulls in sync
    const prevNulls = nullFields(current).join("\u0000");
    const nextNullList = nullFields(nextPreview);
    if (nextNullList.join("\u0000") !== prevNulls) {
      if (nextNullList.length) sets.push(`${b.name(NULLS_ATTR)} = ${b.value(nextNullList)}`);
      else removes.push(b.name(NULLS_ATTR));
    }
    // keep the derived TTL attribute in sync
    const ttl = this.ctx.ttlAttribute;
    if (ttl) {
      const { [ttl]: _old, ...plain } = nextPreview;
      const next = this.ctx.decorate(table, compact(plain))[ttl];
      if (next !== current[ttl]) {
        if (next === undefined) removes.push(b.name(ttl));
        else sets.push(`${b.name(ttl)} = ${b.value(next)}`);
      }
    }
    const parts: string[] = [];
    if (sets.length) parts.push(`SET ${sets.join(", ")}`);
    if (removes.length) parts.push(`REMOVE ${[...new Set(removes)].join(", ")}`);
    return parts.join(" ");
  }

  async patch(table: string, row: Row, changes: Row): Promise<Row | null> {
    const meta = await this.meta(table);
    const b = new ExpressionBuilder();
    const expr = this.updateExpression(b, meta, table, row, changes);
    const cond = `attribute_exists(${b.name(meta.pk)})`;
    if (!expr) {
      const r = await this.ctx.doc.send(
        new GetCommand({ TableName: table, Key: { [meta.pk]: row[meta.pk] }, ConsistentRead: true }),
      );
      return decode(r.Item as Row);
    }
    try {
      const r = await this.ctx.doc.send(
        new UpdateCommand({
          TableName: table,
          Key: { [meta.pk]: row[meta.pk] },
          UpdateExpression: expr,
          ConditionExpression: cond,
          ExpressionAttributeNames: b.attrNames,
          ExpressionAttributeValues: b.attrValues,
          ReturnValues: "ALL_NEW",
        }),
      );
      return decode(r.Attributes as Row);
    } catch (e) {
      if (isConditionalFailure(e)) return null;
      throw e;
    }
  }

  async remove(table: string, rows: Row[]): Promise<number> {
    if (!rows.length) return 0;
    const meta = await this.meta(table);
    const ids = [...new Set(rows.map((r) => r[meta.pk]))];
    const chunks: unknown[][] = [];
    for (let i = 0; i < ids.length; i += 25) chunks.push(ids.slice(i, i + 25));
    await mapLimit(chunks, this.ctx.concurrency, async (chunk) => {
      let reqs: any[] | undefined = chunk.map((id) => ({
        DeleteRequest: { Key: { [meta.pk]: id } },
      }));
      for (let attempt = 0; reqs && reqs.length; attempt++) {
        const r: any = await this.ctx.doc.send(new BatchWriteCommand({ RequestItems: { [table]: reqs } }));
        reqs = r.UnprocessedItems?.[table];
        if (reqs?.length) await sleep(Math.min(1000, 25 * 2 ** attempt));
      }
    });
    return ids.length;
  }

  private guard(b: ExpressionBuilder, meta: TableMeta, row: Row, fields: string[]) {
    const parts = [`attribute_exists(${b.name(meta.pk)})`];
    for (const f of new Set(fields)) {
      if (f === meta.pk) continue;
      parts.push(b.unchanged(f, row[f]));
    }
    return parts.join(" AND ");
  }

  async consume(table: string, row: Row, guardFields: string[]) {
    const meta = await this.meta(table);
    const b = new ExpressionBuilder();
    try {
      const r = await this.ctx.doc.send(
        new DeleteCommand({
          TableName: table,
          Key: { [meta.pk]: row[meta.pk] },
          ConditionExpression: this.guard(b, meta, row, guardFields),
          ExpressionAttributeNames: b.attrNames,
          ExpressionAttributeValues: b.attrValues,
          ReturnValues: "ALL_OLD",
        }),
      );
      return decode(r.Attributes as Row);
    } catch (e) {
      if (isConditionalFailure(e)) return "conflict" as const;
      throw e;
    }
  }

  async increment(
    table: string,
    row: Row,
    guardFields: string[],
    increment: Record<string, number>,
    set: Row | undefined,
  ) {
    const meta = await this.meta(table);
    const b = new ExpressionBuilder();
    const expr = this.updateExpression(b, meta, table, row, set ?? {}, increment);
    if (!expr) return row;
    try {
      const r = await this.ctx.doc.send(
        new UpdateCommand({
          TableName: table,
          Key: { [meta.pk]: row[meta.pk] },
          UpdateExpression: expr,
          ConditionExpression: this.guard(b, meta, row, guardFields),
          ExpressionAttributeNames: b.attrNames,
          ExpressionAttributeValues: b.attrValues,
          ReturnValues: "ALL_NEW",
        }),
      );
      return decode(r.Attributes as Row);
    } catch (e) {
      if (isConditionalFailure(e)) return "conflict" as const;
      throw e;
    }
  }
}

type Pending =
  | { kind: "put"; table: string; row: Row; existed: boolean }
  | { kind: "delete"; table: string; row: Row; existed: boolean };

/**
 * Buffers every write of a Better Auth transaction. Reads see the buffered
 * writes (read-your-writes). On success all writes are committed atomically
 * with TransactWriteItems; on failure nothing is written.
 */
export class TransactionStore implements Store {
  private pending = new Map<string, Pending>();

  constructor(
    private base: DirectStore,
    private ctx: StoreContext,
    private maxItems: number,
  ) {}

  meta(table: string) {
    return this.base.meta(table);
  }

  private key(table: string, id: unknown) {
    return `${table}\u0000${typeof id}\u0000${String(id)}`;
  }

  private overlay(table: string, pk: string, rows: Row[], where: Clause[] | undefined) {
    const out = new Map<string, Row>();
    for (const r of rows) out.set(this.key(table, r[pk]), r);
    for (const [k, p] of this.pending) {
      if (p.table !== table) continue;
      if (p.kind === "delete") out.delete(k);
      else out.set(k, p.row);
    }
    return [...out.values()].filter((r) => matches(r, where));
  }

  async find(table: string, where: Clause[] | undefined) {
    const meta = await this.meta(table);
    const rows = await this.base.find(table, where);
    return this.overlay(table, meta.pk, rows, where);
  }

  async count(table: string, where: Clause[] | undefined) {
    return (await this.find(table, where)).length;
  }

  private existedBefore(k: string, fallback: boolean) {
    return this.pending.get(k)?.existed ?? fallback;
  }

  async create(table: string, row: Row) {
    const meta = await this.meta(table);
    const k = this.key(table, row[meta.pk]);
    const prev = this.pending.get(k);
    if (prev?.kind === "put") {
      throw new Error(`[better-auth-dynamodb] A row with ${meta.pk}="${row[meta.pk]}" already exists`);
    }
    this.pending.set(k, { kind: "put", table, row: { ...row }, existed: prev?.existed ?? false });
    this.check();
    return row;
  }

  async patch(table: string, row: Row, changes: Row) {
    const meta = await this.meta(table);
    const k = this.key(table, row[meta.pk]);
    if (this.pending.get(k)?.kind === "delete") return null;
    for (const [f, v] of Object.entries(changes)) {
      if (f === meta.pk && v !== undefined && v !== row[meta.pk]) {
        throw new Error("[better-auth-dynamodb] The id of a row cannot be changed");
      }
    }
    const next: Row = { ...row, ...changes, [meta.pk]: row[meta.pk] };
    for (const [f, v] of Object.entries(next)) if (v === undefined) delete next[f];
    this.pending.set(k, { kind: "put", table, row: next, existed: this.existedBefore(k, true) });
    this.check();
    return next;
  }

  async remove(table: string, rows: Row[]) {
    const meta = await this.meta(table);
    let n = 0;
    for (const r of rows) {
      const k = this.key(table, r[meta.pk]);
      if (this.pending.get(k)?.kind === "delete") continue;
      this.pending.set(k, { kind: "delete", table, row: r, existed: this.existedBefore(k, true) });
      n++;
    }
    this.check();
    return n;
  }

  async consume(table: string, row: Row) {
    const n = await this.remove(table, [row]);
    return n ? row : null;
  }

  async increment(
    table: string,
    row: Row,
    _guard: string[],
    increment: Record<string, number>,
    set: Row | undefined,
  ) {
    const changes: Row = { ...(set ?? {}) };
    for (const [f, d] of Object.entries(increment)) {
      changes[f] = (typeof row[f] === "number" ? row[f] : 0) + d;
    }
    return this.patch(table, row, changes);
  }

  private ops() {
    return [...this.pending.values()].filter((p) => !(p.kind === "delete" && !p.existed));
  }

  private check() {
    if (this.ops().length > this.maxItems) {
      throw new Error(
        `[better-auth-dynamodb] A transaction can write at most ${this.maxItems} items (DynamoDB TransactWriteItems limit).`,
      );
    }
  }

  async commit() {
    const ops = this.ops();
    if (!ops.length) return;
    const items: NonNullable<TransactWriteCommandInput["TransactItems"]> = [];
    for (const p of ops) {
      const meta = await this.meta(p.table);
      if (p.kind === "put") {
        items.push({
          Put: {
            TableName: p.table,
            Item: this.ctx.decorate(p.table, encode(p.row)),
            ConditionExpression: p.existed ? "attribute_exists(#pk)" : "attribute_not_exists(#pk)",
            ExpressionAttributeNames: { "#pk": meta.pk },
          },
        });
      } else {
        items.push({ Delete: { TableName: p.table, Key: { [meta.pk]: p.row[meta.pk] } } });
      }
    }
    try {
      await this.ctx.doc.send(new TransactWriteCommand({ TransactItems: items }));
    } catch (e) {
      if (isConditionalFailure(e)) {
        throw new Error(
          "[better-auth-dynamodb] Transaction aborted: a row was created or deleted concurrently.",
          { cause: e },
        );
      }
      throw e;
    }
  }
}

export function toDocumentClient(client: DynamoDBClient | DynamoDBDocumentClient) {
  if (client instanceof DynamoDBDocumentClient) return client;
  return DynamoDBDocumentClient.from(client as DynamoDBClient, {
    marshallOptions: { removeUndefinedValues: true, convertClassInstanceToMap: true },
  });
}
