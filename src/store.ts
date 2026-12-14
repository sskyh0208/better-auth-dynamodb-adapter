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
  /** Table holding unique-constraint reservations (undefined = disabled). */
  uniqueTable?: string;
  /** physical table -> groups of columns whose combined value must be unique */
  uniques: Map<string, string[][]>;
}

/** Row version, bumped on every write; used for optimistic concurrency. */
export const VERSION_ATTR = "_v";

type TxItem = NonNullable<TransactWriteCommandInput["TransactItems"]>[number];

export class UniqueConstraintError extends Error {
  constructor(public readonly constraint: string) {
    super(`[better-auth-dynamodb] Unique constraint violated: ${constraint} is already in use`);
    this.name = "UniqueConstraintError";
  }
}

const cancellationReasons = (e: unknown): (string | undefined)[] | null =>
  (e as any)?.name === "TransactionCanceledException"
    ? ((e as any).CancellationReasons ?? []).map((r: any) => r?.Code)
    : null;

interface Marker {
  key: string;
  label: string;
}

/** Reservation keys a row holds, one per unique group whose values are all set. */
export function markersOf(ctx: StoreContext, table: string, row: Row | null | undefined): Marker[] {
  if (!row || !ctx.uniqueTable) return [];
  const out: Marker[] = [];
  for (const cols of ctx.uniques.get(table) ?? []) {
    const vals = cols.map((c) => row[c]);
    if (vals.some((v) => v === null || v === undefined)) continue;
    out.push({ key: `${table}#${cols.join("+")}#${JSON.stringify(vals)}`, label: `${table}.${cols.join("+")}` });
  }
  return out;
}

/** TransactWrite items that move a row's reservations from `before` to `after`. */
function markerOps(
  ctx: StoreContext,
  owner: unknown,
  before: Marker[],
  after: Marker[],
  ttl: unknown,
): { items: TxItem[]; markers: Marker[] } {
  const items: TxItem[] = [];
  const markers: Marker[] = [];
  const beforeKeys = new Set(before.map((m) => m.key));
  const afterKeys = new Set(after.map((m) => m.key));
  for (const m of after) {
    if (beforeKeys.has(m.key)) continue;
    const item: Row = { id: m.key, owner, constraint: m.label };
    if (ctx.ttlAttribute && typeof ttl === "number") item[ctx.ttlAttribute] = ttl + 30 * 86400;
    items.push({
      Put: {
        TableName: ctx.uniqueTable!,
        Item: item,
        ConditionExpression: "attribute_not_exists(#id)",
        ExpressionAttributeNames: { "#id": "id" },
      },
    });
    markers.push(m);
  }
  for (const m of before) {
    if (afterKeys.has(m.key)) continue;
    items.push({
      Delete: {
        TableName: ctx.uniqueTable!,
        Key: { id: m.key },
        ConditionExpression: "attribute_not_exists(#id) OR #o = :o",
        ExpressionAttributeNames: { "#id": "id", "#o": "owner" },
        ExpressionAttributeValues: { ":o": owner },
      },
    });
    markers.push(m);
  }
  return { items, markers };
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
    const item: Row = { ...this.ctx.decorate(table, encode(row)), [VERSION_ATTR]: 1 };
    const duplicate = () =>
      new Error(
        `[better-auth-dynamodb] A row with ${meta.pk}="${String(row[meta.pk])}" already exists in "${table}"`,
      );
    const put = {
      TableName: table,
      Item: item,
      ConditionExpression: "attribute_not_exists(#pk)",
      ExpressionAttributeNames: { "#pk": meta.pk },
    };
    const reservations = markersOf(this.ctx, table, row);
    if (!reservations.length) {
      try {
        await this.ctx.doc.send(new PutCommand(put));
      } catch (e) {
        if (isConditionalFailure(e)) throw duplicate();
        throw e;
      }
      return row;
    }
    for (let attempt = 0; attempt < 3; attempt++) {
      const ops = markerOps(this.ctx, row[meta.pk], [], reservations, item[this.ctx.ttlAttribute ?? ""]);
      try {
        await this.ctx.doc.send(new TransactWriteCommand({ TransactItems: [{ Put: put }, ...ops.items] }));
        return row;
      } catch (e) {
        const reasons = cancellationReasons(e);
        if (!reasons) throw e;
        if (reasons[0] === "ConditionalCheckFailed") throw duplicate();
        await this.resolveMarkerConflicts(reasons.slice(1), ops.markers);
      }
    }
    throw new Error(`[better-auth-dynamodb] Could not reserve unique values on "${table}" (contention)`);
  }

  /**
   * A reservation is stale when its owner row is gone or no longer holds that
   * value (e.g. the row was deleted outside the adapter). Stale reservations
   * are removed; a live one means the value really is taken.
   */
  async resolveMarkerConflicts(reasons: (string | undefined)[], markers: Marker[]) {
    const failed = markers.filter((_, i) => reasons[i] === "ConditionalCheckFailed");
    if (!failed.length) throw new Error("[better-auth-dynamodb] Transaction was cancelled", { cause: reasons });
    for (const m of failed) {
      const res = await this.ctx.doc.send(
        new GetCommand({ TableName: this.ctx.uniqueTable!, Key: { id: m.key }, ConsistentRead: true }),
      );
      const marker = res.Item;
      if (!marker) continue; // released meanwhile: retry
      const table = m.key.slice(0, m.key.indexOf("#"));
      const meta = await this.meta(table);
      const owner = await this.ctx.doc.send(
        new GetCommand({ TableName: table, Key: { [meta.pk]: marker.owner }, ConsistentRead: true }),
      );
      const ownerRow = decode(owner.Item as Row);
      if (markersOf(this.ctx, table, ownerRow).some((x) => x.key === m.key)) {
        throw new UniqueConstraintError(m.label);
      }
      try {
        await this.ctx.doc.send(
          new DeleteCommand({
            TableName: this.ctx.uniqueTable!,
            Key: { id: m.key },
            ConditionExpression: "#o = :o",
            ExpressionAttributeNames: { "#o": "owner" },
            ExpressionAttributeValues: { ":o": marker.owner },
          }),
        );
      } catch (e) {
        if (!isConditionalFailure(e)) throw e;
      }
    }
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
    {
      const v = b.name(VERSION_ATTR);
      sets.push(`${v} = if_not_exists(${v}, ${b.value(0)}) + ${b.value(1)}`);
    }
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
    let nextTtl: unknown;
    if (ttl) {
      const { [ttl]: _old, ...plain } = nextPreview;
      nextTtl = this.ctx.decorate(table, compact(plain))[ttl];
      if (nextTtl !== current[ttl]) {
        if (nextTtl === undefined) removes.push(b.name(ttl));
        else sets.push(`${b.name(ttl)} = ${b.value(nextTtl)}`);
      }
    }
    for (const [f, v] of Object.entries(nextPreview)) if (v === undefined) delete nextPreview[f];
    const parts: string[] = [];
    if (sets.length) parts.push(`SET ${sets.join(", ")}`);
    if (removes.length) parts.push(`REMOVE ${[...new Set(removes)].join(", ")}`);
    return { expr: parts.join(" "), next: nextPreview, ttl: nextTtl };
  }

  private versionCondition(b: ExpressionBuilder, meta: TableMeta, row: Row) {
    const v = b.name(VERSION_ATTR);
    return row[VERSION_ATTR] === undefined
      ? `attribute_exists(${b.name(meta.pk)}) AND attribute_not_exists(${v})`
      : `${v} = ${b.value(row[VERSION_ATTR])}`;
  }

  /**
   * Shared update path for patch / increment. Plain UpdateItem when no unique
   * value changes; otherwise a transaction that also moves the reservations,
   * guarded by the row version so the reservations match the row exactly.
   */
  private async write(
    table: string,
    row: Row,
    changes: Row,
    increment: Record<string, number> | undefined,
    guardFields: string[] | null,
  ): Promise<Row | null | "conflict"> {
    const meta = await this.meta(table);
    let current = row;
    for (let attempt = 0; attempt < 8; attempt++) {
      const b = new ExpressionBuilder();
      const { expr, next, ttl } = this.updateExpression(b, meta, table, current, changes, increment);
      const cond = guardFields
        ? this.guard(b, meta, current, guardFields)
        : `attribute_exists(${b.name(meta.pk)})`;
      const before = markersOf(this.ctx, table, current);
      const after = markersOf(this.ctx, table, next);
      const moved =
        before.map((m) => m.key).join("\u0000") !== after.map((m) => m.key).join("\u0000");
      const key = { [meta.pk]: current[meta.pk] };
      if (!moved) {
        try {
          const r = await this.ctx.doc.send(
            new UpdateCommand({
              TableName: table,
              Key: key,
              UpdateExpression: expr,
              ConditionExpression: cond,
              ExpressionAttributeNames: b.attrNames,
              ExpressionAttributeValues: b.attrValues,
              ReturnValues: "ALL_NEW",
            }),
          );
          return decode(r.Attributes as Row);
        } catch (e) {
          if (isConditionalFailure(e)) return guardFields ? "conflict" : null;
          throw e;
        }
      }
      const ops = markerOps(this.ctx, current[meta.pk], before, after, ttl);
      try {
        await this.ctx.doc.send(
          new TransactWriteCommand({
            TransactItems: [
              {
                Update: {
                  TableName: table,
                  Key: key,
                  UpdateExpression: expr,
                  ConditionExpression: `${cond} AND ${this.versionCondition(b, meta, current)}`,
                  ExpressionAttributeNames: b.attrNames,
                  ExpressionAttributeValues: b.attrValues,
                },
              },
              ...ops.items,
            ],
          }),
        );
        const r = await this.ctx.doc.send(
          new GetCommand({ TableName: table, Key: key, ConsistentRead: true }),
        );
        return decode(r.Item as Row);
      } catch (e) {
        const reasons = cancellationReasons(e);
        if (!reasons) throw e;
        if (reasons[0] === "ConditionalCheckFailed") {
          if (guardFields) return "conflict";
          const fresh = await this.ctx.doc.send(
            new GetCommand({ TableName: table, Key: key, ConsistentRead: true }),
          );
          const freshRow = decode(fresh.Item as Row);
          if (!freshRow) return null;
          current = freshRow; // the row changed since it was read: redo on the new version
          continue;
        }
        await this.resolveMarkerConflicts(reasons.slice(1), ops.markers);
      }
    }
    throw new Error(`[better-auth-dynamodb] Too much contention updating "${table}"`);
  }

  async patch(table: string, row: Row, changes: Row): Promise<Row | null> {
    return (await this.write(table, row, changes, undefined, null)) as Row | null;
  }

  async remove(table: string, rows: Row[]): Promise<number> {
    if (!rows.length) return 0;
    const meta = await this.meta(table);
    const unique = new Map<unknown, Row>();
    for (const r of rows) unique.set(r[meta.pk], r);
    if (this.ctx.uniqueTable && this.ctx.uniques.get(table)?.length) {
      // delete each row together with its reservations
      await mapLimit([...unique.values()], this.ctx.concurrency, async (r) => {
        const key = { [meta.pk]: r[meta.pk] };
        const ops = markerOps(this.ctx, r[meta.pk], markersOf(this.ctx, table, r), [], undefined);
        try {
          await this.ctx.doc.send(
            new TransactWriteCommand({
              TransactItems: [{ Delete: { TableName: table, Key: key } }, ...ops.items],
            }),
          );
        } catch (e) {
          if (!cancellationReasons(e)) throw e;
          // A reservation belongs to someone else (our snapshot was stale):
          // delete the row alone; its own reservations become stale and are
          // reclaimed on the next conflicting write.
          await this.ctx.doc.send(new DeleteCommand({ TableName: table, Key: key }));
        }
      });
      return unique.size;
    }
    const ids = [...unique.keys()];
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
    const del = {
      TableName: table,
      Key: { [meta.pk]: row[meta.pk] },
      ConditionExpression: this.guard(b, meta, row, guardFields),
      ExpressionAttributeNames: b.attrNames,
      ExpressionAttributeValues: b.attrValues,
    };
    const reservations = markersOf(this.ctx, table, row);
    if (reservations.length) {
      // version guard: the reservations released must be exactly the row's
      del.ConditionExpression += ` AND ${this.versionCondition(b, meta, row)}`;
      del.ExpressionAttributeNames = b.attrNames;
      del.ExpressionAttributeValues = b.attrValues;
      const ops = markerOps(this.ctx, row[meta.pk], reservations, [], undefined);
      try {
        await this.ctx.doc.send(new TransactWriteCommand({ TransactItems: [{ Delete: del }, ...ops.items] }));
        return row;
      } catch (e) {
        const reasons = cancellationReasons(e);
        if (!reasons) throw e;
        if (reasons[0] === "ConditionalCheckFailed") return "conflict" as const;
        // reservation owned by another row: consume the row alone
      }
    }
    try {
      const r = await this.ctx.doc.send(new DeleteCommand({ ...del, ReturnValues: "ALL_OLD" }));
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
    return this.write(table, row, set ?? {}, increment, guardFields);
  }
}

type Pending =
  | { kind: "put"; table: string; row: Row; before: Row | null }
  | { kind: "delete"; table: string; row: Row; before: Row | null };

/**
 * Buffers every write of a Better Auth transaction. Reads see the buffered
 * writes (read-your-writes). On success all writes are committed atomically
 * with TransactWriteItems; on failure nothing is written.
 *
 * Every row that existed before the transaction is committed with a version
 * check, so the transaction aborts instead of overwriting a change another
 * request made in the meantime (no lost updates).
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

  async create(table: string, row: Row) {
    const meta = await this.meta(table);
    const k = this.key(table, row[meta.pk]);
    const prev = this.pending.get(k);
    if (prev?.kind === "put") {
      throw new Error(`[better-auth-dynamodb] A row with ${meta.pk}="${row[meta.pk]}" already exists`);
    }
    this.pending.set(k, { kind: "put", table, row: { ...row }, before: prev?.before ?? null });
    this.check();
    return row;
  }

  async patch(table: string, row: Row, changes: Row) {
    const meta = await this.meta(table);
    const k = this.key(table, row[meta.pk]);
    const prev = this.pending.get(k);
    if (prev?.kind === "delete") return null;
    for (const [f, v] of Object.entries(changes)) {
      if (f === meta.pk && v !== undefined && v !== row[meta.pk]) {
        throw new Error("[better-auth-dynamodb] The id of a row cannot be changed");
      }
    }
    const next: Row = { ...row, ...changes, [meta.pk]: row[meta.pk] };
    for (const [f, v] of Object.entries(next)) if (v === undefined) delete next[f];
    this.pending.set(k, { kind: "put", table, row: next, before: prev ? prev.before : row });
    this.check();
    return next;
  }

  async remove(table: string, rows: Row[]) {
    const meta = await this.meta(table);
    let n = 0;
    for (const r of rows) {
      const k = this.key(table, r[meta.pk]);
      const prev = this.pending.get(k);
      if (prev?.kind === "delete") continue;
      this.pending.set(k, { kind: "delete", table, row: r, before: prev ? prev.before : r });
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
    return [...this.pending.values()].filter((p) => !(p.kind === "delete" && !p.before));
  }

  private check() {
    if (this.ops().length > this.maxItems) {
      throw new Error(
        `[better-auth-dynamodb] A transaction can write at most ${this.maxItems} items (DynamoDB TransactWriteItems limit).`,
      );
    }
  }

  private versionCondition(meta: TableMeta, before: Row) {
    const names: Record<string, string> = { "#pk": meta.pk, "#v": VERSION_ATTR };
    if (before[VERSION_ATTR] === undefined) {
      return { ConditionExpression: "attribute_exists(#pk) AND attribute_not_exists(#v)", ExpressionAttributeNames: names };
    }
    return {
      ConditionExpression: "#v = :v",
      ExpressionAttributeNames: { "#v": VERSION_ATTR },
      ExpressionAttributeValues: { ":v": before[VERSION_ATTR] },
    };
  }

  async commit(retry = true): Promise<void> {
    const ops = this.ops();
    if (!ops.length) return;
    const items: TxItem[] = [];
    // reservations: key -> { put owner, delete owner, ttl }
    const moves = new Map<string, { marker: Marker; put?: unknown; del?: unknown; ttl?: unknown }>();
    const move = (m: Marker, kind: "put" | "del", owner: unknown, ttl?: unknown) => {
      const e = moves.get(m.key) ?? { marker: m };
      e[kind] = owner;
      if (kind === "put") e.ttl = ttl;
      moves.set(m.key, e);
    };
    for (const p of ops) {
      const meta = await this.meta(p.table);
      const id = p.row[meta.pk];
      const before = markersOf(this.ctx, p.table, p.before);
      if (p.kind === "put") {
        const item = this.ctx.decorate(p.table, encode(p.row));
        item[VERSION_ATTR] = ((p.before?.[VERSION_ATTR] as number | undefined) ?? 0) + 1;
        items.push({
          Put: {
            TableName: p.table,
            Item: item,
            ...(p.before
              ? this.versionCondition(meta, p.before)
              : {
                  ConditionExpression: "attribute_not_exists(#pk)",
                  ExpressionAttributeNames: { "#pk": meta.pk },
                }),
          },
        });
        const after = markersOf(this.ctx, p.table, p.row);
        const afterKeys = new Set(after.map((m) => m.key));
        const beforeKeys = new Set(before.map((m) => m.key));
        for (const m of after) if (!beforeKeys.has(m.key)) move(m, "put", id, item[this.ctx.ttlAttribute ?? ""]);
        for (const m of before) if (!afterKeys.has(m.key)) move(m, "del", id);
      } else {
        items.push({ Delete: { TableName: p.table, Key: { [meta.pk]: id }, ...this.versionCondition(meta, p.before!) } });
        for (const m of before) move(m, "del", id);
      }
    }
    const rowCount = items.length;
    const markers: Marker[] = [];
    for (const { marker, put, del, ttl } of moves.values()) {
      if (put !== undefined) {
        // a value released and re-taken in the same transaction changes owner
        const item: Row = { id: marker.key, owner: put, constraint: marker.label };
        if (this.ctx.ttlAttribute && typeof ttl === "number") item[this.ctx.ttlAttribute] = ttl + 30 * 86400;
        items.push({
          Put: {
            TableName: this.ctx.uniqueTable!,
            Item: item,
            ...(del !== undefined
              ? {
                  ConditionExpression: "attribute_not_exists(#id) OR #o = :o",
                  ExpressionAttributeNames: { "#id": "id", "#o": "owner" },
                  ExpressionAttributeValues: { ":o": del },
                }
              : {
                  ConditionExpression: "attribute_not_exists(#id)",
                  ExpressionAttributeNames: { "#id": "id" },
                }),
          },
        });
      } else {
        items.push(markerOps(this.ctx, del, [marker], [], undefined).items[0]!);
      }
      markers.push(marker);
    }
    if (items.length > this.maxItems) {
      throw new Error(
        `[better-auth-dynamodb] This transaction needs ${items.length} writes (rows + unique reservations); DynamoDB allows ${this.maxItems}.`,
      );
    }
    try {
      await this.ctx.doc.send(new TransactWriteCommand({ TransactItems: items }));
    } catch (e) {
      const reasons = cancellationReasons(e);
      if (!reasons) throw e;
      if (reasons.slice(0, rowCount).some((r) => r === "ConditionalCheckFailed")) {
        throw new Error(
          "[better-auth-dynamodb] Transaction aborted: a row was modified concurrently. Nothing was written.",
          { cause: e },
        );
      }
      await this.base.resolveMarkerConflicts(reasons.slice(rowCount), markers);
      if (!retry) throw new Error("[better-auth-dynamodb] Transaction aborted (contention)", { cause: e });
      return this.commit(false);
    }
  }
}

export function toDocumentClient(client: DynamoDBClient | DynamoDBDocumentClient) {
  if (client instanceof DynamoDBDocumentClient) return client;
  return DynamoDBDocumentClient.from(client as DynamoDBClient, {
    marshallOptions: { removeUndefinedValues: true, convertClassInstanceToMap: true },
  });
}
