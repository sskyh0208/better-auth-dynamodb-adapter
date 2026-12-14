import type { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import type { DynamoDBDocumentClient } from "@aws-sdk/lib-dynamodb";
import type { BetterAuthOptions } from "better-auth";
import {
  createAdapterFactory,
  type DBAdapterDebugLogOption,
} from "better-auth/adapters";
import {
  DirectStore,
  TransactionStore,
  mapLimit,
  toDocumentClient,
  type ScanNotice,
  type Store,
  type StoreContext,
  VERSION_ATTR,
} from "./store.js";
export { UniqueConstraintError } from "./store.js";
import {
  DEFAULT_COMPOSITE_UNIQUES,
  EXPIRES_FIELD,
  UNIQUE_MODEL,
  generateCloudFormation,
  resolveTableName,
  type TableNamingOptions,
} from "./schema.js";
import { sortRows, type Clause, type Row } from "./where.js";

export { createTables, generateCloudFormation, getTableDefinitions } from "./schema.js";
export type { TableDefinition, TableNamingOptions } from "./schema.js";

export interface DynamoDBAdapterConfig extends TableNamingOptions {
  /** A DynamoDBClient or DynamoDBDocumentClient (AWS SDK v3). */
  client: DynamoDBClient | DynamoDBDocumentClient;
  /**
   * Use strongly consistent reads for GetItem / BatchGetItem / Scan.
   * (GSI queries are always eventually consistent.) Default: true
   */
  consistentRead?: boolean;
  /**
   * Run Better Auth transactions atomically with TransactWriteItems.
   * Default: true
   */
  transaction?: boolean;
  /** Max parallel requests for batch operations. Default: 8 */
  concurrency?: number;
  /**
   * Called (once per table + where shape) when a query has to fall back to a
   * full table Scan. Pass `true` to log a warning to the console.
   */
  onScan?: ScanNotice | boolean;
  debugLogs?: DBAdapterDebugLogOption;
}

const MAX_ATOMIC_ATTEMPTS = 8;

export const dynamodbAdapter = (config: DynamoDBAdapterConfig) => {
  const doc = toDocumentClient(config.client);
  const ttlAttribute = config.ttlAttribute === false ? undefined : config.ttlAttribute || "_ttl";
  /** physical table -> column holding the expiry date */
  const expiryColumns = new Map<string, string>();

  const onScan: ScanNotice | undefined =
    config.onScan === true
      ? ({ table, where, reason }) =>
          console.warn(
            `[better-auth-dynamodb] Scanning "${table}" (${reason}) for where: ${where
              .map((w) => `${w.field} ${w.operator}`)
              .join(", ")}. Add a GSI on one of these fields to avoid scans.`,
          )
      : config.onScan || undefined;

  const ctx: StoreContext = {
    doc,
    consistentRead: config.consistentRead ?? true,
    concurrency: config.concurrency ?? 8,
    onScan,
    ttlAttribute,
    uniqueTable: config.uniqueConstraints === false ? undefined : resolveTableName(UNIQUE_MODEL, config),
    uniques: new Map(),
    decorate: (table, item) => {
      if (!ttlAttribute) return item;
      const { [ttlAttribute]: _drop, ...rest } = item;
      const col = expiryColumns.get(table);
      const v = col ? rest[col] : undefined;
      if (v === undefined || v === null) return rest;
      const ms = v instanceof Date ? v.getTime() : typeof v === "number" ? v : Date.parse(String(v));
      if (!Number.isFinite(ms)) return rest;
      return { ...rest, [ttlAttribute]: Math.floor(ms / 1000) };
    },
  };
  const direct = new DirectStore(ctx);
  const tableOf = (model: string) => resolveTableName(model, config);

  let lazyOptions: BetterAuthOptions | null = null;

  const build = (store: Store) =>
    createAdapterFactory({
      config: {
        adapterId: "dynamodb",
        adapterName: "DynamoDB Adapter",
        usePlural: config.usePlural ?? false,
        debugLogs: config.debugLogs ?? false,
        supportsJSON: false,
        supportsDates: false,
        supportsBooleans: true,
        supportsArrays: true,
        supportsNumericIds: false,
        transaction:
          config.transaction === false
            ? false
            : async (cb) => {
                const tx = new TransactionStore(direct, ctx, 100);
                const result = await cb(build(tx)(lazyOptions!));
                await tx.commit();
                return result;
              },
      },
      adapter: ({ schema, getModelName, getFieldName, getDefaultFieldName, options }) => {
        // register expiry columns for TTL
        for (const modelKey of Object.keys(schema)) {
          const fields = schema[modelKey]!.fields;
          const f = fields[EXPIRES_FIELD];
          if (f && f.type === "date") {
            expiryColumns.set(
              tableOf(getModelName(modelKey)),
              getFieldName({ model: modelKey, field: EXPIRES_FIELD }),
            );
          }
        }
        // register unique constraints: single unique fields + composite ones
        const composites = config.compositeUniques ?? DEFAULT_COMPOSITE_UNIQUES;
        for (const modelKey of Object.keys(schema)) {
          const fields = schema[modelKey]!.fields;
          const col = (f: string) => getFieldName({ model: modelKey, field: f });
          const groups: string[][] = [];
          for (const [f, def] of Object.entries(fields)) if (def.unique) groups.push([col(f)]);
          for (const g of composites[modelKey] ?? []) {
            if (g.every((f) => f in fields)) groups.push(g.map(col));
          }
          ctx.uniques.set(tableOf(getModelName(modelKey)), groups);
        }
        if (options.advanced?.database?.generateId === "serial") {
          throw new Error(
            '[better-auth-dynamodb] generateId: "serial" is not supported by DynamoDB. Use the default ids or "uuid".',
          );
        }

        const withJoins = async (rows: Row[], join: any): Promise<Row[]> => {
          if (!join || !rows.length) return rows;
          for (const [joinModel, j] of Object.entries<any>(join)) {
            const from: string = j.on.from;
            const to: string = j.on.to;
            const oneToOne = j.relation === "one-to-one";
            const limit: number = j.limit ?? 100;
            const values = [
              ...new Set(rows.map((r) => r[from]).filter((v) => v !== null && v !== undefined)),
            ];
            const grouped = new Map<unknown, Row[]>();
            if (values.length) {
              const chunks: unknown[][] = [];
              for (let i = 0; i < values.length; i += 50) chunks.push(values.slice(i, i + 50));
              const found = await mapLimit(chunks, ctx.concurrency, (chunk) =>
                store.find(tableOf(joinModel), [
                  { field: to, operator: "in", value: chunk, connector: "AND", mode: "sensitive" },
                ]),
              );
              for (const r of found.flat().map((x) => clean({ ...x }))) {
                const k = r[to];
                if (!grouped.has(k)) grouped.set(k, []);
                grouped.get(k)!.push(r);
              }
            }
            for (const r of rows) {
              const matched = grouped.get(r[from]) ?? [];
              r[joinModel] = oneToOne ? (matched[0] ?? null) : matched.slice(0, limit);
            }
          }
          return rows;
        };

        /** Strip internal attributes before handing rows to Better Auth. */
        const clean = <T extends Row | null | undefined>(row: T): T => {
          if (!row) return row;
          if (ttlAttribute) delete (row as Row)[ttlAttribute];
          delete (row as Row)[VERSION_ATTR];
          return row;
        };

        /** Keep only the selected columns (joined objects are kept). */
        const project = (rows: Row[], modelKey: string, select?: string[], join?: any) => {
          if (!select?.length) return rows;
          const joinKeys = new Set(Object.keys(join ?? {}));
          return rows.map((r) =>
            Object.fromEntries(
              Object.entries(r).filter(
                ([k]) =>
                  joinKeys.has(k) || select.includes(getDefaultFieldName({ model: modelKey, field: k })),
              ),
            ),
          );
        };

        /** Raw rows (internal attributes included: they carry the row version). */
        const findRows = async (model: string, where: Clause[] | undefined) =>
          (await store.find(tableOf(model), where as Clause[] | undefined)).map((r) => ({ ...r }));

        /** Shared retry loop for the snapshot-guarded atomic operations. */
        const atomic = async <T>(
          model: string,
          where: Clause[],
          op: (row: Row, guard: string[]) => Promise<T | "conflict" | null>,
        ): Promise<T | null> => {
          const guard = where.map((w) => w.field);
          for (let i = 0; i < MAX_ATOMIC_ATTEMPTS; i++) {
            const [row] = await findRows(model, where);
            if (!row) return null;
            const r = await op(row, guard);
            if (r !== "conflict") return r === null ? null : clean({ ...(r as any) });
          }
          throw new Error(
            `[better-auth-dynamodb] Too much contention on "${tableOf(model)}"; atomic operation gave up.`,
          );
        };

        return {
          create: async ({ model, data }) => {
            return clean({ ...(await store.create(tableOf(model), data)) }) as any;
          },
          findOne: async ({ model, modelKey = model, where, select, join }) => {
            const [row] = await findRows(model, where as Clause[]);
            if (!row) return null;
            const joined = await withJoins([clean({ ...row })], join);
            return project(joined, modelKey, select, join)[0] as any;
          },
          findMany: async ({ model, modelKey = model, where, limit, offset, sortBy, select, join }) => {
            let rows = sortRows(await findRows(model, where as Clause[]), sortBy);
            if (offset) rows = rows.slice(offset);
            if (limit !== undefined) rows = rows.slice(0, limit);
            const joined = await withJoins(rows.map((r) => clean({ ...r })), join);
            return project(joined, modelKey, select, join) as any;
          },
          count: async ({ model, where }) => {
            return store.count(tableOf(model), where as Clause[] | undefined);
          },
          update: async ({ model, where, update }) => {
            const [row] = await findRows(model, where as Clause[]);
            if (!row) return null;
            const r = await store.patch(tableOf(model), row, update as Row);
            return clean(r ? { ...r } : r) as any;
          },
          updateMany: async ({ model, where, update }) => {
            const rows = await findRows(model, where as Clause[]);
            const done = await mapLimit(rows, ctx.concurrency, (r) =>
              store.patch(tableOf(model), r, update),
            );
            return done.filter(Boolean).length;
          },
          delete: async ({ model, where }) => {
            const rows = await findRows(model, where as Clause[]);
            await store.remove(tableOf(model), rows);
          },
          deleteMany: async ({ model, where }) => {
            const rows = await findRows(model, where as Clause[]);
            return store.remove(tableOf(model), rows);
          },
          consumeOne: async ({ model, where }) => {
            return (await atomic(model, where as Clause[], (row, guard) =>
              store.consume(tableOf(model), row, guard),
            )) as any;
          },
          incrementOne: async ({ model, where, increment, set }) => {
            return (await atomic(model, where as Clause[], (row, guard) =>
              store.increment(tableOf(model), row, guard, increment, set as Row | undefined),
            )) as any;
          },
          createSchema: async ({ file }) => {
            const opts = lazyOptions ?? ({} as BetterAuthOptions);
            return {
              code: JSON.stringify(generateCloudFormation(opts, config), null, 2) + "\n",
              path: file ?? "better-auth-dynamodb.cfn.json",
              overwrite: true,
            };
          },
        };
      },
    });

  const root = build(direct);
  return (options: BetterAuthOptions) => {
    lazyOptions = options;
    return root(options);
  };
};
