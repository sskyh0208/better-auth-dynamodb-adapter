/**
 * Storage layer. `DirectStore` talks to DynamoDB; `TransactionStore` buffers
 * writes on top of it and commits them with TransactWriteItems.
 */
import { type DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { DynamoDBDocumentClient } from "@aws-sdk/lib-dynamodb";
import { type Clause, type Row } from "./where.js";
export interface TableMeta {
    name: string;
    /** Partition key attribute of the table (the id column). */
    pk: string;
    pkType: "S" | "N";
    /** Usable GSIs keyed by their partition-key attribute. */
    indexes: Map<string, {
        indexName: string;
        type: "S" | "N";
    }>;
}
export type ScanNotice = (info: {
    table: string;
    where: Clause[];
    reason: string;
}) => void;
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
export declare const VERSION_ATTR = "_v";
export declare class UniqueConstraintError extends Error {
    readonly constraint: string;
    constructor(constraint: string);
}
interface Marker {
    key: string;
    label: string;
}
/** Reservation keys a row holds, one per unique group whose values are all set. */
export declare function markersOf(ctx: StoreContext, table: string, row: Row | null | undefined): Marker[];
export declare const isConditionalFailure: (e: unknown) => any;
export declare function mapLimit<T, R>(items: T[], limit: number, fn: (t: T) => Promise<R>): Promise<R[]>;
/** Remove null / undefined attributes. */
export declare function compact(row: Row): Row;
/**
 * Attribute listing the fields that are explicitly null. Null values are not
 * stored as attributes (a GSI key can never be NULL), so this keeps the
 * difference between "null" and "never set" intact.
 */
export declare const NULLS_ATTR = "_nulls";
/** Row -> DynamoDB item */
export declare function encode(row: Row): Row;
/** DynamoDB item -> row */
export declare function decode(item: Row | undefined | null): Row | null;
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
    increment(table: string, row: Row, guardFields: string[], increment: Record<string, number>, set: Row | undefined): Promise<Row | "conflict" | null>;
}
export declare class DirectStore implements Store {
    private ctx;
    private metaCache;
    private warned;
    constructor(ctx: StoreContext);
    meta(table: string): Promise<TableMeta>;
    private describe;
    private notifyScan;
    private keyMatches;
    /** Fetch candidate rows using the cheapest access path, then filter exactly. */
    find(table: string, where: Clause[] | undefined): Promise<Row[]>;
    private batchGet;
    private queryIndex;
    private scan;
    count(table: string, where: Clause[] | undefined): Promise<number>;
    create(table: string, row: Row): Promise<Row>;
    /**
     * A reservation is stale when its owner row is gone or no longer holds that
     * value (e.g. the row was deleted outside the adapter). Stale reservations
     * are removed; a live one means the value really is taken.
     */
    resolveMarkerConflicts(reasons: (string | undefined)[], markers: Marker[]): Promise<void>;
    /** Build an UpdateExpression for SET / REMOVE / ADD-style increments. */
    private updateExpression;
    private versionCondition;
    /**
     * Shared update path for patch / increment. Plain UpdateItem when no unique
     * value changes; otherwise a transaction that also moves the reservations,
     * guarded by the row version so the reservations match the row exactly.
     */
    private write;
    patch(table: string, row: Row, changes: Row): Promise<Row | null>;
    remove(table: string, rows: Row[]): Promise<number>;
    private guard;
    consume(table: string, row: Row, guardFields: string[]): Promise<"conflict" | Row | null>;
    increment(table: string, row: Row, guardFields: string[], increment: Record<string, number>, set: Row | undefined): Promise<"conflict" | Row | null>;
}
/**
 * Buffers every write of a Better Auth transaction. Reads see the buffered
 * writes (read-your-writes). On success all writes are committed atomically
 * with TransactWriteItems; on failure nothing is written.
 *
 * Every row that existed before the transaction is committed with a version
 * check, so the transaction aborts instead of overwriting a change another
 * request made in the meantime (no lost updates).
 */
export declare class TransactionStore implements Store {
    private base;
    private ctx;
    private maxItems;
    private pending;
    constructor(base: DirectStore, ctx: StoreContext, maxItems: number);
    meta(table: string): Promise<TableMeta>;
    private key;
    private overlay;
    find(table: string, where: Clause[] | undefined): Promise<Row[]>;
    count(table: string, where: Clause[] | undefined): Promise<number>;
    create(table: string, row: Row): Promise<Row>;
    patch(table: string, row: Row, changes: Row): Promise<Row | null>;
    remove(table: string, rows: Row[]): Promise<number>;
    consume(table: string, row: Row): Promise<Row | null>;
    increment(table: string, row: Row, _guard: string[], increment: Record<string, number>, set: Row | undefined): Promise<Row | null>;
    private ops;
    private check;
    private versionCondition;
    commit(retry?: boolean): Promise<void>;
}
export declare function toDocumentClient(client: DynamoDBClient | DynamoDBDocumentClient): DynamoDBDocumentClient;
export {};
