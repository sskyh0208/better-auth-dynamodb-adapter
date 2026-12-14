/**
 * Where-clause evaluation (exact Better Auth semantics, evaluated in memory)
 * and push-down of the safe subset into DynamoDB expressions.
 */
export type Operator = "eq" | "ne" | "lt" | "lte" | "gt" | "gte" | "in" | "not_in" | "contains" | "starts_with" | "ends_with";
export interface Clause {
    field: string;
    value: any;
    operator: Operator;
    connector: "AND" | "OR";
    mode?: "sensitive" | "insensitive";
}
export type Row = Record<string, any>;
/** Left-fold evaluation, identical to Better Auth's reference adapters. */
export declare function matches(row: Row, where: Clause[] | undefined): boolean;
export declare const hasOr: (where: Clause[] | undefined) => boolean;
/** Values DynamoDB can use as a key / compare exactly like JS does. */
export declare const isKeyValue: (v: unknown) => v is string | number;
/**
 * Whether a clause can be evaluated by DynamoDB with the *same* result as
 * {@link evalClause}. Pushed-down filters only ever narrow what is read; the
 * in-memory filter is always applied afterwards, so this must never exclude a
 * row that the in-memory filter would keep.
 */
export declare function canPushDown(c: Clause): boolean;
export declare class ExpressionBuilder {
    names: Record<string, string>;
    values: Record<string, unknown>;
    private n;
    private v;
    private nameIdx;
    name(field: string): string;
    value(val: unknown): string;
    clause(c: Clause): string;
    /** Condition that the stored attribute still equals the snapshot value. */
    unchanged(field: string, snapshot: unknown): string;
    get attrNames(): Record<string, string> | undefined;
    get attrValues(): Record<string, unknown> | undefined;
}
export declare function sortRows(rows: Row[], sortBy?: {
    field: string;
    direction: "asc" | "desc";
}): Row[];
