/**
 * Where-clause evaluation (exact Better Auth semantics, evaluated in memory)
 * and push-down of the safe subset into DynamoDB expressions.
 */
const lower = (v) => (typeof v === "string" ? v.toLowerCase() : v);
const isNullish = (v) => v === null || v === undefined;
function evalClause(row, clause) {
    const { field, value, operator } = clause;
    const insensitive = clause.mode === "insensitive" &&
        (typeof value === "string" ||
            (Array.isArray(value) && value.every((v) => typeof v === "string")));
    let rv = row[field];
    let cv = value;
    if (insensitive) {
        rv = lower(rv);
        cv = Array.isArray(cv) ? cv.map(lower) : lower(cv);
    }
    switch (operator) {
        case "in":
            if (!Array.isArray(cv))
                throw new Error("Value must be an array");
            return cv.some((v) => equals(rv, v));
        case "not_in":
            if (!Array.isArray(cv))
                throw new Error("Value must be an array");
            return !cv.some((v) => equals(rv, v));
        case "contains":
            if (typeof rv === "string")
                return typeof cv === "string" && rv.includes(cv);
            if (Array.isArray(rv))
                return rv.some((v) => equals(v, cv));
            return false;
        case "starts_with":
            return typeof rv === "string" && typeof cv === "string" && rv.startsWith(cv);
        case "ends_with":
            return typeof rv === "string" && typeof cv === "string" && rv.endsWith(cv);
        case "ne":
            if (isNullish(cv))
                return !isNullish(rv);
            return !equals(rv, cv);
        case "gt":
            return !isNullish(cv) && !isNullish(rv) && rv > cv;
        case "gte":
            return !isNullish(cv) && !isNullish(rv) && rv >= cv;
        case "lt":
            return !isNullish(cv) && !isNullish(rv) && rv < cv;
        case "lte":
            return !isNullish(cv) && !isNullish(rv) && rv <= cv;
        case "eq":
        default:
            if (isNullish(cv))
                return isNullish(rv);
            return equals(rv, cv);
    }
}
function equals(a, b) {
    if (a === b)
        return true;
    if (isNullish(a) && isNullish(b))
        return true;
    if (typeof a === "object" && typeof b === "object" && a && b) {
        return JSON.stringify(a) === JSON.stringify(b);
    }
    return false;
}
/** Left-fold evaluation, identical to Better Auth's reference adapters. */
export function matches(row, where) {
    if (!where || where.length === 0)
        return true;
    let result = evalClause(row, where[0]);
    for (let i = 1; i < where.length; i++) {
        const c = where[i];
        const r = evalClause(row, c);
        result = c.connector === "OR" ? result || r : result && r;
    }
    return result;
}
export const hasOr = (where) => !!where && where.slice(1).some((c) => c.connector === "OR");
/** Values DynamoDB can use as a key / compare exactly like JS does. */
export const isKeyValue = (v) => (typeof v === "string" && v.length > 0) || (typeof v === "number" && Number.isFinite(v));
const isScalarComparable = (v) => typeof v === "string" || (typeof v === "number" && Number.isFinite(v));
/**
 * Whether a clause can be evaluated by DynamoDB with the *same* result as
 * {@link evalClause}. Pushed-down filters only ever narrow what is read; the
 * in-memory filter is always applied afterwards, so this must never exclude a
 * row that the in-memory filter would keep.
 */
export function canPushDown(c) {
    if (c.mode === "insensitive")
        return false;
    switch (c.operator) {
        case "eq":
            return isScalarComparable(c.value) || typeof c.value === "boolean";
        case "lt":
        case "lte":
        case "gt":
        case "gte":
            return isScalarComparable(c.value);
        case "in":
            return (Array.isArray(c.value) &&
                c.value.length > 0 &&
                c.value.length <= 100 &&
                c.value.every((v) => isScalarComparable(v) || typeof v === "boolean"));
        case "starts_with":
            return typeof c.value === "string" && c.value.length > 0;
        default:
            return false;
    }
}
export class ExpressionBuilder {
    names = {};
    values = {};
    n = 0;
    v = 0;
    nameIdx = new Map();
    name(field) {
        let k = this.nameIdx.get(field);
        if (!k) {
            k = `#n${this.n++}`;
            this.nameIdx.set(field, k);
            this.names[k] = field;
        }
        return k;
    }
    value(val) {
        const k = `:v${this.v++}`;
        this.values[k] = val;
        return k;
    }
    clause(c) {
        const n = this.name(c.field);
        switch (c.operator) {
            case "eq":
                return `${n} = ${this.value(c.value)}`;
            case "lt":
                return `${n} < ${this.value(c.value)}`;
            case "lte":
                return `${n} <= ${this.value(c.value)}`;
            case "gt":
                return `${n} > ${this.value(c.value)}`;
            case "gte":
                return `${n} >= ${this.value(c.value)}`;
            case "in":
                return `${n} IN (${c.value.map((x) => this.value(x)).join(", ")})`;
            case "starts_with":
                return `begins_with(${n}, ${this.value(c.value)})`;
            default:
                throw new Error(`Operator ${c.operator} cannot be pushed down`);
        }
    }
    /** Condition that the stored attribute still equals the snapshot value. */
    unchanged(field, snapshot) {
        const n = this.name(field);
        if (isNullish(snapshot))
            return `attribute_not_exists(${n})`;
        return `${n} = ${this.value(snapshot)}`;
    }
    get attrNames() {
        return Object.keys(this.names).length ? this.names : undefined;
    }
    get attrValues() {
        return Object.keys(this.values).length ? this.values : undefined;
    }
}
export function sortRows(rows, sortBy) {
    if (!sortBy)
        return rows;
    const { field, direction } = sortBy;
    return rows.sort((a, b) => {
        const av = a[field];
        const bv = b[field];
        let cmp = 0;
        if (isNullish(av) && isNullish(bv))
            cmp = 0;
        else if (isNullish(av))
            cmp = -1;
        else if (isNullish(bv))
            cmp = 1;
        else if (typeof av === "string" && typeof bv === "string")
            cmp = av.localeCompare(bv);
        else if (typeof av === "number" && typeof bv === "number")
            cmp = av - bv;
        else if (typeof av === "boolean" && typeof bv === "boolean")
            cmp = av === bv ? 0 : av ? 1 : -1;
        else
            cmp = String(av).localeCompare(String(bv));
        return direction === "desc" ? -cmp : cmp;
    });
}
