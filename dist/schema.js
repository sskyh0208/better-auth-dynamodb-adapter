/**
 * Table definitions derived from the Better Auth schema: programmatic creation
 * (createTables) and a CloudFormation template for production.
 */
import { CreateTableCommand, DescribeTableCommand, UpdateTableCommand, UpdateTimeToLiveCommand, } from "@aws-sdk/client-dynamodb";
import { getAuthTables } from "better-auth/db";
/** Logical name of the table holding unique-constraint reservations. */
export const UNIQUE_MODEL = "uniqueConstraint";
/** Combinations of fields (per model key) whose values must be unique together. */
export const DEFAULT_COMPOSITE_UNIQUES = {
    account: [["providerId", "accountId"]],
};
export const DEFAULT_EXTRA_INDEXES = { account: ["accountId"] };
export const resolveTableName = (model, o) => o.tableName ? o.tableName(model) : `${o.tablePrefix ?? ""}${model}`;
/** Models whose rows carry an `expiresAt` date and get a TTL attribute. */
export const EXPIRES_FIELD = "expiresAt";
/**
 * Build CreateTable inputs for every model of the given Better Auth options
 * (core tables + every plugin's tables). A GSI is created for each field that
 * is unique, indexed or a foreign key.
 */
export function getTableDefinitions(authOptions, naming = {}) {
    const tables = getAuthTables(authOptions);
    const defs = [];
    const serial = authOptions.advanced?.database?.generateId === "serial";
    for (const [key, table] of Object.entries(tables)) {
        const modelName = naming.usePlural ? `${table.modelName}s` : table.modelName;
        const name = resolveTableName(modelName, naming);
        const attrs = new Map([["id", serial ? "N" : "S"]]);
        const gsis = [];
        let hasExpiry = false;
        const extra = new Set((naming.extraIndexes ?? DEFAULT_EXTRA_INDEXES)[key] ?? []);
        for (const [fieldKey, field] of Object.entries(table.fields)) {
            const col = field.fieldName ?? fieldKey;
            if (fieldKey === EXPIRES_FIELD && field.type === "date")
                hasExpiry = true;
            const wantsIndex = field.unique || field.index || field.references || extra.has(fieldKey);
            if (!wantsIndex)
                continue;
            let type;
            if (field.type === "string" || field.type === "date")
                type = "S";
            else if (field.type === "number")
                type = "N";
            if (field.references && serial)
                type = "N";
            if (!type || col === "id" || attrs.has(col))
                continue;
            attrs.set(col, type);
            gsis.push({
                IndexName: `${col}-index`,
                KeySchema: [{ AttributeName: col, KeyType: "HASH" }],
                Projection: { ProjectionType: "ALL" },
            });
        }
        defs.push({
            model: key,
            ttlAttribute: hasExpiry && naming.ttlAttribute !== false ? naming.ttlAttribute || "_ttl" : undefined,
            input: {
                TableName: name,
                BillingMode: "PAY_PER_REQUEST",
                KeySchema: [{ AttributeName: "id", KeyType: "HASH" }],
                AttributeDefinitions: [...attrs].map(([AttributeName, AttributeType]) => ({
                    AttributeName,
                    AttributeType,
                })),
                GlobalSecondaryIndexes: gsis.length ? gsis : undefined,
            },
        });
    }
    if (naming.uniqueConstraints !== false) {
        defs.push({
            model: UNIQUE_MODEL,
            ttlAttribute: naming.ttlAttribute !== false ? naming.ttlAttribute || "_ttl" : undefined,
            input: {
                TableName: resolveTableName(UNIQUE_MODEL, naming),
                BillingMode: "PAY_PER_REQUEST",
                KeySchema: [{ AttributeName: "id", KeyType: "HASH" }],
                AttributeDefinitions: [{ AttributeName: "id", AttributeType: "S" }],
            },
        });
    }
    return defs;
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
async function waitActive(client, table, timeoutMs = 10 * 60_000) {
    const start = Date.now();
    for (;;) {
        const d = await client.send(new DescribeTableCommand({ TableName: table }));
        const t = d.Table;
        const ready = t.TableStatus === "ACTIVE" &&
            (t.GlobalSecondaryIndexes ?? []).every((g) => g.IndexStatus === "ACTIVE");
        if (ready)
            return t;
        if (Date.now() - start > timeoutMs)
            throw new Error(`Timed out waiting for ${table}`);
        await sleep(500);
    }
}
/**
 * Create every table Better Auth needs (idempotent). Existing tables get any
 * missing GSIs added (one at a time, as DynamoDB requires) when
 * `addMissingIndexes` is true. Intended for development, tests and simple
 * deployments — use the CloudFormation template for infrastructure-as-code.
 */
export async function createTables(client, authOptions, options = {}) {
    const created = [];
    for (const def of getTableDefinitions(authOptions, options)) {
        const name = def.input.TableName;
        let existing;
        try {
            existing = (await client.send(new DescribeTableCommand({ TableName: name }))).Table;
        }
        catch (e) {
            if (e?.name !== "ResourceNotFoundException")
                throw e;
        }
        if (!existing) {
            try {
                await client.send(new CreateTableCommand(def.input));
                created.push(name);
            }
            catch (e) {
                if (e?.name !== "ResourceInUseException")
                    throw e;
            }
            await waitActive(client, name);
            if (def.ttlAttribute && options.enableTTL !== false) {
                try {
                    await client.send(new UpdateTimeToLiveCommand({
                        TableName: name,
                        TimeToLiveSpecification: { AttributeName: def.ttlAttribute, Enabled: true },
                    }));
                }
                catch {
                    /* TTL is an optimisation; some local emulators do not support it */
                }
            }
            continue;
        }
        if (!options.addMissingIndexes)
            continue;
        const have = new Set((existing.GlobalSecondaryIndexes ?? []).map((g) => g.IndexName));
        for (const gsi of def.input.GlobalSecondaryIndexes ?? []) {
            if (have.has(gsi.IndexName))
                continue;
            const attr = gsi.KeySchema[0].AttributeName;
            const type = def.input.AttributeDefinitions.find((a) => a.AttributeName === attr);
            const update = (create) => client.send(new UpdateTableCommand({
                TableName: name,
                AttributeDefinitions: [type],
                GlobalSecondaryIndexUpdates: [{ Create: create }],
            }));
            try {
                await update(gsi);
            }
            catch (e) {
                // provisioned tables (and some emulators) require explicit throughput
                if (!/provisionedThroughput/i.test(String(e?.message)))
                    throw e;
                await update({
                    ...gsi,
                    ProvisionedThroughput: {
                        ReadCapacityUnits: existing.ProvisionedThroughput?.ReadCapacityUnits || 5,
                        WriteCapacityUnits: existing.ProvisionedThroughput?.WriteCapacityUnits || 5,
                    },
                });
            }
            await waitActive(client, name);
        }
    }
    return created;
}
/** A CloudFormation template (JSON) declaring every table. */
export function generateCloudFormation(authOptions, naming = {}) {
    const Resources = {};
    for (const def of getTableDefinitions(authOptions, naming)) {
        const logicalId = "BetterAuth" +
            def.model.replace(/(^|[^a-zA-Z0-9])([a-zA-Z0-9])/g, (_, __, c) => c.toUpperCase()) +
            "Table";
        const { BillingMode, ...rest } = def.input;
        Resources[logicalId] = {
            Type: "AWS::DynamoDB::Table",
            DeletionPolicy: "Retain",
            UpdateReplacePolicy: "Retain",
            Properties: {
                ...rest,
                BillingMode,
                PointInTimeRecoverySpecification: { PointInTimeRecoveryEnabled: true },
                SSESpecification: { SSEEnabled: true },
                ...(def.ttlAttribute
                    ? { TimeToLiveSpecification: { AttributeName: def.ttlAttribute, Enabled: true } }
                    : {}),
            },
        };
    }
    return {
        AWSTemplateFormatVersion: "2010-09-09",
        Description: "DynamoDB tables for Better Auth (generated by better-auth-dynamodb)",
        Resources,
    };
}
