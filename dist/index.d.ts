import type { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import type { DynamoDBDocumentClient } from "@aws-sdk/lib-dynamodb";
import type { BetterAuthOptions } from "better-auth";
import { type DBAdapterDebugLogOption } from "better-auth/adapters";
import { type ScanNotice } from "./store.js";
export { UniqueConstraintError } from "./store.js";
import { type TableNamingOptions } from "./schema.js";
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
export declare const dynamodbAdapter: (config: DynamoDBAdapterConfig) => (options: BetterAuthOptions) => import("better-auth").DBAdapter<BetterAuthOptions>;
