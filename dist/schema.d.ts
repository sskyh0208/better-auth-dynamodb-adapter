/**
 * Table definitions derived from the Better Auth schema: programmatic creation
 * (createTables) and a CloudFormation template for production.
 */
import { type CreateTableCommandInput, type DynamoDBClient } from "@aws-sdk/client-dynamodb";
import type { BetterAuthOptions } from "better-auth";
export interface TableNamingOptions {
    /** Prefix added to every table name. Default: "" */
    tablePrefix?: string;
    /** Full control over the physical table name. Receives the model name. */
    tableName?: (model: string) => string;
    /** Use plural model names (user -> users). Default: false */
    usePlural?: boolean;
    /**
     * Attribute name used for DynamoDB TTL on expiring models
     * (session, verification, ...). `false` disables it. Default: "_ttl"
     */
    ttlAttribute?: string | false;
    /**
     * Extra fields to create a GSI for, per model key, on top of the fields the
     * schema marks unique / indexed / referenced.
     * Default: { account: ["accountId"] } (used by social sign-in lookups).
     */
    extraIndexes?: Record<string, string[]>;
    /**
     * Enforce unique fields (user.email, session.token, ...) and composite
     * uniques with a reservation table, like a SQL UNIQUE constraint.
     * Strongly recommended. Default: true
     */
    uniqueConstraints?: boolean;
    /**
     * Field combinations that must be unique together, per model key.
     * Default: { account: [["providerId", "accountId"]] }
     */
    compositeUniques?: Record<string, string[][]>;
}
/** Logical name of the table holding unique-constraint reservations. */
export declare const UNIQUE_MODEL = "uniqueConstraint";
/** Combinations of fields (per model key) whose values must be unique together. */
export declare const DEFAULT_COMPOSITE_UNIQUES: Record<string, string[][]>;
export declare const DEFAULT_EXTRA_INDEXES: Record<string, string[]>;
export interface TableDefinition {
    model: string;
    input: CreateTableCommandInput;
    ttlAttribute?: string;
}
export declare const resolveTableName: (model: string, o: TableNamingOptions) => string;
/** Models whose rows carry an `expiresAt` date and get a TTL attribute. */
export declare const EXPIRES_FIELD = "expiresAt";
/**
 * Build CreateTable inputs for every model of the given Better Auth options
 * (core tables + every plugin's tables). A GSI is created for each field that
 * is unique, indexed or a foreign key.
 */
export declare function getTableDefinitions(authOptions: BetterAuthOptions, naming?: TableNamingOptions): TableDefinition[];
/**
 * Create every table Better Auth needs (idempotent). Existing tables get any
 * missing GSIs added (one at a time, as DynamoDB requires) when
 * `addMissingIndexes` is true. Intended for development, tests and simple
 * deployments — use the CloudFormation template for infrastructure-as-code.
 */
export declare function createTables(client: DynamoDBClient, authOptions: BetterAuthOptions, options?: TableNamingOptions & {
    addMissingIndexes?: boolean;
    enableTTL?: boolean;
}): Promise<string[]>;
/** A CloudFormation template (JSON) declaring every table. */
export declare function generateCloudFormation(authOptions: BetterAuthOptions, naming?: TableNamingOptions): {
    AWSTemplateFormatVersion: string;
    Description: string;
    Resources: Record<string, unknown>;
};
