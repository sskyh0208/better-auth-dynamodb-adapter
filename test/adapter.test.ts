import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { DynamoDBDocumentClient } from "@aws-sdk/lib-dynamodb";
import { installTransactShim } from "./shim";
import {
  authFlowTestSuite,
  caseInsensitiveTestSuite,
  joinsTestSuite,
  normalTestSuite,
  testAdapter,
  transactionsTestSuite,
  uuidTestSuite,
} from "@better-auth/test-utils/adapter";
// @ts-ignore
import dynalite from "dynalite";
import { createTables, dynamodbAdapter } from "../src/index";

const server = dynalite({ createTableMs: 0, deleteTableMs: 0, updateTableMs: 0 });
await new Promise<void>((r) => server.listen(0, () => r()));
const port = (server.address() as any).port;

const client = new DynamoDBClient({
  endpoint: `http://127.0.0.1:${port}`,
  region: "local",
  credentials: { accessKeyId: "x", secretAccessKey: "x" },
});

const prefix = "t_";

/**
 * Set DYNAMODB_ENDPOINT to run against DynamoDB Local / real DynamoDB.
 * Otherwise dynalite is used; it does not implement TransactWriteItems, so a
 * test-only shim emulates it (all conditions are checked first, then writes).
 */
const realEndpoint = process.env.DYNAMODB_ENDPOINT;
const target = realEndpoint
  ? new DynamoDBClient({ endpoint: realEndpoint, region: process.env.AWS_REGION ?? "local" })
  : client;
const doc = DynamoDBDocumentClient.from(target, {
  marshallOptions: { removeUndefinedValues: true },
});
if (!realEndpoint) installTransactShim(doc);

const { execute } = await testAdapter({
  adapter: () => dynamodbAdapter({ client: doc, tablePrefix: prefix, onScan: false }),
  runMigrations: async (options) => {
    await createTables(target, options, { tablePrefix: prefix, addMissingIndexes: true });
  },
  tests: [
    normalTestSuite(),
    transactionsTestSuite(),
    caseInsensitiveTestSuite(),
    joinsTestSuite(),
    uuidTestSuite(),
    authFlowTestSuite(),
  ],
  onFinish: async () => {
    server.close();
  },
});

execute();
