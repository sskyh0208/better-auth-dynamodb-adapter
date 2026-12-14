import {
  DeleteCommand,
  GetCommand,
  PutCommand,
  TransactWriteCommand,
  type DynamoDBDocumentClient,
} from "@aws-sdk/lib-dynamodb";

/**
 * dynalite (the in-process DynamoDB emulator used for tests) does not
 * implement TransactWriteItems. This test-only shim emulates it: all
 * conditions are checked first, then the writes are applied. Set
 * DYNAMODB_ENDPOINT to test against DynamoDB Local / AWS instead.
 */
export function installTransactShim(doc: DynamoDBDocumentClient) {
  const send = doc.send.bind(doc) as any;
  (doc as any).send = async (cmd: any, ...rest: any[]) => {
    if (!(cmd instanceof TransactWriteCommand)) return send(cmd, ...rest);
    const items = cmd.input.TransactItems ?? [];
    for (const it of items) {
      const op = it.Put ?? it.Delete!;
      if (!op.ConditionExpression) continue;
      const pk = op.ExpressionAttributeNames!["#pk"]!;
      const key = it.Put ? { [pk]: it.Put.Item![pk] } : it.Delete!.Key!;
      const cur = await send(new GetCommand({ TableName: op.TableName, Key: key, ConsistentRead: true }));
      if (!!cur.Item !== op.ConditionExpression.startsWith("attribute_exists")) {
        const e: any = new Error("Transaction cancelled");
        e.name = "TransactionCanceledException";
        e.CancellationReasons = [{ Code: "ConditionalCheckFailed" }];
        throw e;
      }
    }
    for (const it of items) {
      if (it.Put) await send(new PutCommand({ TableName: it.Put.TableName, Item: it.Put.Item }));
      else await send(new DeleteCommand({ TableName: it.Delete!.TableName, Key: it.Delete!.Key }));
    }
    return {};
  };
  return doc;
}
