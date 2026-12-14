import {
  DeleteCommand,
  GetCommand,
  PutCommand,
  TransactWriteCommand,
  UpdateCommand,
  type DynamoDBDocumentClient,
} from "@aws-sdk/lib-dynamodb";

/**
 * dynalite (the in-process DynamoDB emulator used for tests) does not
 * implement TransactWriteItems. This test-only shim emulates it with the same
 * guarantees DynamoDB gives:
 *
 * - every request goes through one global lock, so a transaction is atomic
 *   with respect to every other request;
 * - all conditions are evaluated before anything is written, and the whole
 *   transaction is cancelled (TransactionCanceledException with per-item
 *   CancellationReasons) if any of them fails;
 * - two operations on the same item in one transaction are rejected.
 *
 * Set DYNAMODB_ENDPOINT to test against DynamoDB Local / AWS instead.
 */
export function installTransactShim(doc: DynamoDBDocumentClient) {
  const send = doc.send.bind(doc) as any;
  let lock: Promise<unknown> = Promise.resolve();
  const exclusive = <T>(fn: () => Promise<T>): Promise<T> => {
    const run = lock.then(fn, fn);
    lock = run.catch(() => undefined);
    return run;
  };

  (doc as any).send = (cmd: any, ...rest: any[]) =>
    exclusive(async () => {
      if (!(cmd instanceof TransactWriteCommand)) return send(cmd, ...rest);
      const items = cmd.input.TransactItems ?? [];
      if (items.length > 100) throw new Error("TransactWriteItems: more than 100 items");
      const seen = new Set<string>();
      const reasons: { Code: string }[] = [];
      for (const it of items) {
        const op: any = it.Put ?? it.Delete ?? it.Update ?? it.ConditionCheck;
        const key = it.Put ? await keyOf(op.TableName, it.Put.Item!) : op.Key;
        const id = `${op.TableName}|${JSON.stringify(key)}`;
        if (seen.has(id)) {
          const e: any = new Error("Transaction request cannot include multiple operations on one item");
          e.name = "ValidationException";
          throw e;
        }
        seen.add(id);
        const cur = (await send(new GetCommand({ TableName: op.TableName, Key: key, ConsistentRead: true })))
          .Item;
        const ok = op.ConditionExpression
          ? evaluate(op.ConditionExpression, cur, op.ExpressionAttributeNames ?? {}, op.ExpressionAttributeValues ?? {})
          : true;
        reasons.push({ Code: ok ? "None" : "ConditionalCheckFailed" });
      }
      if (reasons.some((r) => r.Code !== "None")) {
        const e: any = new Error("Transaction cancelled");
        e.name = "TransactionCanceledException";
        e.CancellationReasons = reasons;
        throw e;
      }
      // Under the lock the conditions still hold, so the writes cannot fail.
      for (const it of items) {
        if (it.Put) await send(new PutCommand(it.Put as any));
        else if (it.Delete) await send(new DeleteCommand(it.Delete as any));
        else if (it.Update) await send(new UpdateCommand(it.Update as any));
      }
      return {};
    });

  const pkCache = new Map<string, string>();
  async function keyOf(table: string, item: Record<string, unknown>) {
    let pk = pkCache.get(table);
    if (!pk) {
      const { DescribeTableCommand } = await import("@aws-sdk/client-dynamodb");
      const d = await send(new DescribeTableCommand({ TableName: table }));
      pk = d.Table.KeySchema.find((k: any) => k.KeyType === "HASH").AttributeName as string;
      pkCache.set(table, pk);
    }
    return { [pk]: item[pk] };
  }
  return doc;
}

/** Evaluates the condition grammar the adapter emits: terms joined by AND / OR. */
function evaluate(
  expr: string,
  item: Record<string, unknown> | undefined,
  names: Record<string, string>,
  values: Record<string, unknown>,
): boolean {
  const attr = (n: string) => (item ? item[names[n] ?? n] : undefined);
  const term = (t: string): boolean => {
    t = t.trim().replace(/^\((.*)\)$/, "$1");
    let m = /^attribute_exists\((#\w+)\)$/.exec(t);
    if (m) return attr(m[1]!) !== undefined;
    m = /^attribute_not_exists\((#\w+)\)$/.exec(t);
    if (m) return attr(m[1]!) === undefined;
    m = /^(#\w+)\s*=\s*(:\w+)$/.exec(t);
    if (m) {
      const a = attr(m[1]!);
      return a !== undefined && JSON.stringify(a) === JSON.stringify(values[m[2]!]);
    }
    throw new Error(`shim: unsupported condition term "${t}"`);
  };
  return expr
    .split(/\s+OR\s+/)
    .some((disjunct) => disjunct.split(/\s+AND\s+/).every(term));
}
