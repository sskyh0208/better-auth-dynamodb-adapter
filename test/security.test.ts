/**
 * Uniqueness and lost-update protection. DynamoDB has no unique constraints,
 * so these reproduce the races that a SQL database would reject.
 */
import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { DeleteCommand, DynamoDBDocumentClient, ScanCommand } from "@aws-sdk/lib-dynamodb";
import { betterAuth } from "better-auth";
// @ts-ignore
import dynalite from "dynalite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createTables, dynamodbAdapter } from "../src/index";
import { installTransactShim } from "./shim";

const server = dynalite({ createTableMs: 0, deleteTableMs: 0, updateTableMs: 0 });
await new Promise<void>((r) => server.listen(0, () => r()));
const client = new DynamoDBClient({
  endpoint: `http://127.0.0.1:${(server.address() as any).port}`,
  region: "local",
  credentials: { accessKeyId: "x", secretAccessKey: "x" },
});
const doc = installTransactShim(
  DynamoDBDocumentClient.from(client, { marshallOptions: { removeUndefinedValues: true } }),
);
const prefix = "s_";
const opts = {
  baseURL: "http://localhost:3000",
  secret: "a-very-long-secret-for-tests-only-0123456789",
  emailAndPassword: { enabled: true },
};
const auth = betterAuth({ ...opts, database: dynamodbAdapter({ client: doc, tablePrefix: prefix }) });
let ctx: Awaited<typeof auth.$context>;

beforeAll(async () => {
  await createTables(client, opts as any, { tablePrefix: prefix });
  ctx = await auth.$context;
});
afterAll(() => server.close());

const usersWith = (email: string) =>
  ctx.adapter.findMany<any>({ model: "user", where: [{ field: "email", value: email }] });

const newUser = (email: string, name = "u") =>
  ctx.adapter.create<any>({ model: "user", data: { name, email, emailVerified: false } });

describe("unique constraints", () => {
  it("allows only one of many concurrent sign-ups with the same email", async () => {
    const results = await Promise.allSettled(
      Array.from({ length: 10 }, (_, i) =>
        auth.api.signUpEmail({
          body: { email: "dup@example.com", password: "password-123456", name: `u${i}` },
        }),
      ),
    );
    expect(results.filter((r) => r.status === "fulfilled")).toHaveLength(1);
    expect(await usersWith("dup@example.com")).toHaveLength(1);
  });

  it("links one provider account to only one user under concurrency", async () => {
    const results = await Promise.allSettled(
      Array.from({ length: 8 }, (_, i) =>
        ctx.internalAdapter.createOAuthUser(
          { email: `gh${i}@example.com`, name: "g", emailVerified: true },
          { providerId: "github", accountId: "same-gh-id" },
        ),
      ),
    );
    expect(results.filter((r) => r.status === "fulfilled")).toHaveLength(1);
    const accounts = await ctx.adapter.findMany<any>({
      model: "account",
      where: [
        { field: "providerId", value: "github" },
        { field: "accountId", value: "same-gh-id" },
      ],
    });
    expect(accounts).toHaveLength(1);
    // the same accountId on another provider is fine
    await ctx.internalAdapter.createOAuthUser(
      { email: "google-user@example.com", name: "g", emailVerified: true },
      { providerId: "google", accountId: "same-gh-id" },
    );
  });

  it("rejects changing an email to one that is taken, and frees the old one", async () => {
    const a = await newUser("a@example.com");
    await newUser("b@example.com");
    await expect(
      ctx.adapter.update({ model: "user", where: [{ field: "id", value: a.id }], update: { email: "b@example.com" } }),
    ).rejects.toThrow(/unique/i);
    await ctx.adapter.update({
      model: "user",
      where: [{ field: "id", value: a.id }],
      update: { email: "a2@example.com" },
    });
    await newUser("a@example.com"); // old address is free again
    await expect(newUser("a2@example.com")).rejects.toThrow(/unique/i);
  });

  it("frees the email when the user is deleted (delete, deleteMany, consumeOne)", async () => {
    const u = await newUser("gone@example.com");
    await ctx.adapter.delete({ model: "user", where: [{ field: "id", value: u.id }] });
    const u2 = await newUser("gone@example.com");
    await ctx.adapter.deleteMany({ model: "user", where: [{ field: "email", value: "gone@example.com" }] });
    const u3 = await newUser("gone@example.com");
    expect([u.id, u2.id, u3.id].every(Boolean)).toBe(true);
    await ctx.adapter.consumeOne({ model: "user", where: [{ field: "id", value: u3.id }] });
    await newUser("gone@example.com");
  });

  it("recovers from a stale reservation whose owner no longer exists", async () => {
    const u = await newUser("stale@example.com");
    // simulate a row removed outside the adapter (console, script, TTL...)
    await doc.send(new DeleteCommand({ TableName: `${prefix}user`, Key: { id: u.id } }));
    const again = await newUser("stale@example.com");
    expect(again.id).not.toBe(u.id);
    expect(await usersWith("stale@example.com")).toHaveLength(1);
  });

  it("enforces uniqueness inside transactions", async () => {
    await newUser("txdup@example.com");
    await expect(
      ctx.adapter.transaction(async (tx) => {
        await tx.create({ model: "user", data: { name: "t", email: "other-tx@example.com", emailVerified: false } });
        await tx.create({ model: "user", data: { name: "t", email: "txdup@example.com", emailVerified: false } });
      }),
    ).rejects.toThrow(/unique/i);
    expect(await usersWith("other-tx@example.com")).toHaveLength(0); // rolled back
  });

  it("does not leave reservations behind", async () => {
    const users = await ctx.adapter.findMany<any>({ model: "user", where: [], limit: 10_000 });
    const accounts = await ctx.adapter.findMany<any>({ model: "account", where: [], limit: 10_000 });
    const sessions = await ctx.adapter.findMany<any>({ model: "session", where: [], limit: 10_000 });
    const markers = (await doc.send(new ScanCommand({ TableName: `${prefix}uniqueConstraint` }))).Items!;
    expect(markers.length).toBe(users.length + accounts.length + sessions.length);
  });
});

describe("transactions do not lose concurrent updates", () => {
  it("aborts when a row it writes was changed outside it before commit", async () => {
    const u = await newUser("lost@example.com", "original");
    await expect(
      ctx.adapter.transaction(async (tx) => {
        await tx.update({ model: "user", where: [{ field: "id", value: u.id }], update: { emailVerified: true } });
        // e.g. an admin bans / renames the user before the transaction commits
        await ctx.adapter.update({ model: "user", where: [{ field: "id", value: u.id }], update: { name: "changed-outside" } });
      }),
    ).rejects.toThrow(/concurrent/i);
    const after = await ctx.adapter.findOne<any>({ model: "user", where: [{ field: "id", value: u.id }] });
    expect(after.name).toBe("changed-outside");
    expect(after.emailVerified).toBe(false);
  });

  it("still commits when nothing changed concurrently", async () => {
    const u = await newUser("ok-tx@example.com", "before");
    await ctx.adapter.transaction(async (tx) => {
      await tx.update({ model: "user", where: [{ field: "id", value: u.id }], update: { name: "after" } });
      await tx.update({ model: "user", where: [{ field: "id", value: u.id }], update: { emailVerified: true } });
    });
    const after = await ctx.adapter.findOne<any>({ model: "user", where: [{ field: "id", value: u.id }] });
    expect([after.name, after.emailVerified]).toEqual(["after", true]);
  });
});
