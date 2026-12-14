/**
 * Behaviour the official suite does not cover: access paths (no scans for the
 * hot lookups), atomicity under concurrency, transactions, TTL, nulls,
 * pagination, and real Better Auth flows (password, 2FA/TOTP, social).
 */
import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { DynamoDBDocumentClient, GetCommand } from "@aws-sdk/lib-dynamodb";
import { createOTP } from "@better-auth/utils/otp";
import { betterAuth } from "better-auth";
import { twoFactor } from "better-auth/plugins";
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

const scans: string[] = [];
const prefix = "x_";
const authOptions = {
  baseURL: "http://localhost:3000",
  secret: "a-very-long-secret-for-tests-only-0123456789",
  emailAndPassword: { enabled: true },
  socialProviders: { github: { clientId: "id", clientSecret: "secret" } },
  plugins: [twoFactor({ issuer: "test" })],
  user: { additionalFields: { credits: { type: "number" as const, required: false } } },
};
const auth = betterAuth({
  ...authOptions,
  database: dynamodbAdapter({
    client: doc,
    tablePrefix: prefix,
    onScan: ({ table, where }) => scans.push(`${table}:${where.map((w) => w.field).join("+")}`),
  }),
});
let ctx: Awaited<typeof auth.$context>;

beforeAll(async () => {
  await createTables(client, authOptions as any, { tablePrefix: prefix });
  ctx = await auth.$context;
});
afterAll(() => server.close());

const raw = async (table: string, id: string) =>
  (await doc.send(new GetCommand({ TableName: prefix + table, Key: { id } }))).Item;

describe("Better Auth flows", () => {
  let cookie = "";

  it("signs up and signs in with email + password", async () => {
    const up = await auth.api.signUpEmail({
      body: { email: "Alice@Example.com", password: "correct-horse-battery", name: "Alice" },
    });
    expect(up.user.email).toBe("alice@example.com");
    const res = await auth.api.signInEmail({
      body: { email: "alice@example.com", password: "correct-horse-battery" },
      asResponse: true,
    });
    expect(res.status).toBe(200);
    cookie = res.headers.get("set-cookie")!.split(";")[0]!;
    const session = await auth.api.getSession({ headers: new Headers({ cookie }) });
    expect(session?.user.email).toBe("alice@example.com");
    await expect(
      auth.api.signInEmail({ body: { email: "alice@example.com", password: "wrong-password" } }),
    ).rejects.toThrow();
  });

  it("enables 2FA and verifies a TOTP code", async () => {
    const headers = new Headers({ cookie });
    const enabled = await auth.api.enableTwoFactor({
      body: { password: "correct-horse-battery" },
      headers,
    });
    const secret = new URL(enabled.totpURI).searchParams.get("secret")!;
    const code = await createOTP(secret, { digits: 6, period: 30 }).totp();
    // decode: better-auth stores the secret base32 in the URI
    const verified = await auth.api.verifyTOTP({ body: { code }, headers }).catch(async () => {
      const { base32 } = await import("@better-auth/utils/base32");
      const plain = new TextDecoder().decode(base32.decode(secret));
      const c = await createOTP(plain, { digits: 6, period: 30 }).totp();
      return auth.api.verifyTOTP({ body: { code: c }, headers });
    });
    expect(verified.token).toBeTruthy();
    const user = await ctx.adapter.findOne<any>({
      model: "user",
      where: [{ field: "email", value: "alice@example.com" }],
    });
    expect(user.twoFactorEnabled).toBe(true);
    const tf = await ctx.adapter.findOne<any>({
      model: "twoFactor",
      where: [{ field: "userId", value: user.id }],
    });
    expect(tf?.backupCodes).toBeTruthy();
  });

  it("creates and finds a social (GitHub) user", async () => {
    const created = await ctx.internalAdapter.createOAuthUser(
      { email: "bob@example.com", name: "Bob", emailVerified: true, image: null },
      { providerId: "github", accountId: "gh-12345", accessToken: "t" },
    );
    const found: any = await ctx.internalAdapter.findAccountOwnerByKey({
      providerId: "github",
      accountId: "gh-12345",
    });
    expect(found?.kind).toBe("owned");
    expect(found?.user.id).toBe(created.user.id);
    expect(found?.account.accountId).toBe("gh-12345");
    const byEmail: any = await ctx.internalAdapter.findUserByEmail("bob@example.com", {
      includeAccounts: true,
    });
    expect(byEmail?.accounts?.[0]?.providerId).toBe("github");
  });

  it("served the hot lookups without table scans", () => {
    const hot = scans.filter((s) =>
      /(user:email|session:token|account:(accountId|userId)|verification:identifier|twoFactor:userId)/.test(s),
    );
    expect(hot).toEqual([]);
  });
});

describe("storage semantics", () => {
  it("keeps explicit nulls distinct and writes a TTL for expiring rows", async () => {
    const u = await ctx.adapter.create<any>({
      model: "user",
      data: { name: "N", email: "n@example.com", emailVerified: false, image: null },
    });
    const item = await raw("user", u.id);
    expect(item!.image).toBeUndefined();
    expect(item!._nulls).toContain("image");
    const back = await ctx.adapter.findOne<any>({ model: "user", where: [{ field: "id", value: u.id }] });
    expect(back.image).toBeNull();
    await ctx.adapter.update({ model: "user", where: [{ field: "id", value: u.id }], update: { image: "x" } });
    expect((await raw("user", u.id))!._nulls).toBeUndefined();

    const exp = new Date(Date.now() + 3600_000);
    const s = await ctx.adapter.create<any>({
      model: "session",
      data: { userId: u.id, token: "tok-ttl", expiresAt: exp, createdAt: new Date(), updatedAt: new Date() },
    });
    expect((await raw("session", s.id))!._ttl).toBe(Math.floor(exp.getTime() / 1000));
    const exp2 = new Date(Date.now() + 7200_000);
    await ctx.adapter.update({ model: "session", where: [{ field: "id", value: s.id }], update: { expiresAt: exp2 } });
    expect((await raw("session", s.id))!._ttl).toBe(Math.floor(exp2.getTime() / 1000));
    const out = await ctx.adapter.findOne<any>({ model: "session", where: [{ field: "token", value: "tok-ttl" }] });
    expect(out._ttl).toBeUndefined();
    expect(out.expiresAt).toBeInstanceOf(Date);
  });

  it("consumeOne hands a single-use token to exactly one concurrent caller", async () => {
    await ctx.adapter.create({
      model: "verification",
      data: { identifier: "reset:abc", value: "v", expiresAt: new Date(Date.now() + 60_000) },
    });
    const results = await Promise.all(
      Array.from({ length: 20 }, () =>
        ctx.adapter.consumeOne({ model: "verification", where: [{ field: "identifier", value: "reset:abc" }] }),
      ),
    );
    expect(results.filter(Boolean)).toHaveLength(1);
  });

  it("incrementOne never overshoots a guarded counter under contention", async () => {
    const u = await ctx.adapter.create<any>({
      model: "user",
      data: { name: "counter", email: "c@example.com", emailVerified: false, credits: 5 },
    });
    const results = await Promise.all(
      Array.from({ length: 20 }, () =>
        ctx.adapter.incrementOne<any>({
          model: "user",
          where: [
            { field: "id", value: u.id },
            { field: "credits", operator: "gt", value: 0 },
          ],
          increment: { credits: -1 },
        }),
      ),
    );
    expect(results.filter(Boolean)).toHaveLength(5);
    const after = await ctx.adapter.findOne<any>({ model: "user", where: [{ field: "id", value: u.id }] });
    expect(after.credits).toBe(0);
  });

  it("commits transactions atomically and rolls back on error", async () => {
    await ctx.adapter.transaction(async (tx) => {
      const u = await tx.create<any>({
        model: "user",
        data: { name: "T", email: "t@example.com", emailVerified: false },
      });
      const seen = await tx.findOne<any>({ model: "user", where: [{ field: "email", value: "t@example.com" }] });
      expect(seen?.id).toBe(u.id); // read-your-writes
      await tx.update({ model: "user", where: [{ field: "id", value: u.id }], update: { name: "T2" } });
      expect(await ctx.adapter.findOne({ model: "user", where: [{ field: "id", value: u.id }] })).toBeNull();
    });
    const after = await ctx.adapter.findOne<any>({ model: "user", where: [{ field: "email", value: "t@example.com" }] });
    expect(after.name).toBe("T2");

    await expect(
      ctx.adapter.transaction(async (tx) => {
        await tx.delete({ model: "user", where: [{ field: "id", value: after.id }] });
        await tx.create({ model: "user", data: { name: "R", email: "r@example.com", emailVerified: false } });
        throw new Error("boom");
      }),
    ).rejects.toThrow("boom");
    expect(await ctx.adapter.findOne({ model: "user", where: [{ field: "id", value: after.id }] })).not.toBeNull();
    expect(await ctx.adapter.findOne({ model: "user", where: [{ field: "email", value: "r@example.com" }] })).toBeNull();
  });

  it("paginates through multi-megabyte scans and queries", async () => {
    const big = "x".repeat(20_000);
    const ids: string[] = [];
    for (let i = 0; i < 160; i++) {
      const u = await ctx.adapter.create<any>({
        model: "user",
        data: { name: big, email: `p${i}@bulk.example.com`, emailVerified: i % 2 === 0 },
      });
      ids.push(u.id);
    }
    const all = await ctx.adapter.findMany<any>({
      model: "user",
      where: [{ field: "email", operator: "ends_with", value: "@bulk.example.com" }],
      limit: 1000,
    });
    expect(all).toHaveLength(160);
    expect(
      await ctx.adapter.count({ model: "user", where: [{ field: "emailVerified", value: true }, { field: "email", operator: "ends_with", value: "@bulk.example.com" }] }),
    ).toBe(80);
    const page = await ctx.adapter.findMany<any>({
      model: "user",
      where: [{ field: "email", operator: "ends_with", value: "@bulk.example.com" }],
      sortBy: { field: "email", direction: "asc" },
      limit: 10,
      offset: 5,
    });
    expect(page.map((u) => u.email)).toEqual(
      ids
        .map((_, i) => `p${i}@bulk.example.com`)
        .sort((a, b) => a.localeCompare(b))
        .slice(5, 15),
    );
    const deleted = await ctx.adapter.deleteMany({
      model: "user",
      where: [{ field: "email", operator: "ends_with", value: "@bulk.example.com" }],
    });
    expect(deleted).toBe(160);
  });
});
