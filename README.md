# better-auth-dynamodb-adapter

[Better Auth](https://better-auth.com) を Amazon DynamoDB で動かすためのデータベースアダプタです。

- Better Auth 公式のアダプタテストスイート（通常・結合（join）・UUID・大文字小文字無視・トランザクション・認証フロー）を **357件すべてパス**
- メール＋パスワード、ソーシャルログイン（Google / GitHub など）、2FA（TOTP）、その他プラグインのテーブルにも自動で対応
- 主要な検索（メールアドレス、セッショントークン、OAuth アカウント、検証トークンなど）は GSI を使い、テーブル全体のスキャンは行わない
- 使い捨てトークンの消費（`consumeOne`）とカウンタ更新（`incrementOne`）は条件付き書き込みで原子的に実行
- メールアドレス、セッショントークン、「プロバイダー＋アカウントID」の重複を DynamoDB 側で防ぐ（SQL のユニーク制約と同じ働き）
- トランザクションは `TransactWriteItems` で一括コミットし、失敗時は何も書き込まない。コミット前に他のリクエストが同じ行を変えていたら、上書きせずに中止する
- `session` / `verification` には DynamoDB TTL 用の属性を自動で付けるので、期限切れの行は自動で消える

対応バージョン: `better-auth >= 1.7`、AWS SDK v3。

---

## インストール

```bash
npm install better-auth @aws-sdk/client-dynamodb @aws-sdk/lib-dynamodb
# このアダプタ（GitHub から）
npm install github:sskyh0208/better-auth-dynamodb-adapter
```

## 使い方

```ts
// auth.ts
import { betterAuth } from "better-auth";
import { twoFactor } from "better-auth/plugins";
import { DynamoDBClient } from "@aws-sdk/client-dynamodb";
import { dynamodbAdapter } from "better-auth-dynamodb-adapter";

const client = new DynamoDBClient({ region: "ap-northeast-1" });

export const auth = betterAuth({
  database: dynamodbAdapter({
    client,
    tablePrefix: "myapp_", // テーブル名は myapp_user, myapp_session, ...
  }),
  socialProviders: {
    google: {
      clientId: process.env.GOOGLE_CLIENT_ID!,
      clientSecret: process.env.GOOGLE_CLIENT_SECRET!,
    },
    github: {
      clientId: process.env.GITHUB_CLIENT_ID!,
      clientSecret: process.env.GITHUB_CLIENT_SECRET!,
    },
  },
  // 必要ならパスワード認証や 2FA も同じアダプタのまま使える
  emailAndPassword: { enabled: true },
  plugins: [twoFactor()],
});
```

## テーブルの作成

テーブルは Better Auth の設定（使っているプラグインを含む）から自動で組み立てられます。
**アダプタに渡すのと同じ設定**（`plugins` やフィールド名の変更など）を使ってください。

### A. コードから作る（開発・テスト・小規模向け）

```ts
import { createTables } from "better-auth-dynamodb-adapter";

await createTables(client, authOptions, {
  tablePrefix: "myapp_",
  addMissingIndexes: true, // 既存テーブルに足りない GSI を追加する
});
```

何度実行しても問題ありません。既にあるテーブルはそのまま残ります。

### B. CloudFormation（本番向け）

```ts
import { writeFileSync } from "node:fs";
import { generateCloudFormation } from "better-auth-dynamodb-adapter";

writeFileSync(
  "auth-tables.json",
  JSON.stringify(generateCloudFormation(authOptions, { tablePrefix: "myapp_" }), null, 2),
);
```

`npx @better-auth/cli generate` でも同じテンプレート（`better-auth-dynamodb.cfn.json`）が出力されます。
生成されるテンプレートでは、オンデマンド課金、ポイントインタイムリカバリ、暗号化、TTL、`DeletionPolicy: Retain` が有効になっています。

### 生成されるテーブル（標準構成＋twoFactor の例）

| テーブル | パーティションキー | GSI | TTL |
|---|---|---|---|
| user | id | email-index | – |
| session | id | token-index, userId-index | `_ttl` |
| account | id | userId-index, accountId-index | – |
| verification | id | identifier-index | `_ttl` |
| twoFactor | id | secret-index, userId-index | – |
| uniqueConstraint | id | – | `_ttl` |

`uniqueConstraint` はユニーク制約用の予約テーブルです（後述）。

GSI は、スキーマで unique / index / 外部キーになっているフィールドに自動で作られます。`account.accountId` の GSI はソーシャルログインでの検索に使うため、標準で追加しています。

自分でテーブルを作る場合のルールは次のとおりです。

- パーティションキーは `id`（文字列型）だけにし、ソートキーは付けない
- GSI はパーティションキー＝そのフィールド名にし、射影（Projection）は `ALL` にする
- 名前は自由です。アダプタは起動時に `DescribeTable` で実際の GSI を調べ、使えるものを自動で選びます

## オプション

```ts
dynamodbAdapter({
  client,                    // DynamoDBClient または DynamoDBDocumentClient（必須）
  tablePrefix: "myapp_",     // テーブル名の接頭辞
  tableName: (model) => `auth-${model}`, // 名前を完全に自分で決める場合
  usePlural: false,          // true にすると users, sessions のような複数形の名前になる
  consistentRead: true,      // GetItem / Scan を強い整合性で読む
  transaction: true,         // false にすると逐次実行（Better Auth の既定の動作）
  concurrency: 8,            // バッチ処理の並列数
  ttlAttribute: "_ttl",      // false で TTL 属性を付けない
  extraIndexes: { account: ["accountId"] }, // GSI を追加したいフィールド（モデルごと）
  onScan: true,              // テーブル全体のスキャンが起きたら警告を出す（関数も渡せる）
  uniqueConstraints: true,   // 重複を防ぐ予約テーブルを使う（false は非推奨）
  compositeUniques: { account: [["providerId", "accountId"]] }, // 組み合わせで重複を防ぐフィールド
});
```

`createTables` と `generateCloudFormation` には、`tablePrefix` / `tableName` / `usePlural` / `ttlAttribute` / `extraIndexes` / `uniqueConstraints` に**アダプタと同じ値**を渡してください。

## 仕組みと注意点

**検索の仕方。** where 条件を見て、最も安く済む読み方を選びます。

1. `id` の完全一致 → `GetItem`（`in` 指定なら `BatchGetItem`）
2. GSI があるフィールドの完全一致 → `Query`（`in` 指定なら複数の Query）
3. どちらも使えない場合 → `Scan`。このとき、DynamoDB 側で評価できる条件は FilterExpression として渡す

条件の最終的な判定は、どの経路でも Better Auth のリファレンス実装と同じ評価関数で行います。そのため `ends_with`、`OR`、大文字小文字を無視する比較なども正しく動きます。
ページングは最後まで自動で読み進めます。

**Scan が起きるのは、** GSI のないフィールドでの検索（admin プラグインのユーザー一覧や検索など）と、`OR` を含む条件のときです。
`onScan: true` にすると、スキャンが起きた箇所がログに出るので、必要に応じて `extraIndexes` で GSI を足してください。

**GSI は結果整合性です。** 書き込みの直後（通常はミリ秒単位）は、GSI 経由の検索に新しい値がまだ反映されていないことがあります。
`id` での読み込みは強い整合性です。原子的な操作（`consumeOne` / `incrementOne`）は、読み込み時点の値を条件にした書き込みで競合を検出し、競合したら再試行するので安全です。

**null の扱い。** DynamoDB では GSI のキーを NULL にできないため、null は属性を書かずに表します。
「null が明示的に入っている」と「一度も値が設定されていない」を区別するために、null のフィールド名を `_nulls` という属性に記録しています。

**重複の防止（ユニーク制約）。** DynamoDB にはユニーク制約がないため、「確認してから作る」だけでは、同時に来たリクエストで同じメールアドレスのユーザーが複数できてしまいます。
そこで、重複してはいけない値ごとに `uniqueConstraint` テーブルへ予約行を作り、本体の行と同じトランザクションで書きます。予約行が既にあれば書き込みは失敗し、`UniqueConstraintError` になります。
対象は、スキーマで `unique` になっているフィールド（`user.email`、`session.token`、username プラグインの `username` など）と、`account` の「`providerId` ＋ `accountId`」の組み合わせです。
メールアドレスの変更や行の削除では、予約も同時に付け替え・解放します。行がアダプタの外（コンソールやスクリプト）で消されて予約だけが残った場合は、次に同じ値で書き込むときに持ち主がいないことを確かめて、自動で回収します。
同時登録で負けたリクエストは、SQL でユニーク制約に当たったときと同じく、Better Auth からはエラー（HTTP 500）として返ります。

**トランザクション。** トランザクション中の書き込みはメモリ上にためておき、トランザクション内の読み込みにもその内容を反映します。
最後に `TransactWriteItems` でまとめてコミットします。各行には書き込みのたびに増えるバージョン番号（`_v`）があり、コミット時に「読んだときから変わっていないこと」を条件にします。他のリクエストが先に同じ行を変えていたら、上書きせずにトランザクション全体を中止します。
1回のトランザクションで書けるのは、行と予約を合わせて最大100件です（DynamoDB 側の制限）。

**料金への影響。** 予約を伴う書き込み（ユーザー作成、ログイン時のセッション作成、メールアドレス変更など）はトランザクションになるため、通常の書き込みより書き込みユニットを2〜3倍使います。ページを開くたびのセッション確認（読み込み）には影響しません。

**対応していないもの。** `advanced.database.generateId: "serial"`（連番の数値 ID）には対応していません。DynamoDB に自動採番の仕組みがないためです。標準の ID か `"uuid"` を使ってください。

**内部で使う属性。** `_ttl`、`_nulls`、`_v` は内部用で、Better Auth が返す結果には含まれません。

## テスト

```bash
npm install
npm test        # dynalite（DynamoDB 互換のエミュレータ）で全テストを実行
```

- `test/adapter.test.ts`: Better Auth 公式のアダプタテストスイート（357件）
- `test/security.test.ts`: 同じメールアドレスでの同時登録、同じ GitHub アカウントの同時紐付け、メールアドレス変更の重複、予約の解放と自動回収、トランザクション内の重複、コミット前に他のリクエストが行を変えた場合の中止
- `test/extra.test.ts`: 実際の認証フロー（パスワード登録とログイン、2FA の TOTP、GitHub アカウントの紐付け）、主要な検索でスキャンが起きないこと、並行実行時の原子性、トランザクション、TTL、null の扱い、数 MB にまたがるページング

dynalite は `TransactWriteItems` を実装していないため、テストではこれをエミュレートするシム（`test/shim.ts`）を使っています。シムは全リクエストを1本のロックで直列化し、すべての条件を確認してから書き込むので、DynamoDB と同じ「全部成功か全部失敗」の動きになります。
本物のトランザクションで確かめたい場合は、DynamoDB Local か AWS 上のテーブルに向けて実行してください。

```bash
DYNAMODB_ENDPOINT=http://localhost:8000 npm test -- test/adapter.test.ts
```

## ライセンス

MIT
