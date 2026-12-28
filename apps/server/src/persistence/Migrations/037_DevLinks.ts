import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

// Live public links to development servers. `label` is the secret part of the URL; `host` is the
// gateway host last confirmed, so the URL is known while the gateway is unreachable.
export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`CREATE TABLE dev_links (
    link_id TEXT PRIMARY KEY,
    label TEXT NOT NULL UNIQUE,
    host TEXT NOT NULL,
    thread_id TEXT NOT NULL,
    port INTEGER NOT NULL,
    path TEXT NOT NULL,
    created_at TEXT NOT NULL,
    expires_at TEXT NOT NULL
  )`;
});
