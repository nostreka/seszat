import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`CREATE TABLE local_guidance (
    owner TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    revision TEXT NOT NULL,
    entries_json TEXT NOT NULL,
    PRIMARY KEY (owner, instance_id)
  )`;
  // A retired rollout can outlive the conversation and the library that created it.
  yield* sql`CREATE TABLE codex_guidance_sessions (
    native_id TEXT PRIMARY KEY COLLATE NOCASE,
    revision TEXT NOT NULL
  )`;
});
