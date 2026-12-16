import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  // Reusing a configured instance name with a different driver must not transfer its library.
  yield* sql`ALTER TABLE local_guidance RENAME TO codex_guidance`;
  yield* sql`CREATE TABLE local_guidance (
    owner TEXT NOT NULL,
    driver TEXT NOT NULL,
    instance_id TEXT NOT NULL,
    revision TEXT NOT NULL,
    entries_json TEXT NOT NULL,
    PRIMARY KEY (owner, driver, instance_id)
  )`;
  yield* sql`INSERT INTO local_guidance SELECT owner, 'codex', instance_id, revision, entries_json FROM codex_guidance`;
  yield* sql`DROP TABLE codex_guidance`;
  yield* sql`ALTER TABLE codex_guidance_sessions RENAME TO guidance_sessions`;
});
