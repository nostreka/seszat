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
});
