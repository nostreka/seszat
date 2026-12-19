import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

// Personal Work assignments and their settlements (see personalWork/http.ts). Databases that an
// earlier private build ran already hold these exact tables, so each statement leaves them as is.
export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`CREATE TABLE IF NOT EXISTS tetra_personal_work (
    assignment_id TEXT PRIMARY KEY, body_json TEXT NOT NULL,
    issue_uid TEXT, created_at TEXT NOT NULL,
    owner_subject TEXT, owner_account TEXT
  )`;
  yield* sql`CREATE INDEX IF NOT EXISTS tetra_personal_work_issue_owner
    ON tetra_personal_work(issue_uid, owner_subject, owner_account)`;
  yield* sql`CREATE TABLE IF NOT EXISTS tetra_personal_work_settlements (
    request_id TEXT PRIMARY KEY, assignment_id TEXT NOT NULL,
    body_json TEXT NOT NULL, expected_revision INTEGER NOT NULL, result_json TEXT
  )`;
});
