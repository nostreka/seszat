import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

// The text an application gives an event turn. Only the turn start reads it; deleting the
// thread purges it with the thread's other content.
export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`CREATE TABLE application_event_inputs (
    thread_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    text TEXT NOT NULL,
    PRIMARY KEY (thread_id, message_id)
  )`;
});
