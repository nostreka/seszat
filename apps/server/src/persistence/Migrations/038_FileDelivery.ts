import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

// Only unfinished transcript updates. File bytes and transfer retries belong to the host outbox.
export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`CREATE TABLE file_delivery_items (
    thread_id TEXT NOT NULL,
    item_id TEXT NOT NULL,
    message_id TEXT,
    sequence INTEGER NOT NULL,
    PRIMARY KEY (thread_id, item_id)
  )`;
});
