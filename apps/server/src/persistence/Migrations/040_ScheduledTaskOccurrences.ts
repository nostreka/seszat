import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

// Occurrences that failed, and those whose run can still fail (`failure` is NULL). Separate from
// the task row, which only describes the last run: an earlier run can wait days for a usage limit.
// `occurrence_id` is the run's message id, or `slot:<time>` for one that never started. A failure
// is kept only if `reports` is 1: the task was in the background and still does the same work.
export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`CREATE TABLE scheduled_task_occurrences (
    task_id TEXT NOT NULL REFERENCES scheduled_tasks(task_id) ON DELETE CASCADE,
    occurrence_id TEXT NOT NULL,
    at TEXT NOT NULL,
    thread_id TEXT,
    reports INTEGER NOT NULL,
    failure TEXT,
    PRIMARY KEY (task_id, occurrence_id)
  )`;
  yield* sql`
    INSERT INTO scheduled_task_occurrences (task_id, occurrence_id, at, thread_id, reports)
    SELECT task_id, pending_outcome_message_id, last_run_at, pending_outcome_thread_id, background
    FROM scheduled_tasks
    WHERE task_id IS NOT NULL AND pending_outcome_message_id IS NOT NULL AND last_run_at IS NOT NULL
  `;
});
