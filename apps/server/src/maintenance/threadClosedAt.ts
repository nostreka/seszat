import type * as SqlClient from "effect/sql/SqlClient";

/**
 * The closed threads whose files nobody needs, with the settlement that said so: those settled with
 * `discardFiles`, and their subagents. Any change or turn since then, a waiting settle script, or a
 * person's own message to the subagent leaves a thread out.
 */
export const threadsDiscardingFiles = (sql: SqlClient.SqlClient) => {
  const unchangedSince = (thread: string, at: string) =>
    sql.literal(`
    ${thread}.updated_at <= ${at}
    AND json_extract(${thread}.payload_json, '$.settledOverride') IS NOT 'active'
    AND NOT EXISTS (SELECT 1 FROM pending_settle_scripts AS script
      WHERE script.thread_id = ${thread}.thread_id)
    AND NOT EXISTS (SELECT 1 FROM orchestration_v2_projection_runs AS run
      WHERE run.thread_id = ${thread}.thread_id AND run.requested_at > ${at})`);
  // From the settled threads down: walking up from every thread takes far longer.
  return sql<{ readonly thread_id: string; readonly settled_at: string }>`
    WITH RECURSIVE discarding(thread_id, settled_at) AS (
      SELECT thread.thread_id, json_extract(thread.payload_json, '$.settledAt')
      FROM orchestration_v2_projection_threads AS thread
      WHERE json_extract(thread.payload_json, '$.discardFilesAt')
          = json_extract(thread.payload_json, '$.settledAt')
        AND ${unchangedSince("thread", "json_extract(thread.payload_json, '$.settledAt')")}
      UNION
      SELECT child.thread_id, discarding.settled_at
      FROM discarding
      JOIN orchestration_v2_projection_threads AS child
        ON json_valid(child.payload_json)
        AND json_extract(child.payload_json, '$.lineage.parentThreadId') = +discarding.thread_id
      WHERE json_extract(child.payload_json, '$.lineage.relationshipToParent') = 'subagent'
        AND ${unchangedSince("child", "discarding.settled_at")}
        AND NOT EXISTS (SELECT 1 FROM orchestration_v2_projection_messages AS message
          WHERE message.thread_id = child.thread_id AND message.role = 'user'
            AND json_extract(message.payload_json, '$.createdBy') = 'user'
            AND json_extract(message.payload_json, '$.scheduledTaskId') IS NULL)
    )
    SELECT thread_id, MAX(settled_at) AS settled_at FROM discarding GROUP BY thread_id
  `;
};

/**
 * When the thread in the outer query's `thread_id` was settled, archived or deleted, or null while
 * it is open. Nobody settles a subagent on its own, so it also closes with the thread it worked for.
 */
export const threadClosedAt = (sql: SqlClient.SqlClient, threadId: string) => {
  const columns = sql.literal(`
    COALESCE(deleted_at, json_extract(payload_json, '$.settledAt'), archived_at),
    CASE WHEN json_extract(payload_json, '$.lineage.relationshipToParent') = 'subagent'
      THEN json_extract(payload_json, '$.lineage.parentThreadId') END`);
  return sql`(
    WITH RECURSIVE line(closed_at, parent_id) AS (
      SELECT ${columns} FROM orchestration_v2_projection_threads WHERE thread_id = ${sql.literal(threadId)}
      UNION
      SELECT ${columns} FROM line JOIN orchestration_v2_projection_threads ON thread_id = line.parent_id
    )
    SELECT MIN(closed_at) FROM line
  )`;
};
