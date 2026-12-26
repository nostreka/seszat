import type * as SqlClient from "effect/sql/SqlClient";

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
