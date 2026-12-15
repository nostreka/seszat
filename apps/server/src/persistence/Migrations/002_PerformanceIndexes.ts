import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`CREATE INDEX source_baselines_location_idx ON source_baselines (location_id, thread_id)`;
  yield* sql`CREATE INDEX source_baselines_thread_run_idx ON source_baselines (thread_id, run_id, location_id)`;
  yield* sql`CREATE INDEX source_locations_cwd_only_idx ON source_locations (cwd)`;
  yield* sql`
    CREATE INDEX conversation_location_attachments_baseline_idx
    ON conversation_location_attachments (json_extract(payload_json, '$.baselineId'))
    WHERE json_extract(payload_json, '$.baselineId') IS NOT NULL
  `;
  yield* sql`
    CREATE INDEX source_recording_events_checkpoint_idx
    ON source_recording_events (location_id, sequence)
    WHERE json_extract(payload_json, '$.payload.type') = 'checkpoint'
  `;
  yield* sql`
    CREATE INDEX orchestration_v2_projection_threads_deleted_idx
    ON orchestration_v2_projection_threads (deleted_at, thread_id) WHERE deleted_at IS NOT NULL
  `;
  yield* sql`
    CREATE INDEX orchestration_v2_projection_threads_parent_thread_idx
    ON orchestration_v2_projection_threads (json_extract(payload_json, '$.lineage.parentThreadId'))
    WHERE json_valid(payload_json) AND json_extract(payload_json, '$.lineage.parentThreadId') IS NOT NULL
  `;
  yield* sql`CREATE INDEX scheduled_tasks_thread_idx ON scheduled_tasks (thread_id)`;
  yield* sql`
    CREATE INDEX model_routing_allocations_open_idx
    ON model_routing_allocations (release_requested, execution_id) WHERE release_requested <> 2
  `;
});
