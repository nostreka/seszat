import {
  LocationId,
  SourceBaseline,
  SourceLocation,
  SourceRecordingEvent,
  SourceRecordingHealth,
  type SourceLocationRestoreTarget,
  type ThreadId,
  type RunId,
} from "@seszat/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import { removeConversationLocationRows } from "../conversationLocations/ConversationLocationStore.ts";

export class SourceLocationStoreError extends Schema.TaggedError<SourceLocationStoreError>()(
  "SourceLocationStoreError",
  { operation: Schema.String, cause: Schema.Defect() },
) {}

export interface StoredSourceLocation {
  readonly location: SourceLocation;
  readonly health: SourceRecordingHealth;
  readonly releasePending?: boolean;
}

export interface ReflogCursor {
  readonly lastEntry: string;
  readonly observedLength: number;
}

export class SourceLocationStore extends Context.Service<
  SourceLocationStore,
  {
    readonly register: (
      input: StoredSourceLocation,
    ) => Effect.Effect<void, SourceLocationStoreError>;
    readonly get: (
      id: LocationId,
    ) => Effect.Effect<StoredSourceLocation | null, SourceLocationStoreError>;
    readonly list: () => Effect.Effect<
      ReadonlyArray<StoredSourceLocation>,
      SourceLocationStoreError
    >;
    readonly forThread: (
      threadId: ThreadId,
    ) => Effect.Effect<ReadonlyArray<StoredSourceLocation>, SourceLocationStoreError>;
    readonly setHealth: (
      health: Omit<SourceRecordingHealth, "hasCoverageGaps">,
    ) => Effect.Effect<void, SourceLocationStoreError>;
    readonly baseline: (
      id: string,
    ) => Effect.Effect<SourceBaseline | null, SourceLocationStoreError>;
    readonly addBaseline: (
      baseline: SourceBaseline,
    ) => Effect.Effect<void, SourceLocationStoreError>;
    readonly baselines: (
      threadId: ThreadId,
      locationId: LocationId,
      limit?: number,
    ) => Effect.Effect<ReadonlyArray<SourceBaseline>, SourceLocationStoreError>;
    readonly baselineCount: (
      threadId: ThreadId,
      locationId: LocationId,
    ) => Effect.Effect<number, SourceLocationStoreError>;
    /** The thread's first attachment observation; the origin of its whole-conversation range. */
    readonly oldestBaseline: (
      threadId: ThreadId,
      locationId: LocationId,
    ) => Effect.Effect<SourceBaseline | null, SourceLocationStoreError>;
    readonly forRun: (
      threadId: ThreadId,
      runId: RunId | null,
    ) => Effect.Effect<ReadonlyArray<SourceBaseline>, SourceLocationStoreError>;
    readonly append: (
      events: ReadonlyArray<SourceRecordingEvent>,
    ) => Effect.Effect<void, SourceLocationStoreError>;
    readonly event: (
      id: string,
    ) => Effect.Effect<SourceRecordingEvent | null, SourceLocationStoreError>;
    readonly restoreTargets: (
      threadId: ThreadId,
      locationId: LocationId,
    ) => Effect.Effect<ReadonlyArray<SourceLocationRestoreTarget>, SourceLocationStoreError>;
    readonly latestSequence: (
      locationId: LocationId,
    ) => Effect.Effect<number, SourceLocationStoreError>;
    readonly events: (
      locationId: LocationId,
      afterSequence: number,
      limit: number,
    ) => Effect.Effect<
      {
        readonly events: ReadonlyArray<SourceRecordingEvent>;
        readonly nextSequence: number | null;
      },
      SourceLocationStoreError
    >;
    readonly cursor: (
      locationId: LocationId,
    ) => Effect.Effect<ReflogCursor | null, SourceLocationStoreError>;
    readonly setCursor: (
      locationId: LocationId,
      cursor: ReflogCursor,
    ) => Effect.Effect<void, SourceLocationStoreError>;
    readonly releasableForThread: (
      threadId: ThreadId,
    ) => Effect.Effect<ReadonlyArray<SourceLocation>, SourceLocationStoreError>;
    readonly beginRelease: (
      locationId: LocationId,
      threadId: ThreadId,
    ) => Effect.Effect<void, SourceLocationStoreError>;
    readonly forgetThread: (
      threadId: ThreadId,
      locations: ReadonlyArray<LocationId>,
    ) => Effect.Effect<void, SourceLocationStoreError>;
    readonly remove: (locationId: LocationId) => Effect.Effect<void, SourceLocationStoreError>;
  }
>()("@seszat/server/sourceRecording/SourceLocationStore") {}

const LocationJson = Schema.fromJsonString(SourceLocation);
const HealthJson = Schema.fromJsonString(SourceRecordingHealth);
const BaselineJson = Schema.fromJsonString(SourceBaseline);
const EventJson = Schema.fromJsonString(SourceRecordingEvent);

const decodeLocationJson = Schema.decodeEffect(LocationJson);
const encodeLocationJson = Schema.encodeEffect(LocationJson);
const decodeHealthJson = Schema.decodeEffect(HealthJson);
const encodeHealthJson = Schema.encodeEffect(HealthJson);
const decodeBaselineJson = Schema.decodeEffect(BaselineJson);
const encodeBaselineJson = Schema.encodeEffect(BaselineJson);
const decodeEventJson = Schema.decodeEffect(EventJson);
const encodeEventJson = Schema.encodeEffect(EventJson);
export const layer = Layer.effect(
  SourceLocationStore,
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const wrap = <A, E>(operation: string, effect: Effect.Effect<A, E>) =>
      effect.pipe(Effect.mapError((cause) => new SourceLocationStoreError({ operation, cause })));
    const decodeLocation = (row: {
      readonly payload_json: string;
      readonly release_pending: number;
      readonly health_json: string;
    }) =>
      Effect.all({
        location: decodeLocationJson(row.payload_json),
        health: decodeHealthJson(row.health_json),
        releasePending: Effect.succeed(row.release_pending === 1),
      });

    const get: SourceLocationStore["Service"]["get"] = (id) =>
      wrap(
        "get",
        Effect.gen(function* () {
          const rows = yield* sql<{
            readonly payload_json: string;
            readonly release_pending: number;
            readonly health_json: string;
          }>`
      SELECT payload_json, health_json, release_pending FROM source_locations WHERE location_id = ${id}
    `;
          return rows[0] ? yield* decodeLocation(rows[0]) : null;
        }),
      );

    return SourceLocationStore.of({
      register: Effect.fn("SourceLocationStore.register")(({ location, health }) =>
        wrap(
          "register",
          Effect.gen(function* () {
            const payload = yield* encodeLocationJson(location);
            const status = yield* encodeHealthJson(health);
            yield* sql`
        INSERT INTO source_locations (location_id, environment_id, cwd, payload_json, health_json)
        VALUES (${location.id}, ${location.environmentId}, ${location.cwd}, ${payload}, ${status})
        ON CONFLICT (location_id) DO NOTHING
      `;
          }),
        ),
      ),
      get,
      list: Effect.fn("SourceLocationStore.list")(() =>
        wrap(
          "list",
          Effect.gen(function* () {
            const rows = yield* sql<{
              readonly payload_json: string;
              readonly release_pending: number;
              readonly health_json: string;
            }>`SELECT payload_json, health_json, release_pending FROM source_locations ORDER BY location_id`;
            return yield* Effect.forEach(rows, decodeLocation);
          }),
        ),
      ),
      forThread: Effect.fn("SourceLocationStore.forThread")((threadId) =>
        wrap(
          "forThread",
          Effect.gen(function* () {
            const rows = yield* sql<{
              readonly payload_json: string;
              readonly release_pending: number;
              readonly health_json: string;
            }>`
        SELECT location.payload_json, location.health_json, location.release_pending FROM source_locations AS location
        WHERE EXISTS (SELECT 1 FROM source_baselines AS baseline
          WHERE baseline.location_id = location.location_id AND baseline.thread_id = ${threadId})
          OR EXISTS (SELECT 1 FROM conversation_location_attachments AS attachment
            WHERE attachment.location_id = location.location_id AND attachment.thread_id = ${threadId})
        ORDER BY location.location_id
      `;
            return yield* Effect.forEach(rows, decodeLocation);
          }),
        ),
      ),
      setHealth: Effect.fn("SourceLocationStore.setHealth")((health) =>
        wrap(
          "setHealth",
          Effect.gen(function* () {
            const payload = yield* encodeHealthJson({ ...health, hasCoverageGaps: false });
            yield* sql`UPDATE source_locations SET health_json = json_set(
              ${payload}, '$.hasCoverageGaps', json(CASE WHEN json_extract(health_json, '$.hasCoverageGaps') = 1 THEN 'true' ELSE 'false' END)
            ) WHERE location_id = ${health.locationId}`;
          }),
        ),
      ),
      baseline: Effect.fn("SourceLocationStore.baseline")((id) =>
        wrap(
          "baseline",
          Effect.gen(function* () {
            const rows = yield* sql<{
              readonly payload_json: string;
            }>`SELECT payload_json FROM source_baselines WHERE baseline_id = ${id}`;
            return rows[0] ? yield* decodeBaselineJson(rows[0].payload_json) : null;
          }),
        ),
      ),
      addBaseline: Effect.fn("SourceLocationStore.addBaseline")((baseline) =>
        wrap(
          "addBaseline",
          sql.withTransaction(
            Effect.gen(function* () {
              const available = yield* sql`SELECT 1 FROM source_locations
              WHERE location_id = ${baseline.locationId} AND release_pending = 0`;
              if (available.length === 0)
                return yield* Effect.fail("Source location is missing or being released");
              const payload = yield* encodeBaselineJson(baseline);
              yield* sql`
        INSERT INTO source_baselines (baseline_id, location_id, thread_id, run_id, payload_json)
        VALUES (${baseline.id}, ${baseline.locationId}, ${baseline.threadId}, ${baseline.runId}, ${payload})
        ON CONFLICT (baseline_id) DO NOTHING
      `;
            }),
          ),
        ),
      ),
      baselines: Effect.fn("SourceLocationStore.baselines")((threadId, locationId, limit = 100) =>
        wrap(
          "baselines",
          Effect.gen(function* () {
            const rows = yield* sql<{ readonly payload_json: string }>`
        SELECT payload_json FROM source_baselines WHERE thread_id = ${threadId} AND location_id = ${locationId}
        ORDER BY rowid DESC LIMIT ${Math.max(1, Math.min(100, limit))}
      `;
            return yield* Effect.forEach(rows, (row) => decodeBaselineJson(row.payload_json));
          }),
        ),
      ),
      oldestBaseline: Effect.fn("SourceLocationStore.oldestBaseline")((threadId, locationId) =>
        wrap(
          "oldestBaseline",
          Effect.gen(function* () {
            const rows = yield* sql<{ readonly payload_json: string }>`
        SELECT payload_json FROM source_baselines WHERE thread_id = ${threadId} AND location_id = ${locationId}
        ORDER BY json_extract(payload_json, '$.capturedAt') ASC, rowid ASC LIMIT 1
      `;
            return rows[0] ? yield* decodeBaselineJson(rows[0].payload_json) : null;
          }),
        ),
      ),
      baselineCount: Effect.fn("SourceLocationStore.baselineCount")((threadId, locationId) =>
        wrap(
          "baselineCount",
          sql<{ readonly count: number }>`
        SELECT COUNT(*) AS count FROM source_baselines WHERE thread_id = ${threadId} AND location_id = ${locationId}
      `.pipe(Effect.map((rows) => rows[0]?.count ?? 0)),
        ),
      ),
      forRun: Effect.fn("SourceLocationStore.forRun")((threadId, runId) =>
        wrap(
          "forRun",
          Effect.gen(function* () {
            const rows = yield* sql<{ readonly payload_json: string }>`
          SELECT payload_json FROM source_baselines WHERE thread_id = ${threadId} AND run_id IS ${runId}
        `;
            return yield* Effect.forEach(rows, (row) => decodeBaselineJson(row.payload_json));
          }),
        ),
      ),
      append: Effect.fn("SourceLocationStore.append")((events) =>
        wrap(
          "append",
          sql.withTransaction(
            Effect.forEach(
              events,
              (event) =>
                Effect.gen(function* () {
                  const payload = yield* encodeEventJson(event);
                  yield* sql`
        INSERT INTO source_recording_events (event_id, location_id, payload_json)
        VALUES (${event.id}, ${event.locationId}, ${payload}) ON CONFLICT (event_id) DO NOTHING
      `;
                  if (
                    event.payload.type === "coverage-gap" ||
                    (event.payload.type === "checkpoint" && event.payload.error !== null)
                  ) {
                    yield* sql`UPDATE source_locations SET health_json = json_set(health_json, '$.hasCoverageGaps', json('true'))
                      WHERE location_id = ${event.locationId}`;
                  }
                }),
              { discard: true },
            ),
          ),
        ),
      ),
      event: Effect.fn("SourceLocationStore.event")((id) =>
        wrap(
          "event",
          Effect.gen(function* () {
            const rows = yield* sql<{
              readonly payload_json: string;
            }>`SELECT payload_json FROM source_recording_events WHERE event_id = ${id}`;
            return rows[0] ? yield* decodeEventJson(rows[0].payload_json) : null;
          }),
        ),
      ),
      restoreTargets: Effect.fn("SourceLocationStore.restoreTargets")((threadId, locationId) =>
        wrap(
          "restoreTargets",
          Effect.gen(function* () {
            const baselines = yield* sql<{
              readonly payload_json: string;
            }>`SELECT payload_json FROM source_baselines
          WHERE thread_id = ${threadId} AND location_id = ${locationId}`;
            const targets: Array<SourceLocationRestoreTarget> = [];
            for (const row of baselines) {
              const baseline = yield* decodeBaselineJson(row.payload_json);
              if (baseline.snapshotCommit !== null)
                targets.push({
                  id: `baseline:${baseline.id}`,
                  kind: "baseline",
                  recordedId: baseline.id,
                  snapshotCommit: baseline.snapshotCommit,
                  recordedAt: baseline.capturedAt,
                  runId: baseline.runId,
                });
            }
            const checkpoints = yield* sql<{
              readonly payload_json: string;
            }>`SELECT event.payload_json FROM source_recording_events AS event
          WHERE event.location_id = ${locationId} AND json_extract(event.payload_json, '$.payload.type') = 'checkpoint'
          AND EXISTS (SELECT 1 FROM source_baselines AS baseline WHERE baseline.thread_id = ${threadId}
            AND baseline.location_id = event.location_id AND baseline.run_id = json_extract(event.payload_json, '$.payload.runId'))`;
            for (const row of checkpoints) {
              const event = yield* decodeEventJson(row.payload_json);
              if (
                event.payload.type === "checkpoint" &&
                event.payload.error === null &&
                event.payload.snapshotCommit !== null
              )
                targets.push({
                  id: `checkpoint:${event.id}`,
                  kind: "checkpoint",
                  recordedId: event.id,
                  snapshotCommit: event.payload.snapshotCommit,
                  recordedAt: event.observedAt,
                  runId: event.payload.runId,
                });
            }
            return targets.sort(
              (a, b) => b.recordedAt.localeCompare(a.recordedAt) || a.id.localeCompare(b.id),
            );
          }),
        ),
      ),
      latestSequence: Effect.fn("SourceLocationStore.latestSequence")((id) =>
        wrap(
          "latestSequence",
          sql<{ readonly sequence: number }>`
      SELECT COALESCE(MAX(sequence), 0) AS sequence FROM source_recording_events WHERE location_id = ${id}
    `.pipe(Effect.map((rows) => rows[0]?.sequence ?? 0)),
        ),
      ),
      events: Effect.fn("SourceLocationStore.events")((id, afterSequence, limit) =>
        wrap(
          "events",
          Effect.gen(function* () {
            const pageSize = Math.max(1, Math.min(200, limit));
            const rows = yield* sql<{ readonly sequence: number; readonly payload_json: string }>`
        SELECT sequence, payload_json FROM source_recording_events
        WHERE location_id = ${id} AND sequence > ${afterSequence}
        ORDER BY sequence LIMIT ${pageSize + 1}
      `;
            const page = rows.slice(0, pageSize);
            return {
              events: yield* Effect.forEach(page, (row) => decodeEventJson(row.payload_json)),
              nextSequence: rows.length > pageSize ? (page.at(-1)?.sequence ?? null) : null,
            };
          }),
        ),
      ),
      cursor: Effect.fn("SourceLocationStore.cursor")((id) =>
        wrap(
          "cursor",
          sql<{ readonly last_entry: string; readonly observed_length: number }>`
      SELECT last_entry, observed_length FROM source_reflog_cursors WHERE location_id = ${id}
    `.pipe(
            Effect.map((rows) =>
              rows[0]
                ? { lastEntry: rows[0].last_entry, observedLength: rows[0].observed_length }
                : null,
            ),
          ),
        ),
      ),
      setCursor: Effect.fn("SourceLocationStore.setCursor")((id, cursor) =>
        wrap(
          "setCursor",
          sql`
      INSERT INTO source_reflog_cursors (location_id, last_entry, observed_length)
      VALUES (${id}, ${cursor.lastEntry}, ${cursor.observedLength})
      ON CONFLICT (location_id) DO UPDATE SET last_entry = excluded.last_entry, observed_length = excluded.observed_length
    `.pipe(Effect.asVoid),
        ),
      ),
      releasableForThread: Effect.fn("SourceLocationStore.releasableForThread")((threadId) =>
        wrap(
          "releasableForThread",
          Effect.gen(function* () {
            const candidates = yield* sql<{
              readonly location_id: string;
            }>`SELECT location_id FROM source_baselines WHERE thread_id = ${threadId}
              UNION SELECT location_id FROM conversation_location_attachments WHERE thread_id = ${threadId}`;
            const unused: Array<SourceLocation> = [];
            for (const candidate of candidates) {
              const remaining =
                yield* sql`SELECT 1 FROM source_baselines WHERE location_id = ${candidate.location_id} AND thread_id != ${threadId}
                  UNION ALL SELECT 1 FROM conversation_location_attachments
                  WHERE location_id = ${candidate.location_id} AND thread_id != ${threadId} LIMIT 1`;
              if (remaining.length === 0) {
                const stored = yield* get(LocationId.make(candidate.location_id));
                if (stored) unused.push(stored.location);
              }
            }
            return unused;
          }),
        ),
      ),
      beginRelease: Effect.fn("SourceLocationStore.beginRelease")((id, threadId) =>
        wrap(
          "beginRelease",
          Effect.gen(function* () {
            // Claim against both owner types before touching refs. New owners reject this marker.
            const rows =
              yield* sql`UPDATE source_locations SET release_pending = 1 WHERE location_id = ${id}
              AND NOT EXISTS (SELECT 1 FROM source_baselines WHERE location_id = ${id} AND thread_id != ${threadId})
              AND NOT EXISTS (SELECT 1 FROM conversation_location_attachments WHERE location_id = ${id} AND thread_id != ${threadId})
              RETURNING location_id`;
            if (rows.length !== 1)
              return yield* Effect.fail("Source location acquired another owner before release");
          }),
        ),
      ),
      forgetThread: Effect.fn("SourceLocationStore.forgetThread")((threadId, locations) =>
        wrap(
          "forgetThread",
          sql.withTransaction(
            Effect.gen(function* () {
              // Detached attachments retain ownership until this transaction commits.
              // Keeping them alongside baselines makes failed ref/SQL cleanup retryable.
              yield* removeConversationLocationRows(sql, threadId);
              yield* sql`DELETE FROM source_baselines WHERE thread_id = ${threadId}`;
              for (const id of locations) {
                yield* sql`DELETE FROM source_recording_events WHERE location_id = ${id}`;
                yield* sql`DELETE FROM source_reflog_cursors WHERE location_id = ${id}`;
                yield* sql`DELETE FROM source_locations WHERE location_id = ${id}`;
              }
            }),
          ),
        ),
      ),
      remove: Effect.fn("SourceLocationStore.remove")((id) =>
        wrap(
          "remove",
          sql.withTransaction(
            Effect.gen(function* () {
              yield* sql`DELETE FROM source_recording_events WHERE location_id = ${id}`;
              yield* sql`DELETE FROM source_reflog_cursors WHERE location_id = ${id}`;
              yield* sql`DELETE FROM source_locations WHERE location_id = ${id}`;
            }),
          ),
        ),
      ),
    });
  }),
);
