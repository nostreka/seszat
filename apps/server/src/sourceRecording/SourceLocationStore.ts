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

export interface SourceLocationObservation {
  readonly oid: string;
  readonly at: string;
}

export interface SourceLocationLatestObservations {
  readonly latestHead: SourceLocationObservation | null;
  readonly latestSnapshot: SourceLocationObservation | null;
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
    readonly findByCwd: (
      cwd: string,
    ) => Effect.Effect<ReadonlyArray<StoredSourceLocation>, SourceLocationStoreError>;
    readonly list: () => Effect.Effect<
      ReadonlyArray<StoredSourceLocation>,
      SourceLocationStoreError
    >;
    readonly forThread: (
      threadId: ThreadId,
    ) => Effect.Effect<ReadonlyArray<StoredSourceLocation>, SourceLocationStoreError>;
    readonly getForThread: (
      threadId: ThreadId,
      locationId: LocationId,
    ) => Effect.Effect<StoredSourceLocation | null, SourceLocationStoreError>;
    readonly setHealth: (
      health: Omit<SourceRecordingHealth, "hasCoverageGaps">,
    ) => Effect.Effect<void, SourceLocationStoreError>;
    readonly baseline: (
      id: string,
    ) => Effect.Effect<SourceBaseline | null, SourceLocationStoreError>;
    readonly addBaseline: (
      baseline: SourceBaseline,
    ) => Effect.Effect<void, SourceLocationStoreError>;
    /** Atomically hand a prepared pre-setup baseline from its preparation owner to the created child. */
    readonly claimPreparedBaseline: (input: {
      readonly baselineId: string;
      readonly locationId: LocationId;
      readonly fromThreadId: ThreadId;
      readonly toThreadId: ThreadId;
    }) => Effect.Effect<void, SourceLocationStoreError>;
    /**
     * Re-home persisted legacy `prepared:*` initial baselines (`run_id IS NULL`) whose owner
     * remained on the parent thread before atomic handoff existed. Read-first so clean databases
     * take no write lock.
     */
    readonly reconcilePreparedBaselines: (scope?: {
      readonly threadId?: ThreadId;
      readonly locationId?: LocationId;
    }) => Effect.Effect<number, SourceLocationStoreError>;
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
    readonly canCapture: (
      threadId: ThreadId,
      runId: RunId | null,
      locationId: LocationId,
    ) => Effect.Effect<boolean, SourceLocationStoreError>;
    readonly locationsForRun: (
      threadId: ThreadId,
      runId: RunId | null,
    ) => Effect.Effect<ReadonlyArray<SourceLocation>, SourceLocationStoreError>;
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
    readonly latestObservations: (
      locationId: LocationId,
    ) => Effect.Effect<SourceLocationLatestObservations, SourceLocationStoreError>;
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
    /**
     * Claim an unfinished delegated workspace location for cleanup only if no attachment,
     * other baseline, thread root/worktree, or external owner holds it.
     */
    readonly beginPreparedBaselineRelease: (input: {
      readonly locationId: LocationId;
      readonly baselineId: string | null;
      readonly threadId: ThreadId;
    }) => Effect.Effect<boolean, SourceLocationStoreError>;
    readonly completePreparedBaselineRelease: (input: {
      readonly locationId: LocationId;
      readonly baselineId: string | null;
      readonly threadId: ThreadId;
    }) => Effect.Effect<void, SourceLocationStoreError>;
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

const observedHeadFromEvent = (event: SourceRecordingEvent): string | null => {
  switch (event.payload.type) {
    case "reflog":
      return event.payload.newOid;
    case "checkpoint":
      return event.payload.headCommit;
    case "reference-transaction": {
      if (event.payload.phase !== "committed") return null;
      const head = event.payload.updates.find((update) => update.ref === "HEAD");
      // A symbolic update (ref:<target>) attaches HEAD without naming a commit.
      return head && !/^0+$/.test(head.newOid) && !head.newOid.startsWith("ref:")
        ? head.newOid
        : null;
    }
    default:
      return null;
  }
};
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

    const reconcilePreparedBaselines = (scope?: {
      readonly threadId?: ThreadId;
      readonly locationId?: LocationId;
    }) =>
      Effect.gen(function* () {
        const candidates = sql`
          SELECT
            baseline.baseline_id,
            attachment.thread_id AS to_thread_id
          FROM source_baselines AS baseline
          JOIN source_locations AS location
            ON location.location_id = baseline.location_id
           AND location.release_pending = 0
          JOIN conversation_location_attachments AS attachment
            ON attachment.location_id = baseline.location_id
           AND attachment.attachment_id = 'prepared:' || attachment.thread_id || ':' || attachment.location_id
           AND attachment.thread_id != baseline.thread_id
           AND json_extract(attachment.payload_json, '$.role') = 'working'
           -- Strip TEXT affinity so SQLite can seek the JSON expression index.
           AND json_extract(attachment.payload_json, '$.baselineId') = +baseline.baseline_id
          WHERE baseline.run_id IS NULL
            ${scope?.locationId === undefined ? sql`` : sql`AND baseline.location_id = ${scope.locationId}`}
            ${scope?.threadId === undefined ? sql`` : sql`AND (baseline.thread_id = ${scope.threadId} OR attachment.thread_id = ${scope.threadId})`}
            AND NOT EXISTS (
              SELECT 1 FROM conversation_location_attachments AS other
              WHERE other.attachment_id != attachment.attachment_id
                AND json_extract(other.payload_json, '$.baselineId') = +baseline.baseline_id
            )
            AND (
              EXISTS (
                SELECT 1 FROM orchestration_v2_projection_subagents AS subagent
                WHERE subagent.thread_id = baseline.thread_id
                  AND subagent.child_thread_id = attachment.thread_id
              )
              OR EXISTS (
                SELECT 1 FROM orchestration_v2_projection_threads AS child
                WHERE child.thread_id = attachment.thread_id
                  AND json_extract(child.payload_json, '$.lineage.parentThreadId') = baseline.thread_id
              )
            )
        `;
        // Read-first check so clean databases take no SQLite write lock.
        const pending = yield* sql<{ readonly baseline_id: string }>`
          SELECT baseline_id FROM (${candidates}) LIMIT 1
        `;
        if (pending.length === 0) return 0;
        const updated = yield* sql<{ readonly baseline_id: string }>`
          UPDATE source_baselines
          SET
            thread_id = owner.to_thread_id,
            payload_json = json_set(source_baselines.payload_json, '$.threadId', owner.to_thread_id)
          FROM (${candidates}) AS owner
          WHERE source_baselines.baseline_id = owner.baseline_id
          RETURNING source_baselines.baseline_id
        `;
        return updated.length;
      });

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
      findByCwd: Effect.fn("SourceLocationStore.findByCwd")((cwd) =>
        wrap(
          "findByCwd",
          Effect.gen(function* () {
            const rows = yield* sql<{
              readonly payload_json: string;
              readonly release_pending: number;
              readonly health_json: string;
            }>`
        SELECT payload_json, health_json, release_pending FROM source_locations WHERE cwd = ${cwd} ORDER BY location_id
      `;
            return yield* Effect.forEach(rows, decodeLocation);
          }),
        ),
      ),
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
        SELECT location.payload_json, location.health_json, location.release_pending
        FROM source_locations AS location
        WHERE location.location_id IN (
          SELECT location_id FROM source_baselines WHERE thread_id = ${threadId}
          UNION
          SELECT location_id FROM conversation_location_attachments WHERE thread_id = ${threadId}
        )
        ORDER BY location.location_id
      `;
            return yield* Effect.forEach(rows, decodeLocation);
          }),
        ),
      ),
      getForThread: Effect.fn("SourceLocationStore.getForThread")((threadId, locationId) =>
        wrap(
          "getForThread",
          Effect.gen(function* () {
            const rows = yield* sql<{
              readonly payload_json: string;
              readonly release_pending: number;
              readonly health_json: string;
            }>`
        SELECT location.payload_json, location.health_json, location.release_pending
        FROM source_locations AS location
        WHERE location.location_id = ${locationId}
          AND (
            EXISTS (
              SELECT 1 FROM source_baselines AS baseline
              WHERE baseline.location_id = ${locationId} AND baseline.thread_id = ${threadId}
            )
            OR EXISTS (
              SELECT 1 FROM conversation_location_attachments AS attachment
              WHERE attachment.location_id = ${locationId} AND attachment.thread_id = ${threadId}
            )
          )
        LIMIT 1
      `;
            return rows[0] ? yield* decodeLocation(rows[0]) : null;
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
      claimPreparedBaseline: Effect.fn("SourceLocationStore.claimPreparedBaseline")((input) =>
        wrap(
          "claimPreparedBaseline",
          sql.withTransaction(
            Effect.gen(function* () {
              const available = yield* sql`SELECT 1 FROM source_locations
                WHERE location_id = ${input.locationId} AND release_pending = 0`;
              if (available.length === 0)
                return yield* Effect.fail("Source location is missing or being released");
              const rows = yield* sql<{
                readonly location_id: string;
                readonly thread_id: string;
                readonly run_id: string | null;
                readonly payload_json: string;
              }>`SELECT location_id, thread_id, run_id, payload_json
                FROM source_baselines WHERE baseline_id = ${input.baselineId}`;
              const existing = rows[0];
              if (existing === undefined)
                return yield* Effect.fail("Prepared source baseline is missing");
              if (existing.location_id !== input.locationId)
                return yield* Effect.fail(
                  "Prepared source baseline belongs to a different location",
                );
              if (existing.run_id !== null)
                return yield* Effect.fail("Prepared source baseline belongs to an executed run");
              if (existing.thread_id === input.toThreadId) {
                yield* sql`
                  UPDATE source_baselines
                  SET payload_json = json_set(payload_json, '$.threadId', ${input.toThreadId})
                  WHERE baseline_id = ${input.baselineId}
                    AND json_extract(payload_json, '$.threadId') IS NOT ${input.toThreadId}
                `;
                return;
              }
              if (existing.thread_id !== input.fromThreadId)
                return yield* Effect.fail("Prepared source baseline belongs to a different thread");
              const otherAttachment = yield* sql`
                SELECT 1 FROM conversation_location_attachments
                WHERE json_extract(payload_json, '$.baselineId') = ${input.baselineId}
                  AND thread_id != ${input.toThreadId}
                LIMIT 1
              `;
              if (otherAttachment.length > 0)
                return yield* Effect.fail(
                  "Prepared source baseline is already attached to another thread",
                );
              const updated = yield* sql`
                UPDATE source_baselines
                SET
                  thread_id = ${input.toThreadId},
                  payload_json = json_set(payload_json, '$.threadId', ${input.toThreadId})
                WHERE baseline_id = ${input.baselineId}
                  AND location_id = ${input.locationId}
                  AND run_id IS NULL
                  AND thread_id = ${input.fromThreadId}
                RETURNING baseline_id
              `;
              if (updated.length !== 1)
                return yield* Effect.fail("Prepared source baseline owner changed concurrently");
            }),
          ),
        ),
      ),
      reconcilePreparedBaselines: Effect.fn("SourceLocationStore.reconcilePreparedBaselines")(
        (scope) => wrap("reconcilePreparedBaselines", reconcilePreparedBaselines(scope)),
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
      canCapture: Effect.fn("SourceLocationStore.canCapture")((threadId, runId, locationId) =>
        wrap(
          "canCapture",
          sql`
          SELECT 1 FROM source_locations AS location
          JOIN source_baselines AS baseline ON baseline.location_id = location.location_id
          WHERE location.location_id = ${locationId} AND location.release_pending = 0
            AND json_extract(location.health_json, '$.state') != 'read-only'
            AND baseline.thread_id = ${threadId} AND baseline.run_id IS ${runId} LIMIT 1
        `.pipe(Effect.map((rows) => rows.length !== 0)),
        ),
      ),
      locationsForRun: Effect.fn("SourceLocationStore.locationsForRun")((threadId, runId) =>
        wrap(
          "locationsForRun",
          Effect.gen(function* () {
            const rows = yield* sql<{ readonly payload_json: string }>`
              SELECT payload_json FROM source_locations WHERE location_id IN (
                SELECT location_id FROM source_baselines WHERE thread_id = ${threadId} AND run_id IS ${runId}
              )
            `;
            return yield* Effect.forEach(rows, (row) => decodeLocationJson(row.payload_json));
          }),
        ),
      ),
      append: Effect.fn("SourceLocationStore.append")((events) =>
        events.length === 0
          ? Effect.void
          : wrap(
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
      latestObservations: Effect.fn("SourceLocationStore.latestObservations")((id) =>
        wrap(
          "latestObservations",
          Effect.gen(function* () {
            const pageSize = 100;
            let latestHead: SourceLocationObservation | null = null;
            let latestSnapshot: SourceLocationObservation | null = null;
            let beforeSequence: number | null = null;
            for (;;) {
              const rows: ReadonlyArray<{
                readonly sequence: number;
                readonly payload_json: string;
              }> =
                beforeSequence === null
                  ? yield* sql<{ readonly sequence: number; readonly payload_json: string }>`
                      SELECT sequence, payload_json FROM source_recording_events
                      WHERE location_id = ${id}
                      ORDER BY sequence DESC LIMIT ${pageSize}
                    `
                  : yield* sql<{ readonly sequence: number; readonly payload_json: string }>`
                      SELECT sequence, payload_json FROM source_recording_events
                      WHERE location_id = ${id} AND sequence < ${beforeSequence}
                      ORDER BY sequence DESC LIMIT ${pageSize}
                    `;
              for (const row of rows) {
                const event = yield* decodeEventJson(row.payload_json);
                if (latestHead === null) {
                  const head = observedHeadFromEvent(event);
                  if (head !== null) latestHead = { oid: head, at: event.observedAt };
                }
                if (
                  latestSnapshot === null &&
                  event.payload.type === "checkpoint" &&
                  event.payload.error === null &&
                  event.payload.snapshotCommit !== null
                ) {
                  latestSnapshot = { oid: event.payload.snapshotCommit, at: event.observedAt };
                }
                if (latestHead !== null && latestSnapshot !== null) {
                  return { latestHead, latestSnapshot };
                }
              }
              if (rows.length < pageSize) break;
              const oldestInPage = rows.at(-1)!.sequence;
              // If only the latest successful checkpoint is still missing after the recent tail,
              // let SQLite locate it directly in descending sequence order instead of decoding
              // every intervening ref update in JS.
              if (latestHead !== null && latestSnapshot === null) {
                const checkpointRows = yield* sql<{ readonly payload_json: string }>`
                  SELECT payload_json FROM source_recording_events
                  WHERE location_id = ${id}
                    AND sequence < ${oldestInPage}
                    AND json_extract(payload_json, '$.payload.type') = 'checkpoint'
                    AND json_extract(payload_json, '$.payload.error') IS NULL
                    AND json_extract(payload_json, '$.payload.snapshotCommit') IS NOT NULL
                  ORDER BY sequence DESC LIMIT 1
                `;
                if (checkpointRows[0]) {
                  const event = yield* decodeEventJson(checkpointRows[0].payload_json);
                  if (
                    event.payload.type === "checkpoint" &&
                    event.payload.error === null &&
                    event.payload.snapshotCommit !== null
                  ) {
                    latestSnapshot = { oid: event.payload.snapshotCommit, at: event.observedAt };
                  }
                }
                break;
              }
              beforeSequence = oldestInPage;
            }
            return { latestHead, latestSnapshot };
          }),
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
            yield* reconcilePreparedBaselines({ threadId });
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
          sql.withTransaction(
            Effect.gen(function* () {
              yield* reconcilePreparedBaselines({ locationId: id });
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
      ),
      beginPreparedBaselineRelease: Effect.fn("SourceLocationStore.beginPreparedBaselineRelease")(
        (input) =>
          wrap(
            "beginPreparedBaselineRelease",
            sql.withTransaction(
              Effect.gen(function* () {
                const existing = yield* sql<{ readonly cwd: string }>`
                  SELECT cwd FROM source_locations WHERE location_id = ${input.locationId}
                `;
                const row = existing[0];
                if (row === undefined) return false;
                const rows = yield* sql`
                  UPDATE source_locations
                  SET release_pending = 1
                  WHERE location_id = ${input.locationId}
                    AND NOT EXISTS (
                      SELECT 1 FROM conversation_location_attachments
                      WHERE location_id = ${input.locationId}
                    )
                    AND NOT EXISTS (
                      SELECT 1 FROM source_baselines
                      WHERE location_id = ${input.locationId}
                        AND NOT (
                          ${input.baselineId === null ? sql`0 = 1` : sql`baseline_id = ${input.baselineId}`}
                          AND thread_id = ${input.threadId}
                          AND run_id IS NULL
                        )
                    )
                    AND NOT EXISTS (
                      SELECT 1 FROM orchestration_v2_projection_threads
                      WHERE json_extract(payload_json, '$.workspaceRoot') = ${row.cwd}
                         OR json_extract(payload_json, '$.worktreePath') = ${row.cwd}
                    )
                    AND NOT EXISTS (
                      SELECT 1 FROM external_workspace_owners
                      WHERE workspace_path = ${row.cwd}
                    )
                  RETURNING location_id
                `;
                return rows.length === 1;
              }),
            ),
          ),
      ),
      completePreparedBaselineRelease: Effect.fn(
        "SourceLocationStore.completePreparedBaselineRelease",
      )((input) =>
        wrap(
          "completePreparedBaselineRelease",
          sql.withTransaction(
            Effect.gen(function* () {
              const claimed = yield* sql`
                SELECT 1 FROM source_locations
                WHERE location_id = ${input.locationId} AND release_pending = 1
                  AND NOT EXISTS (
                    SELECT 1 FROM conversation_location_attachments
                    WHERE location_id = ${input.locationId}
                  )
                  AND NOT EXISTS (
                    SELECT 1 FROM source_baselines
                    WHERE location_id = ${input.locationId}
                      AND NOT (
                        ${input.baselineId === null ? sql`0 = 1` : sql`baseline_id = ${input.baselineId}`}
                        AND thread_id = ${input.threadId}
                        AND run_id IS NULL
                      )
                  )
              `;
              if (claimed.length === 0)
                return yield* Effect.fail("Prepared location release lost its claim");
              if (input.baselineId !== null) {
                yield* sql`
                  DELETE FROM source_baselines
                  WHERE baseline_id = ${input.baselineId}
                    AND location_id = ${input.locationId}
                    AND thread_id = ${input.threadId}
                    AND run_id IS NULL
                `;
              }
              yield* sql`DELETE FROM source_recording_events WHERE location_id = ${input.locationId}`;
              yield* sql`DELETE FROM source_reflog_cursors WHERE location_id = ${input.locationId}`;
              yield* sql`DELETE FROM source_locations WHERE location_id = ${input.locationId} AND release_pending = 1`;
            }),
          ),
        ),
      ),
      forgetThread: Effect.fn("SourceLocationStore.forgetThread")((threadId, locations) =>
        wrap(
          "forgetThread",
          sql.withTransaction(
            Effect.gen(function* () {
              yield* reconcilePreparedBaselines({ threadId });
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
