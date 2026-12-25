import {
  ConversationContextSnapshot,
  ConversationLocationAttachment,
  ConversationLocationChangeInput,
  ConversationLocationOperation,
  type CommandId,
  type LocationId,
  type ConversationLocationsResult,
  SourceLocation,
  RepositoryIdentity,
  type RunId,
  type ThreadId,
} from "@seszat/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as PubSub from "effect/PubSub";
import * as Stream from "effect/Stream";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";

export class ConversationLocationStoreError extends Schema.TaggedError<ConversationLocationStoreError>()(
  "ConversationLocationStoreError",
  { operation: Schema.String, cause: Schema.Defect() },
) {}

type Snapshot = ConversationContextSnapshot;
type Attachment = ConversationLocationAttachment;
type Operation = ConversationLocationOperation;
type Stored<A> = Effect.Effect<A, ConversationLocationStoreError>;
type RunBinding = { readonly threadId: ThreadId; readonly runId: RunId; readonly revision: number };
type Publication = {
  readonly operation?: Operation;
  readonly attachments: ReadonlyArray<Attachment>;
  readonly snapshot: Snapshot;
};

export class ConversationLocationStore extends Context.Service<
  ConversationLocationStore,
  {
    readonly changes: (threadId: ThreadId) => Stream.Stream<void>;
    readonly notify: (threadId: ThreadId) => Effect.Effect<void>;
    readonly list: (
      threadId: ThreadId,
      includeDetached?: boolean,
    ) => Stored<ConversationLocationsResult["attachments"]>;
    readonly attachedCwd: (threadId: ThreadId, locationId: LocationId) => Stored<string | null>;
    readonly latestRevision: (threadId: ThreadId) => Stored<number | null>;
    readonly current: (threadId: ThreadId) => Stored<Snapshot | null>;
    readonly snapshot: (threadId: ThreadId, revision: number) => Stored<Snapshot | null>;
    readonly attachments: (
      threadId: ThreadId,
      includeDetached?: boolean,
    ) => Stored<ReadonlyArray<Attachment>>;
    readonly roots: (
      threadId: ThreadId,
    ) => Stored<ReadonlyArray<{ readonly cwd: string; readonly role: Attachment["role"] }>>;
    readonly operation: (commandId: CommandId) => Stored<Operation | null>;
    readonly operations: (threadId: ThreadId) => Stored<ReadonlyArray<Operation>>;
    /**
     * Every continuation a location change queued and the run it continues, over the thread's
     * whole history.
     */
    readonly continuations: (
      threadId: ThreadId,
    ) => Stored<ReadonlyArray<{ readonly sourceRunId: RunId; readonly continuationRunId: RunId }>>;
    readonly createOperation: (operation: Operation) => Stored<boolean>;
    readonly updateOperation: (operation: Operation) => Stored<void>;
    /** Record the legacy binding without publishing a new instruction context. */
    readonly preserveExistingBinding: (attachment: Attachment) => Stored<void>;
    readonly publish: (input: Publication) => Stored<void>;
    readonly bindRun: (input: RunBinding) => Stored<void>;
    /**
     * The newest revision bound to the run, whether or not its agent has received it. Only a
     * turn start or resume reads this, because it is about to deliver that revision.
     */
    readonly forRun: (threadId: ThreadId, runId: RunId) => Stored<Snapshot | null>;
    /**
     * The revision the run's agent was actually given: the newest one delivered (by `at`, in
     * epoch milliseconds, when given), otherwise the context the run started under. A change
     * published during the run stays out until it is delivered.
     */
    readonly deliveredForRun: (
      threadId: ThreadId,
      runId: RunId,
      at?: number,
    ) => Stored<Snapshot | null>;
    readonly markApplied: (input: RunBinding & { readonly appliedAt: string }) => Stored<void>;
    /**
     * Bind a revision to the run and record its delivery in one write, for a reply that hands
     * the context to the run's agent mid-turn. Call it outside a transaction: it notifies.
     */
    readonly deliver: (input: RunBinding & { readonly appliedAt: string }) => Stored<void>;
    readonly appliedRevision: (threadId: ThreadId) => Stored<number | null>;
    readonly removeThread: (threadId: ThreadId) => Stored<void>;
  }
>()("@seszat/server/conversationLocations/ConversationLocationStore") {}

const SnapshotJson = Schema.fromJsonString(ConversationContextSnapshot);
const AttachmentJson = Schema.fromJsonString(ConversationLocationAttachment);
const OperationJson = Schema.fromJsonString(ConversationLocationOperation);
const RequestJson = Schema.fromJsonString(ConversationLocationChangeInput);
// Keep the original publication receipt so a retry after later changes is a no-op.
const PublicationJson = Schema.fromJsonString(
  Schema.Struct({
    operation: Schema.optional(ConversationLocationOperation),
    attachments: Schema.Array(ConversationLocationAttachment),
  }),
);
const encodeSnapshot = Schema.encodeEffect(SnapshotJson);
const decodeSnapshot = Schema.decodeEffect(SnapshotJson);
const encodeAttachment = Schema.encodeEffect(AttachmentJson);
const decodeSource = Schema.decodeEffect(Schema.fromJsonString(SourceLocation));
const decodeRepository = Schema.decodeEffect(Schema.fromJsonString(RepositoryIdentity));
const decodeAttachment = Schema.decodeEffect(AttachmentJson);
const encodeOperation = Schema.encodeEffect(OperationJson);
const decodeOperation = Schema.decodeEffect(OperationJson);
const encodeRequest = Schema.encodeEffect(RequestJson);
const encodePublication = Schema.encodeEffect(PublicationJson);
type JsonRow = { readonly payload_json: string };

/** Called inside the source-forget transaction, after physical ref cleanup succeeds. */
export const removeConversationLocationRows = Effect.fn("ConversationLocationStore.removeRows")(
  function* (sql: SqlClient.SqlClient, threadId: ThreadId) {
    yield* sql`DELETE FROM conversation_context_runs WHERE thread_id = ${threadId}`;
    yield* sql`DELETE FROM conversation_context_snapshots WHERE thread_id = ${threadId}`;
    yield* sql`DELETE FROM conversation_location_attachments WHERE thread_id = ${threadId}`;
    yield* sql`DELETE FROM conversation_location_operations WHERE thread_id = ${threadId}`;
  },
);

export const layer = Layer.effect(
  ConversationLocationStore,
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const wrap = <A, E>(operation: string, effect: Effect.Effect<A, E>) =>
      effect.pipe(
        Effect.mapError((cause) => new ConversationLocationStoreError({ operation, cause })),
      );
    const conflict = (message: string) => Effect.fail(message);

    const operation = Effect.fn("ConversationLocationStore.operation")(function* (
      commandId: CommandId,
    ) {
      const rows =
        yield* sql<JsonRow>`SELECT payload_json FROM conversation_location_operations WHERE command_id = ${commandId}`;
      return rows[0] ? yield* decodeOperation(rows[0].payload_json) : null;
    });
    const snapshot = Effect.fn("ConversationLocationStore.snapshot")(function* (
      threadId: ThreadId,
      revision: number,
    ) {
      const rows = yield* sql<JsonRow>`SELECT payload_json FROM conversation_context_snapshots
        WHERE thread_id = ${threadId} AND revision = ${revision}`;
      return rows[0] ? yield* decodeSnapshot(rows[0].payload_json) : null;
    });
    const updateOperation = Effect.fn("ConversationLocationStore.updateOperation")(function* (
      value: Operation,
    ) {
      const request = yield* encodeRequest(value);
      const payload = yield* encodeOperation(value);
      // Admission time changes on retry; command ID and request JSON remain the identity.
      const rows = yield* sql`UPDATE conversation_location_operations
        SET requested_at = ${value.requestedAt}, status = ${value.status}, payload_json = ${payload}
        WHERE command_id = ${value.commandId} AND request_json = ${request}
        RETURNING command_id`;
      if (rows.length !== 1)
        return yield* conflict("Operation missing or request identity changed");
    });

    const writeAttachment = Effect.fn("ConversationLocationStore.writeAttachment")(function* (
      attachment: Attachment,
    ) {
      const encoded = yield* encodeAttachment(attachment);
      const rows = yield* sql<JsonRow>`SELECT payload_json FROM conversation_location_attachments
          WHERE attachment_id = ${attachment.id}`;
      if (rows[0]) {
        const prior = yield* decodeAttachment(rows[0].payload_json);
        if (
          prior.threadId !== attachment.threadId ||
          prior.locationId !== attachment.locationId ||
          prior.attachedAt !== attachment.attachedAt ||
          prior.role !== attachment.role ||
          prior.projectId !== attachment.projectId ||
          prior.baselineId !== attachment.baselineId ||
          prior.worktreePath !== attachment.worktreePath ||
          (prior.detachedAt !== null && prior.detachedAt !== attachment.detachedAt)
        ) {
          return yield* conflict("Attachment identity or completed detachment cannot be changed");
        }
      } else {
        const available = yield* sql`SELECT 1 FROM source_locations
          WHERE location_id = ${attachment.locationId} AND release_pending = 0`;
        if (available.length === 0)
          return yield* conflict("Source location is missing or being released");
      }
      yield* sql`INSERT INTO conversation_location_attachments
        (attachment_id, thread_id, location_id, detached_at, payload_json)
        VALUES (${attachment.id}, ${attachment.threadId}, ${attachment.locationId}, ${attachment.detachedAt}, ${encoded})
        ON CONFLICT (attachment_id) DO UPDATE SET detached_at = excluded.detached_at, payload_json = excluded.payload_json`;
    });

    const changes = yield* PubSub.unbounded<ThreadId>();
    const notify = (threadId: ThreadId) => PubSub.publish(changes, threadId).pipe(Effect.asVoid);
    return ConversationLocationStore.of({
      notify,
      changes: (threadId) =>
        Stream.unwrap(
          Effect.gen(function* () {
            // Register before the initial refresh so a concurrent commit cannot be lost.
            const subscription = yield* PubSub.subscribe(changes);
            return Stream.make(undefined).pipe(
              Stream.concat(
                Stream.fromSubscription(subscription).pipe(
                  Stream.filter((id) => id === threadId),
                  Stream.map(() => undefined),
                ),
              ),
            );
          }),
        ),
      latestRevision: (threadId) =>
        wrap(
          "latestRevision",
          sql<{ revision: number | null }>`
          SELECT MAX(revision) AS revision FROM conversation_context_snapshots
          WHERE thread_id = ${threadId}`.pipe(Effect.map((rows) => rows[0]?.revision ?? null)),
        ),
      attachedCwd: (threadId, locationId) =>
        wrap(
          "attachedCwd",
          sql<{ cwd: string }>`
          SELECT s.cwd FROM conversation_location_attachments a
          JOIN source_locations s ON s.location_id = a.location_id
          WHERE a.thread_id = ${threadId} AND a.location_id = ${locationId}
            AND a.detached_at IS NULL AND s.release_pending = 0 LIMIT 1
        `.pipe(Effect.map((rows) => rows[0]?.cwd ?? null)),
        ),
      list: (threadId, includeDetached = false) =>
        wrap(
          "list",
          Effect.gen(function* () {
            // The last observation in this conversation is a hint. Live branches use VCS status.
            const rows = yield* sql<{
              attachment: string;
              source: string | null;
              repository: string | null;
              branch: string | null;
            }>`
            SELECT a.payload_json AS attachment, s.payload_json AS source,
              json_extract(b.payload_json, '$.repository') AS repository,
              json_extract(b.payload_json, '$.branch') AS branch
            FROM conversation_location_attachments a
            LEFT JOIN source_locations s ON s.location_id = a.location_id
            LEFT JOIN source_baselines b ON b.rowid = (
              SELECT rowid FROM source_baselines
              WHERE thread_id = a.thread_id AND location_id = a.location_id
              ORDER BY rowid DESC LIMIT 1
            )
            WHERE a.thread_id = ${threadId}
              AND (${includeDetached ? 1 : 0} = 1 OR a.detached_at IS NULL)
            ORDER BY a.rowid`;
            return yield* Effect.forEach(rows, (row) =>
              Effect.gen(function* () {
                const attachment = yield* decodeAttachment(row.attachment);
                if (row.source === null)
                  return yield* conflict(
                    `Recorded location '${attachment.locationId}' is missing.`,
                  );
                return {
                  attachment,
                  location: yield* decodeSource(row.source),
                  repository:
                    row.repository === null
                      ? (attachment.referenceRepository ?? null)
                      : yield* decodeRepository(row.repository),
                  branch: row.branch,
                };
              }),
            );
          }),
        ),
      current: Effect.fn("ConversationLocationStore.current")((threadId) =>
        wrap(
          "current",
          Effect.gen(function* () {
            const rows = yield* sql<JsonRow>`SELECT payload_json FROM conversation_context_snapshots
          WHERE thread_id = ${threadId} ORDER BY revision DESC LIMIT 1`;
            return rows[0] ? yield* decodeSnapshot(rows[0].payload_json) : null;
          }),
        ),
      ),
      snapshot: Effect.fn("ConversationLocationStore.snapshot")((threadId, revision) =>
        wrap("snapshot", snapshot(threadId, revision)),
      ),
      attachments: Effect.fn("ConversationLocationStore.attachments")(
        (threadId, includeDetached = false) =>
          wrap(
            "attachments",
            Effect.gen(function* () {
              const rows =
                yield* sql<JsonRow>`SELECT payload_json FROM conversation_location_attachments
          WHERE thread_id = ${threadId} AND (${includeDetached ? 1 : 0} = 1 OR detached_at IS NULL)
          ORDER BY rowid`;
              return yield* Effect.forEach(rows, (row) => decodeAttachment(row.payload_json));
            }),
          ),
      ),
      roots: Effect.fn("ConversationLocationStore.roots")((threadId) =>
        wrap(
          "roots",
          sql<{ readonly cwd: string; readonly role: Attachment["role"] }>`
            SELECT source.cwd, json_extract(attachment.payload_json, '$.role') AS role
            FROM conversation_location_attachments AS attachment
            JOIN source_locations AS source ON source.location_id = attachment.location_id
            WHERE attachment.thread_id = ${threadId}
              AND attachment.detached_at IS NULL AND source.release_pending = 0
          `,
        ),
      ),
      operation: Effect.fn("ConversationLocationStore.operation")((commandId) =>
        wrap("operation", operation(commandId)),
      ),
      operations: Effect.fn("ConversationLocationStore.operations")((threadId) =>
        wrap(
          "operations",
          Effect.gen(function* () {
            // A failure after publication blocks file restore until retried, so it never ages out.
            const rows =
              yield* sql<JsonRow>`SELECT payload_json FROM conversation_location_operations
          WHERE thread_id = ${threadId} AND (status NOT IN ('ready', 'failed')
            OR (status = 'failed' AND json_extract(payload_json, '$.revision') IS NOT NULL)
            OR command_id IN (
            SELECT command_id FROM conversation_location_operations WHERE thread_id = ${threadId}
            ORDER BY requested_at DESC, rowid DESC LIMIT 50
          )) ORDER BY requested_at DESC, rowid DESC`;
            return yield* Effect.forEach(rows, (row) => decodeOperation(row.payload_json));
          }),
        ),
      ),
      continuations: Effect.fn("ConversationLocationStore.continuations")((threadId) =>
        wrap(
          "continuations",
          Effect.gen(function* () {
            const rows =
              yield* sql<JsonRow>`SELECT payload_json FROM conversation_location_operations
          WHERE thread_id = ${threadId} AND json_extract(payload_json, '$.continuationRunId') IS NOT NULL
          ORDER BY rowid`;
            const operations = yield* Effect.forEach(rows, (row) =>
              decodeOperation(row.payload_json),
            );
            return operations.flatMap(({ sourceRunId, continuationRunId }) =>
              sourceRunId === null || continuationRunId === null
                ? []
                : [{ sourceRunId, continuationRunId }],
            );
          }),
        ),
      ),
      createOperation: Effect.fn("ConversationLocationStore.createOperation")((value) =>
        wrap(
          "createOperation",
          sql.withTransaction(
            Effect.gen(function* () {
              const payload = yield* encodeOperation(value);
              const request = yield* encodeRequest(value);
              const inserted = yield* sql`INSERT INTO conversation_location_operations
          (command_id, thread_id, requested_at, status, request_json, payload_json)
          VALUES (${value.commandId}, ${value.threadId}, ${value.requestedAt}, ${value.status}, ${request}, ${payload})
          ON CONFLICT (command_id) DO NOTHING RETURNING command_id`;
              if (inserted.length) return true;
              const rows = yield* sql<{ readonly request_json: string }>`SELECT request_json
          FROM conversation_location_operations WHERE command_id = ${value.commandId}`;
              if (rows[0]?.request_json !== request)
                return yield* conflict("Command ID already belongs to a different request");
              return false;
            }),
          ),
        ),
      ),
      updateOperation: Effect.fn("ConversationLocationStore.updateOperation")((value) =>
        wrap("updateOperation", updateOperation(value)),
      ),
      preserveExistingBinding: Effect.fn("ConversationLocationStore.preserveExistingBinding")(
        (attachment) =>
          wrap(
            "preserveExistingBinding",
            sql.withTransaction(
              Effect.gen(function* () {
                const published = yield* sql`SELECT 1 FROM conversation_context_snapshots
                  WHERE thread_id = ${attachment.threadId} LIMIT 1`;
                if (published.length > 0)
                  return yield* conflict("The conversation already has a location context");
                yield* writeAttachment(attachment);
              }),
            ),
          ),
      ),
      publish: Effect.fn("ConversationLocationStore.publish")(
        ({ operation: value, attachments, snapshot: context }) =>
          wrap(
            "publish",
            sql.withTransaction(
              Effect.gen(function* () {
                if (
                  value &&
                  (value.threadId !== context.threadId || value.revision !== context.revision)
                ) {
                  return yield* conflict(
                    "Operation and snapshot must name the same thread and revision",
                  );
                }
                const payload = yield* encodeSnapshot(context);
                const publication = yield* encodePublication({
                  ...(value ? { operation: value } : {}),
                  attachments,
                });
                const existing = yield* sql<JsonRow & { readonly publication_json: string }>`
          SELECT payload_json, publication_json FROM conversation_context_snapshots
          WHERE thread_id = ${context.threadId} AND revision = ${context.revision}`;
                if (existing[0]) {
                  if (
                    existing[0].payload_json === payload &&
                    existing[0].publication_json === publication
                  )
                    return;
                  return yield* conflict("Revision already published with different content");
                }
                const latest = yield* sql<{
                  readonly revision: number | null;
                }>`SELECT MAX(revision) AS revision
          FROM conversation_context_snapshots WHERE thread_id = ${context.threadId}`;
                const previous = latest[0]?.revision ?? null;
                if (previous === null ? context.revision > 1 : context.revision !== previous + 1) {
                  return yield* conflict("Snapshot revision does not follow the current revision");
                }
                if (value) yield* updateOperation(value);
                for (const attachment of attachments) {
                  if (attachment.threadId !== context.threadId)
                    return yield* conflict("Attachment belongs to a different thread");
                  yield* writeAttachment(attachment);
                }
                yield* sql`INSERT INTO conversation_context_snapshots (thread_id, revision, payload_json, publication_json)
          VALUES (${context.threadId}, ${context.revision}, ${payload}, ${publication})`;
              }),
            ),
          ),
      ),
      bindRun: Effect.fn("ConversationLocationStore.bindRun")((binding) =>
        wrap(
          "bindRun",
          sql`INSERT INTO conversation_context_runs (thread_id, run_id, revision)
          VALUES (${binding.threadId}, ${binding.runId}, ${binding.revision})
          ON CONFLICT (thread_id, run_id, revision) DO NOTHING`.pipe(Effect.asVoid),
        ),
      ),
      forRun: Effect.fn("ConversationLocationStore.forRun")((threadId, runId) =>
        wrap(
          "forRun",
          Effect.gen(function* () {
            const rows =
              yield* sql<JsonRow>`SELECT snapshot.payload_json FROM conversation_context_runs AS run
          JOIN conversation_context_snapshots AS snapshot ON snapshot.thread_id = run.thread_id AND snapshot.revision = run.revision
          WHERE run.thread_id = ${threadId} AND run.run_id = ${runId}
          ORDER BY run.revision DESC LIMIT 1`;
            return rows[0] ? yield* decodeSnapshot(rows[0].payload_json) : null;
          }),
        ),
      ),
      deliveredForRun: Effect.fn("ConversationLocationStore.deliveredForRun")(
        (threadId, runId, at) =>
          wrap(
            "deliveredForRun",
            Effect.gen(function* () {
              const bindings = yield* sql<{
                readonly revision: number;
                readonly applied_at: string | null;
              }>`SELECT revision, applied_at FROM conversation_context_runs
          WHERE thread_id = ${threadId} AND run_id = ${runId} ORDER BY revision`;
              const delivered = bindings.findLast(
                (binding) =>
                  binding.applied_at !== null &&
                  (at === undefined || Date.parse(binding.applied_at) <= at),
              );
              if (delivered) return yield* snapshot(threadId, delivered.revision);
              const first = bindings[0];
              if (!first) return null;
              // A run can start with no locations. Its first binding may be a later MCP
              // reply or a selection made by an older panel, never its initial context.
              const rows = yield* sql<JsonRow>`
                SELECT payload_json FROM conversation_context_snapshots
                WHERE thread_id = ${threadId} AND revision = ${first.revision}
                  AND json_extract(publication_json, '$.operation.sourceRunId') IS NOT ${runId}`;
              return rows[0] ? yield* decodeSnapshot(rows[0].payload_json) : null;
            }),
          ),
      ),
      deliver: Effect.fn("ConversationLocationStore.deliver")((binding) =>
        wrap(
          "deliver",
          sql`INSERT INTO conversation_context_runs (thread_id, run_id, revision, applied_at)
          VALUES (${binding.threadId}, ${binding.runId}, ${binding.revision}, ${binding.appliedAt})
          ON CONFLICT (thread_id, run_id, revision)
          DO UPDATE SET applied_at = COALESCE(applied_at, excluded.applied_at)`.pipe(
            // One statement commits on its own, so listeners never see an unwritten delivery.
            Effect.andThen(notify(binding.threadId)),
          ),
        ),
      ),
      markApplied: Effect.fn("ConversationLocationStore.markApplied")((binding) =>
        wrap(
          "markApplied",
          Effect.gen(function* () {
            const rows =
              yield* sql`UPDATE conversation_context_runs SET applied_at = COALESCE(applied_at, ${binding.appliedAt})
          WHERE thread_id = ${binding.threadId} AND run_id = ${binding.runId} AND revision = ${binding.revision}
          RETURNING run_id`;
            if (rows.length !== 1)
              return yield* conflict("Applied context requires an existing matching run binding");
          }).pipe(Effect.tap(() => notify(binding.threadId))),
        ),
      ),
      appliedRevision: Effect.fn("ConversationLocationStore.appliedRevision")((threadId) =>
        wrap(
          "appliedRevision",
          sql<{ readonly revision: number }>`
        SELECT revision FROM conversation_context_runs WHERE thread_id = ${threadId} AND applied_at IS NOT NULL
        ORDER BY applied_at DESC, rowid DESC LIMIT 1`.pipe(
            Effect.map((rows) => rows[0]?.revision ?? null),
          ),
        ),
      ),
      removeThread: Effect.fn("ConversationLocationStore.removeThread")((threadId) =>
        wrap("removeThread", sql.withTransaction(removeConversationLocationRows(sql, threadId))),
      ),
    });
  }),
);
