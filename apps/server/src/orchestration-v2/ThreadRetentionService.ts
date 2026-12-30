import { createDeterministicAttachmentId } from "../attachmentStore.ts";
import { sameRecordedDirectoryIdentity } from "../sourceRecording/SourceLocationRegistry.ts";
import {
  canonicalRemovalPath,
  SourceRecordingService,
} from "../sourceRecording/SourceRecordingService.ts";
import { ThreadId } from "@seszat/contracts";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";

import * as HostProcess from "@seszat/shared/HostProcess";
import * as Clock from "effect/Clock";
import { TerminalManager } from "../terminal/Manager.ts";
import * as ProcessRunner from "../processRunner.ts";
import { threadTempKey, threadTempRoot } from "../workspace/threadTempDir.ts";
import * as ThreadTempRetention from "../maintenance/ThreadTempRetention.ts";
import { readHostProcessCwds } from "../maintenance/WorkspaceMaintenanceService.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import { ServerConfig } from "../config.ts";
import { CheckpointServiceV2 } from "./CheckpointService.ts";
import { ProjectionStoreV2 } from "./ProjectionStore.ts";
import { OrchestrationEffectRequestV2 } from "./EffectOutbox.ts";
import { ResourceCleanupService } from "./ResourceCleanupService.ts";
import { ProjectStoreV2 } from "../orchestration-v2/ProjectStore.ts";
import { WorkspaceMaintenanceService } from "../maintenance/WorkspaceMaintenanceService.ts";
import { ProviderHistoryMaintenance } from "../provider/NativeHistory/ProviderHistoryMaintenance.ts";

const RETENTION_INTERVAL = "6 hours";
const PURGE_SOAK_HOURS = 6;
const decodeCleanupRequest = Schema.decodeUnknownEffect(
  Schema.fromJsonString(OrchestrationEffectRequestV2),
);

interface PurgeCandidateRow {
  readonly thread_id: string;
}

export interface ThreadRetentionSummary {
  readonly failedDeletionCount: number;
  readonly purgedThreadCount: number;
}

export class ThreadRetentionError extends Schema.TaggedError<ThreadRetentionError>()(
  "ThreadRetentionError",
  {
    operation: Schema.Literals(["select", "purge"]),
    threadId: Schema.optional(ThreadId),
    cause: Schema.Defect(),
  },
) {
  override get message(): string {
    return this.threadId === undefined
      ? `Thread retention failed during ${this.operation}.`
      : `Thread retention failed during ${this.operation} for ${this.threadId}.`;
  }
}

export class ThreadRetentionService extends Context.Service<
  ThreadRetentionService,
  {
    readonly runOnce: Effect.Effect<ThreadRetentionSummary, ThreadRetentionError>;
    readonly runDaemon: Effect.Effect<void, never>;
  }
>()("@seszat/server/orchestration-v2/ThreadRetentionService") {}

const retainedChildReference = (sql: SqlClient.SqlClient, threadId: ThreadId) => sql`
  EXISTS (
    SELECT 1
    FROM orchestration_v2_projection_threads AS child
    WHERE json_valid(child.payload_json)
      AND json_extract(child.payload_json, '$.lineage.parentThreadId') = ${threadId}
  )
`;

const scheduledThreadReference = (sql: SqlClient.SqlClient, threadId: ThreadId) => sql`
  EXISTS (
    SELECT 1
    FROM scheduled_tasks
    WHERE thread_id = ${threadId}
  )
`;

export const make = Effect.fn("ThreadRetentionService.make")(function* <CleanupError = never>(
  beforePurge: (threadId: ThreadId) => Effect.Effect<void, CleanupError> = () => Effect.void,
  maintenance: Effect.Effect<void> = Effect.void,
) {
  const sql = yield* SqlClient.SqlClient;
  const sources = yield* SourceRecordingService;

  const selectPurgeCandidate = (
    purgeCutoff: string,
    attempted: ReadonlyArray<string>,
  ) => sql<PurgeCandidateRow>`
      SELECT thread.thread_id
      FROM orchestration_v2_projection_threads AS thread
      WHERE thread.deleted_at IS NOT NULL
        AND thread.deleted_at <= ${purgeCutoff}
        AND ${attempted.length === 0 ? sql`1 = 1` : sql`thread.thread_id NOT IN ${sql.in(attempted)}`}
        AND NOT EXISTS (
          SELECT 1
          FROM orchestration_v2_projection_runs AS run
          WHERE run.thread_id = thread.thread_id
            AND run.status IN ('preparing', 'queued', 'starting', 'running', 'waiting')
        )
        AND NOT EXISTS (
          SELECT 1
          FROM orchestration_v2_projection_runtime_requests AS request
          WHERE request.thread_id = thread.thread_id
            AND request.status = 'pending'
        )
        AND NOT EXISTS (
          SELECT 1
          FROM orchestration_v2_effect_outbox AS effect
          WHERE effect.thread_id = thread.thread_id
            AND (
              effect.status IN ('pending', 'running')
              OR (
                effect.status = 'failed'
                AND effect.effect_type = 'provider-session.detach'
              )
            )
        )
        AND NOT EXISTS (
          SELECT 1
          FROM provider_session_runtime AS runtime
          WHERE runtime.thread_id = thread.thread_id
            AND runtime.status IN ('starting', 'running')
        )
        AND NOT EXISTS (
          SELECT 1
          FROM scheduled_tasks AS schedule
          WHERE schedule.thread_id = thread.thread_id
        )
        AND NOT EXISTS (
          SELECT 1
          FROM orchestration_v2_projection_threads AS child
          -- Strip TEXT affinity so SQLite can seek the JSON expression index.
          WHERE json_valid(child.payload_json)
            AND json_extract(child.payload_json, '$.lineage.parentThreadId') = +thread.thread_id
        )
      ORDER BY thread.deleted_at ASC, thread.thread_id ASC
      LIMIT 1
    `;

  const purgeThread = (threadId: ThreadId, purgeCutoff: string) =>
    sql
      .withTransaction(
        Effect.gen(function* () {
          const stillEligible = yield* sql<PurgeCandidateRow>`
            SELECT thread.thread_id
            FROM orchestration_v2_projection_threads AS thread
            WHERE thread.thread_id = ${threadId}
              AND thread.deleted_at IS NOT NULL
              AND thread.deleted_at <= ${purgeCutoff}
              AND NOT EXISTS (
                SELECT 1 FROM orchestration_v2_projection_runs
                WHERE thread_id = ${threadId}
                  AND status IN ('preparing', 'queued', 'starting', 'running', 'waiting')
              )
              AND NOT EXISTS (
                SELECT 1 FROM orchestration_v2_projection_runtime_requests
                WHERE thread_id = ${threadId} AND status = 'pending'
              )
              AND NOT EXISTS (
                SELECT 1 FROM orchestration_v2_effect_outbox
                WHERE thread_id = ${threadId}
                  AND (
                    status IN ('pending', 'running')
                    OR (
                      status = 'failed'
                      AND effect_type IN (
                        'terminal.cleanup', 'provider-session.detach', 'attachment.cleanup'
                      )
                    )
                  )
              )
              AND NOT EXISTS (
                SELECT 1 FROM provider_session_runtime
                WHERE thread_id = ${threadId} AND status IN ('starting', 'running')
              )
              AND NOT ${scheduledThreadReference(sql, threadId)}
              AND NOT ${retainedChildReference(sql, threadId)}
          `;
          if (stillEligible.length === 0) return false;

          const sessionRows = yield* sql<{ readonly provider_session_id: string }>`
            SELECT provider_session_id
            FROM orchestration_v2_projection_provider_session_bindings
            WHERE thread_id = ${threadId}
          `;
          const providerSessionIds = sessionRows.map((row) => row.provider_session_id);

          yield* sql`DELETE FROM external_workspace_owners WHERE thread_id = ${threadId}`;
          yield* sql`DELETE FROM orchestration_v2_effect_outbox WHERE thread_id = ${threadId}`;
          yield* sql`DELETE FROM orchestration_v2_projection_checkpoint_scopes WHERE thread_id = ${threadId}`;
          yield* sql`DELETE FROM orchestration_v2_projection_checkpoints WHERE thread_id = ${threadId}`;
          yield* sql`DELETE FROM orchestration_v2_projection_context_handoffs WHERE thread_id = ${threadId}`;
          yield* sql`
            DELETE FROM orchestration_v2_projection_context_transfers
            WHERE source_thread_id = ${threadId} OR target_thread_id = ${threadId}
          `;
          yield* sql`DELETE FROM orchestration_v2_projection_messages WHERE thread_id = ${threadId}`;
          yield* sql`DELETE FROM orchestration_v2_projection_plans WHERE thread_id = ${threadId}`;
          yield* sql`DELETE FROM orchestration_v2_projection_runtime_requests WHERE thread_id = ${threadId}`;
          yield* sql`DELETE FROM orchestration_v2_projection_provider_turns WHERE thread_id = ${threadId}`;
          yield* sql`DELETE FROM orchestration_v2_projection_provider_threads WHERE thread_id = ${threadId}`;
          yield* sql`
            DELETE FROM orchestration_v2_projection_provider_session_bindings
            WHERE thread_id = ${threadId}
          `;
          if (providerSessionIds.length > 0) {
            yield* sql`
              DELETE FROM orchestration_v2_projection_provider_sessions
              WHERE provider_session_id IN ${sql.in(providerSessionIds)}
                AND NOT EXISTS (
                  SELECT 1
                  FROM orchestration_v2_projection_provider_session_bindings AS binding
                  WHERE binding.provider_session_id = orchestration_v2_projection_provider_sessions.provider_session_id
                )
            `;
          }
          yield* sql`
            DELETE FROM orchestration_v2_projection_provider_sessions
            WHERE thread_id = ${threadId}
              AND NOT EXISTS (
                SELECT 1
                FROM orchestration_v2_projection_provider_session_bindings AS binding
                WHERE binding.provider_session_id = orchestration_v2_projection_provider_sessions.provider_session_id
              )
          `;
          yield* sql`DELETE FROM orchestration_v2_projection_subagents WHERE thread_id = ${threadId}`;
          yield* sql`DELETE FROM orchestration_v2_projection_nodes WHERE thread_id = ${threadId}`;
          yield* sql`DELETE FROM orchestration_v2_projection_run_attempts WHERE thread_id = ${threadId}`;
          yield* sql`DELETE FROM orchestration_v2_projection_runs WHERE thread_id = ${threadId}`;
          yield* sql`DELETE FROM orchestration_v2_projection_turn_items WHERE thread_id = ${threadId}`;
          yield* sql`DELETE FROM orchestration_v2_thread_launch_workflows WHERE thread_id = ${threadId}`;
          yield* sql`DELETE FROM orchestration_v2_turn_item_positions WHERE thread_id = ${threadId}`;
          yield* sql`DELETE FROM provider_session_runtime WHERE thread_id = ${threadId}`;

          yield* sql`
            DELETE FROM orchestration_command_receipts
            WHERE aggregate_kind = 'thread' AND aggregate_id = ${threadId}
          `;
          yield* sql`
            DELETE FROM orchestration_events
            WHERE aggregate_kind = 'thread' AND stream_id = ${threadId}
          `;
          const deleted = yield* sql<{ readonly thread_id: string }>`
            DELETE FROM orchestration_v2_projection_threads
            WHERE thread_id = ${threadId}
            RETURNING thread_id
          `;
          const now = DateTime.formatIso(yield* DateTime.now);
          yield* sql`
            UPDATE orchestration_v2_projection_metadata
            SET
              last_sequence = COALESCE((
                SELECT MAX(sequence)
                FROM orchestration_events
                WHERE application_event_version = 2
                  AND aggregate_kind = 'thread'
              ), 0),
              updated_at = ${now}
            WHERE projection_name = 'thread-projections'
          `;
          return deleted.length === 1;
        }),
      )
      .pipe(
        Effect.mapError(
          (cause) => new ThreadRetentionError({ operation: "purge", threadId, cause }),
        ),
      );

  const releaseSource = (threadId: ThreadId) =>
    sources.releaseThread(threadId).pipe(
      Effect.catch((cause) =>
        Effect.logWarning("Unable to release purged thread source; retaining for retry", {
          threadId,
          cause,
        }),
      ),
    );

  const runOnce = Effect.gen(function* () {
    // A crash after the durable purge or a failed ref cleanup must not orphan
    // source forever. Startup and every retention sweep retry the same release.
    const orphanedSources = yield* sql<{ readonly thread_id: string }>`
        SELECT source.thread_id FROM (
          SELECT thread_id FROM source_baselines
          UNION SELECT thread_id FROM conversation_location_attachments
          UNION SELECT thread_id FROM conversation_context_snapshots
          UNION SELECT thread_id FROM conversation_location_operations
        ) AS source
        WHERE NOT EXISTS (
          SELECT 1 FROM orchestration_v2_projection_threads AS thread
          WHERE thread.thread_id = source.thread_id
        )
      `.pipe(Effect.mapError((cause) => new ThreadRetentionError({ operation: "select", cause })));
    yield* Effect.forEach(orphanedSources, (row) => releaseSource(ThreadId.make(row.thread_id)), {
      discard: true,
    });
    const now = yield* DateTime.now;
    const purgeCutoff = DateTime.formatIso(DateTime.subtract(now, { hours: PURGE_SOAK_HOURS }));
    let failedDeletionCount = 0;
    let purgedThreadCount = 0;
    const attempted: Array<string> = [];
    while (true) {
      const rows = yield* selectPurgeCandidate(purgeCutoff, attempted).pipe(
        Effect.mapError((cause) => new ThreadRetentionError({ operation: "select", cause })),
      );
      const row = rows[0];
      if (row === undefined) break;
      attempted.push(row.thread_id);
      const cleanup = yield* beforePurge(ThreadId.make(row.thread_id)).pipe(Effect.exit);
      if (Exit.isFailure(cleanup)) {
        failedDeletionCount += 1;
        yield* Effect.logWarning("Retaining expired thread until owned data cleanup succeeds", {
          threadId: row.thread_id,
          cause: cleanup.cause,
        });
        continue;
      }
      if (yield* purgeThread(ThreadId.make(row.thread_id), purgeCutoff)) {
        purgedThreadCount += 1;
        yield* releaseSource(ThreadId.make(row.thread_id));
      } else {
        // Eligibility changed between the read and transactional recheck.
        // Leave the new state authoritative and retry on the next sweep.
        break;
      }
      yield* Effect.yieldNow;
    }

    if (purgedThreadCount > 0) {
      yield* Effect.gen(function* () {
        const [mode] = yield* sql<{ readonly auto_vacuum: number }>`PRAGMA auto_vacuum`;
        if (mode?.auto_vacuum === 2) yield* sql`PRAGMA incremental_vacuum(1000)`;
      }).pipe(
        Effect.catch((cause) => Effect.logWarning("Unable to reclaim purged pages", { cause })),
      );
    }

    return {
      failedDeletionCount,
      purgedThreadCount,
    } satisfies ThreadRetentionSummary;
  });

  const runDaemon = runOnce.pipe(
    Effect.tap((summary) =>
      summary.failedDeletionCount === 0 && summary.purgedThreadCount === 0
        ? Effect.void
        : Effect.logInfo("Reconciled expired thread retention", summary),
    ),
    Effect.catch((cause) =>
      Effect.logWarning("Unable to reconcile expired thread retention", { cause }),
    ),
    Effect.andThen(maintenance),
    Effect.repeat(Schedule.spaced(RETENTION_INTERVAL)),
    Effect.asVoid,
  );

  return ThreadRetentionService.of({ runOnce, runDaemon });
});

export const layer = Layer.effect(
  ThreadRetentionService,
  Effect.gen(function* () {
    const checkpoints = yield* CheckpointServiceV2;
    const projections = yield* ProjectionStoreV2;
    const projects = yield* ProjectStoreV2;
    const workspaces = yield* WorkspaceMaintenanceService;
    const history = yield* ProviderHistoryMaintenance;
    const resourceCleanup = yield* ResourceCleanupService;
    const sql = yield* SqlClient.SqlClient;
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const config = yield* ServerConfig;
    const settings = yield* Effect.serviceOption(ServerSettingsService);
    const policy = Option.isSome(settings)
      ? settings.value.getSettings.pipe(Effect.map((value) => value.storageCleanup))
      : Effect.succeed(undefined);
    const terminals = yield* Effect.serviceOption(TerminalManager);
    const platform = yield* HostProcess.Platform;
    const processes = readHostProcessCwds(platform, yield* ProcessRunner.ProcessRunner);
    const temp = yield* ThreadTempRetention.make({
      processes: Option.isSome(terminals)
        ? processes
        : Effect.succeed({ available: false, cwds: [], reason: "Terminal state unavailable" }),
      terminalThreads: Option.isSome(terminals)
        ? terminals.value.listMetadata.pipe(
            Effect.map(
              (sessions) =>
                new Set(
                  sessions
                    .filter((s) => s.status === "running" || s.status === "starting")
                    .map((s) => s.threadId),
                ),
            ),
          )
        : Effect.succeed(new Set<string>()),
    });
    const sweepTemp = (threadId?: string) =>
      Effect.gen(function* () {
        return yield* temp({
          now: yield* Clock.currentTimeMillis,
          retention: (yield* policy)?.managedRetention,
          apply: true,
          ...(threadId && { threadId }),
        });
      });
    const maintenance = Effect.gen(function* () {
      const current = yield* policy.pipe(Effect.option);
      if (Option.isNone(current))
        return yield* Effect.logWarning(
          "Skipping maintenance because retention settings are unavailable",
        );
      const retention = current.value?.managedRetention;
      yield* workspaces
        .run({
          apply: true,
          managedOnly: true,
          budgetGiB: current.value?.managedBudgetGiB,
          ...(retention && { retention }),
        })
        .pipe(
          Effect.tap((report) =>
            report.status === "failed"
              ? Effect.logWarning("Some workspace cleanups failed")
              : Effect.void,
          ),
          Effect.tap((report) =>
            report.warnings.length > 0
              ? Effect.logWarning("Workspace maintenance was incomplete", {
                  warnings: report.warnings,
                })
              : Effect.void,
          ),
          Effect.catch((error) =>
            Effect.logWarning("Workspace maintenance failed", { operation: error.operation }),
          ),
        );
      const result = yield* history.sweepInactive({
        apply: true,
        baseDir: config.baseDir,
        managedOnly: true,
      });
      if (result.failures.length || result.reportErrors.length) {
        yield* Effect.logWarning("Provider history maintenance was incomplete");
      }
    });
    const beforePurge = (threadId: ThreadId) =>
      Effect.gen(function* () {
        const projection = yield* projections.getThreadProjection(threadId);
        const failedCleanup = yield* sql<{
          readonly effect_id: string;
          readonly payload_json: string;
        }>`
            SELECT effect_id, payload_json FROM orchestration_v2_effect_outbox
            WHERE thread_id = ${threadId} AND status = 'failed'
              AND effect_type IN ('attachment.cleanup', 'terminal.cleanup')
          `;
        for (const row of failedCleanup) {
          const request = yield* decodeCleanupRequest(row.payload_json);
          if (request.type === "attachment.cleanup")
            yield* resourceCleanup.cleanupAttachments(request.attachmentIds, request.keep);
          if (request.type === "terminal.cleanup")
            yield* resourceCleanup.cleanupTerminals(threadId);
          yield* sql`
              UPDATE orchestration_v2_effect_outbox
              SET status = 'succeeded', last_error = NULL
              WHERE effect_id = ${row.effect_id} AND status = 'failed'
            `;
        }
        const project =
          projection.thread.projectId === null
            ? Option.none()
            : yield* projects.get(projection.thread.projectId, { includeDeleted: true });
        const worktreePath = projection.thread.worktreePath;
        // Locations are registered under the real path, threads may name a symlinked one.
        const realWorktreePath =
          worktreePath === null
            ? null
            : yield* Effect.tryPromise(() => canonicalRemovalPath(worktreePath)).pipe(
                Effect.orElseSucceed(() => worktreePath),
              );
        // A repository-free thread's prepared worktree names its repository only through
        // its registered source location; an ambiguous or missing match stays unavailable.
        const attachedRepositories =
          Option.isSome(project) || worktreePath === null
            ? []
            : yield* sql<{
                readonly cwd: string;
                readonly repositoryCommonIdentity: string | null;
                readonly worktreeCommonIdentity: string | null;
              }>`
                  SELECT DISTINCT
                    repository.cwd,
                    json_extract(repository.payload_json, '$.gitCommonDirectoryIdentity') AS repositoryCommonIdentity,
                    json_extract(worktree.payload_json, '$.gitCommonDirectoryIdentity') AS worktreeCommonIdentity
                  FROM source_locations AS worktree
                  JOIN source_locations AS repository
                    ON repository.environment_id = worktree.environment_id
                    AND json_extract(repository.payload_json, '$.gitDirectory')
                      = json_extract(worktree.payload_json, '$.gitCommonDirectory')
                    AND json_extract(repository.payload_json, '$.gitCommonDirectory')
                      = json_extract(worktree.payload_json, '$.gitCommonDirectory')
                    AND json_extract(repository.payload_json, '$.gitCommonDirectoryIdentity') IS NOT NULL
                    AND json_extract(worktree.payload_json, '$.gitCommonDirectoryIdentity') IS NOT NULL
                  WHERE worktree.cwd IN (${worktreePath}, ${realWorktreePath})
                    AND json_extract(worktree.payload_json, '$.kind') = 'git-worktree'
                    AND (
                      EXISTS (SELECT 1 FROM conversation_location_attachments AS attachment
                        WHERE attachment.location_id = worktree.location_id
                          AND attachment.thread_id = ${threadId})
                      OR EXISTS (SELECT 1 FROM source_baselines AS baseline
                        WHERE baseline.location_id = worktree.location_id
                          AND baseline.thread_id = ${threadId})
                    )
                `;
        const matchingRepositoryRoots = [
          ...new Set(
            attachedRepositories
              .filter((row) =>
                sameRecordedDirectoryIdentity(
                  platform,
                  row.repositoryCommonIdentity,
                  row.worktreeCommonIdentity,
                ),
              )
              .map((row) => row.cwd),
          ),
        ];
        const repositoryRoot = Option.isSome(project)
          ? project.value.workspaceRoot
          : matchingRepositoryRoots.length === 1
            ? matchingRepositoryRoots[0]!
            : null;
        for (const scope of projection.checkpointScopes) {
          const owned = projection.checkpoints.filter(
            (checkpoint) => checkpoint.scopeId === scope.id,
          );
          if (owned.length === 0) continue;
          let cwd = scope.cwd;
          if (!(yield* fs.exists(cwd))) {
            const relative = worktreePath === null ? null : path.relative(worktreePath, cwd);
            if (
              repositoryRoot === null ||
              relative === null ||
              relative.startsWith("..") ||
              path.isAbsolute(relative)
            ) {
              if (owned.some((checkpoint) => checkpoint.status !== "missing")) {
                return yield* new ThreadRetentionError({
                  operation: "purge",
                  threadId,
                  cause: `Checkpoint workspace is missing: ${scope.cwd}`,
                });
              }
              // A removed folder's refs can survive only in a repository around it.
              do {
                cwd = path.dirname(cwd);
              } while (!(yield* fs.exists(cwd)));
            } else {
              cwd = repositoryRoot;
            }
          }
          yield* checkpoints.deleteStaleRefs({ scope: { ...scope, cwd }, checkpoints: owned });
        }
        if (worktreePath !== null) {
          const shared = yield* sql<{ readonly count: number }>`
              SELECT COUNT(*) AS count FROM orchestration_v2_projection_threads
              WHERE thread_id != ${threadId} AND deleted_at IS NULL
                AND json_extract(payload_json, '$.workspaceRoot') = ${worktreePath}
            `;
          if (shared[0]?.count === 0) {
            if (repositoryRoot === null)
              return yield* new ThreadRetentionError({
                operation: "purge",
                threadId,
                cause: "Workspace repository is unavailable.",
              });
            const cleanup = yield* workspaces.cleanupOwnedWorkspace({
              workspacePath: worktreePath,
              repositoryRoot,
              branch: projection.thread.branch,
              ownerThreadId: threadId,
            });
            if (cleanup.status === "protected" || cleanup.status === "failed") {
              return yield* new ThreadRetentionError({
                operation: "purge",
                threadId,
                cause: cleanup.reason,
              });
            }
          }
        }
        // Keep the ownership row for retries, including a restart during recursive removal.
        if (
          yield* fs.exists(path.join(threadTempRoot(config.baseDir, path), threadTempKey(threadId)))
        ) {
          const outcome = yield* sweepTemp(threadId);
          if (!outcome.removed.includes(threadId)) {
            return yield* new ThreadRetentionError({
              operation: "purge",
              threadId,
              cause: "Temporary files still in use or protected.",
            });
          }
        }
        const key = createDeterministicAttachmentId(threadId, threadId);
        if (key) {
          const directory = path.join(config.stateDir, "attachment-versions");
          yield* fs.remove(path.join(directory, key), { recursive: true, force: true });
          yield* fs.remove(path.join(directory, key + ".json"), { force: true });
          yield* fs.remove(path.join(config.stateDir, "html-versions", key + ".json"), {
            force: true,
          });
        }
        // Native history deletion is irreversible, so it waits for owned checkpoint and workspace cleanup.
        const nativeRows = yield* sql<{
          readonly native_id: string;
          readonly thread_id: string;
          readonly active: number;
        }>`
            SELECT json_extract(provider.payload_json, '$.nativeThreadRef.nativeId') AS native_id,
              provider.thread_id,
              CASE WHEN EXISTS (
                SELECT 1 FROM orchestration_v2_projection_runs AS run
                WHERE run.thread_id = provider.thread_id
                  AND run.status IN ('preparing', 'queued', 'starting', 'running', 'waiting')
              )
                OR COALESCE(json_array_length(provider.payload_json, '$.pendingBackgroundTasks'), 0) > 0
                THEN 1 ELSE 0 END AS active
            FROM orchestration_v2_projection_provider_threads AS provider
            INNER JOIN orchestration_v2_projection_threads AS thread ON thread.thread_id = provider.thread_id
            WHERE json_extract(provider.payload_json, '$.nativeThreadRef.nativeId') IS NOT NULL
          `;
        const native = yield* history.purgeSessions({
          sessions: projection.providerThreads.flatMap((provider) =>
            provider.nativeThreadRef?.nativeId
              ? [
                  {
                    provider: provider.driver,
                    instanceId: provider.providerInstanceId,
                    sessionId: provider.nativeThreadRef.nativeId,
                  },
                ]
              : [],
          ),
          retainedSessions: new Map(
            nativeRows
              .filter((row) => row.thread_id !== threadId)
              .map((row) => [row.native_id, row.thread_id]),
          ),
          activeSessions: new Set(
            nativeRows.filter((row) => row.active === 1).map((row) => row.native_id),
          ),
        });
        if (native.unsupported.length > 0) {
          yield* Effect.logWarning("Native history deletion is unsupported", {
            threadId,
            unsupported: native.unsupported,
          });
        }
      });
    const service = yield* make(beforePurge, maintenance);
    const tempDaemon = sweepTemp().pipe(
      Effect.catch(() => Effect.logWarning("Unable to clean temporary agent files. Will retry.")),
      Effect.repeat(Schedule.spaced("15 minutes")),
      Effect.asVoid,
    );
    return ThreadRetentionService.of({
      ...service,
      runDaemon: Effect.all([service.runDaemon, tempDaemon], {
        concurrency: "unbounded",
        discard: true,
      }),
    });
  }),
).pipe(Layer.provide(ProcessRunner.layer));
