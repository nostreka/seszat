import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { sourceRecordingTestLayer } from "../testkit/SourceRecording.ts";
import { assert, it } from "@effect/vitest";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  type CheckpointRef,
  CheckpointScopeId,
  EventId,
  NodeId,
  type OrchestrationV2AppThread,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderThreadId,
  RunId,
  ThreadId,
} from "@seszat/contracts";
import * as HostProcess from "@seszat/shared/HostProcess";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as TestClock from "effect/testing/TestClock";
import * as SqlClient from "effect/sql/SqlClient";

import { layer as commandReceiptStoreLayer } from "./CommandReceiptStore.ts";
import { layer as effectOutboxLayer } from "./EffectOutbox.ts";
import { EventSinkV2, layer as eventSinkLayer } from "./EventSink.ts";
import { layer as eventStoreLayer } from "./EventStore.ts";
import { layer as idAllocatorLayer } from "@seszat/provider-core/server/IdAllocator";
import {
  ProjectionMaintenanceV2,
  layer as projectionMaintenanceLayer,
} from "./ProjectionMaintenance.ts";
import { ProjectionStoreV2, layer as projectionStoreLayer } from "./ProjectionStore.ts";
import {
  make,
  ThreadRetentionError,
  ThreadRetentionService,
  layer as retentionLayer,
} from "./ThreadRetentionService.ts";
import { CheckpointServiceV2, layer as checkpointServiceLayer } from "./CheckpointService.ts";
import * as CheckpointStore from "../checkpointing/CheckpointStore.ts";
import * as ServerConfig from "../config.ts";
import * as VcsDriverRegistry from "../vcs/VcsDriverRegistry.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import { ThreadLifecycleService } from "./ThreadLifecycleService.ts";
import { ResourceCleanupService, ResourceCleanupError } from "./ResourceCleanupService.ts";
import {
  WorkspaceMaintenanceService,
  type WorkspaceCleanupResult,
} from "../maintenance/WorkspaceMaintenanceService.ts";
import { ProviderHistoryMaintenance } from "../provider/NativeHistory/ProviderHistoryMaintenance.ts";
import { ProjectStoreV2 } from "./ProjectStore.ts";
import { WorkspaceFolders } from "../workspace/WorkspaceFolders.ts";

const databaseLayer = SqlitePersistence.layerMemory;
const eventStoreProvided = eventStoreLayer.pipe(Layer.provideMerge(databaseLayer));
const projectionStoreProvided = projectionStoreLayer.pipe(
  Layer.provideMerge(Layer.merge(databaseLayer, NodeCrypto.layer)),
);
const storesProvided = Layer.mergeAll(databaseLayer, eventStoreProvided, projectionStoreProvided);
const eventSinkProvided = eventSinkLayer.pipe(Layer.provide(storesProvided));
const projectionMaintenanceProvided = projectionMaintenanceLayer.pipe(
  Layer.provide(storesProvided),
);
const TestLayer = Layer.mergeAll(
  ServerConfig.layerTest(process.cwd(), { prefix: "seszat-retention-" }).pipe(
    Layer.provide(NodeServices.layer),
  ),
  sourceRecordingTestLayer,
  storesProvided,
  eventSinkProvided,
  effectOutboxLayer.pipe(Layer.provide(databaseLayer)),
  commandReceiptStoreLayer.pipe(Layer.provide(databaseLayer)),
  idAllocatorLayer.pipe(Layer.provide(NodeCrypto.layer)),
  projectionMaintenanceProvided,
).pipe(Layer.provide(NodeCrypto.layer));

const realCheckpointLayer = checkpointServiceLayer.pipe(
  Layer.provide(
    Layer.mock(WorkspaceFolders)({
      forThread: () => Effect.succeed({ folders: [], extraRoots: [] }),
      submodules: () => Effect.succeed([]),
    }),
  ),
  Layer.provideMerge(CheckpointStore.layer),
  Layer.provideMerge(VcsDriverRegistry.layer),
  Layer.provide(VcsProcess.layer),
  Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "t3-retention-checkpoints-" })),
  Layer.provide(idAllocatorLayer),
  Layer.provide(NodeCrypto.layer),
  Layer.provideMerge(NodeServices.layer),
);

const providerInstanceId = ProviderInstanceId.make("codex");
const providerDriver = ProviderDriverKind.make("codex");
const retentionNow = "2026-08-29T12:00:00.000Z";
const completedAt = Option.getOrThrow(DateTime.make("2026-08-20T12:00:00.000Z"));
const emptyNativeOutcome = {
  deleted: [],
  planned: [],
  preserved: [],
  unsupported: [],
  failures: [],
  databasePaths: [],
  reportErrors: [],
};

function makeThread(input: {
  readonly threadId: ThreadId;
  readonly parentThreadId?: ThreadId;
  readonly deleted?: boolean;
}): OrchestrationV2AppThread {
  return {
    createdBy: input.parentThreadId === undefined ? "user" : "agent",
    creationSource: input.parentThreadId === undefined ? "web" : "provider",
    id: input.threadId,
    projectId: ProjectId.make(`project:${input.threadId}`),
    workspaceRoot: null,
    title: `Thread ${input.threadId}`,
    providerInstanceId,
    modelSelection: { instanceId: providerInstanceId, model: "gpt-5.4" },
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    activeProviderThreadId: null,
    lineage: {
      parentThreadId: input.parentThreadId ?? null,
      relationshipToParent: input.parentThreadId === undefined ? null : "subagent",
      rootThreadId: input.parentThreadId ?? input.threadId,
    },
    forkedFrom: null,
    createdAt: completedAt,
    updatedAt: completedAt,
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    lastVisitedAt: null,
    deletedAt: input.deleted === true ? completedAt : null,
  };
}

function createdEvent(thread: OrchestrationV2AppThread, suffix: string) {
  return {
    id: EventId.make(`event:retention:${suffix}:created`),
    type: "thread.created" as const,
    threadId: thread.id,
    providerInstanceId,
    occurredAt: completedAt,
    payload: thread,
  };
}

function completedSubagentEvent(input: {
  readonly parentThreadId: ThreadId;
  readonly childThreadId: ThreadId;
  readonly suffix: string;
}) {
  const nodeId = NodeId.make(`node:retention:${input.suffix}:subagent`);
  return {
    id: EventId.make(`event:retention:${input.suffix}:subagent`),
    type: "subagent.updated" as const,
    threadId: input.parentThreadId,
    nodeId,
    providerInstanceId,
    occurredAt: completedAt,
    payload: {
      id: nodeId,
      threadId: input.parentThreadId,
      runId: null,
      parentNodeId: NodeId.make(`node:retention:${input.suffix}:parent`),
      origin: "app_owned" as const,
      createdBy: "agent" as const,
      driver: providerDriver,
      providerInstanceId,
      providerThreadId: ProviderThreadId.make(`provider-thread:retention:${input.suffix}`),
      childThreadId: input.childThreadId,
      nativeTaskRef: null,
      prompt: "Retained task prompt",
      title: "Retained task title",
      model: "gpt-5.4",
      status: "completed" as const,
      result: "Retained completion summary",
      startedAt: completedAt,
      completedAt,
      updatedAt: completedAt,
    },
  };
}

it.layer(TestLayer)("thread retention", (it) => {
  // Catches: physical retention removes only part of a child ledger, causing
  // startup verification/rebuild to fail or erasing the completion summary kept by the root.
  it.effect("purges a deleted child atomically while retaining its parent summary", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(Date.parse(retentionNow));
      const eventSink = yield* EventSinkV2;
      const maintenance = yield* ProjectionMaintenanceV2;
      const projectionStore = yield* ProjectionStoreV2;
      const sql = yield* SqlClient.SqlClient;
      const parentThreadId = ThreadId.make("thread:retention:purge:parent");
      const childThreadId = ThreadId.make("thread:retention:purge:child");
      const parent = makeThread({ threadId: parentThreadId });
      const child = makeThread({ threadId: childThreadId, parentThreadId });
      const deletedChild = { ...child, deletedAt: completedAt };

      yield* eventSink.write({
        events: [
          createdEvent(parent, "purge-parent"),
          createdEvent(child, "purge-child"),
          completedSubagentEvent({ parentThreadId, childThreadId, suffix: "purge" }),
          {
            id: EventId.make("event:retention:purge-child:deleted"),
            type: "thread.deleted",
            threadId: childThreadId,
            providerInstanceId,
            occurredAt: completedAt,
            payload: deletedChild,
          },
        ],
      });

      const cleanupFailed = yield* Ref.make(true);
      const retention = yield* make(() =>
        Ref.get(cleanupFailed).pipe(
          Effect.flatMap((failed) =>
            failed
              ? Effect.fail(
                  new ThreadRetentionError({
                    operation: "purge",
                    cause: "native cleanup failed",
                  }),
                )
              : Effect.void,
          ),
        ),
      );
      yield* sql`
        INSERT INTO orchestration_v2_effect_outbox (
          effect_id, command_id, thread_id, effect_type, payload_json, status,
          attempt_count, available_at, created_at, updated_at, completed_at, last_error
        ) VALUES (
          'effect:retention:failed-cleanup', 'command:retention:failed-cleanup',
          ${childThreadId}, 'terminal.cleanup', '{"type":"terminal.cleanup"}', 'failed',
          1, ${DateTime.formatIso(completedAt)}, ${DateTime.formatIso(completedAt)},
          ${DateTime.formatIso(completedAt)}, ${DateTime.formatIso(completedAt)}, 'failed cleanup'
        )
      `;
      const blocked = yield* retention.runOnce;
      assert.equal(blocked.purgedThreadCount, 0);

      yield* sql`
        UPDATE orchestration_v2_effect_outbox
        SET status = 'succeeded', last_error = NULL
        WHERE effect_id = 'effect:retention:failed-cleanup'
      `;
      const nativeBlocked = yield* retention.runOnce;
      assert.equal(nativeBlocked.purgedThreadCount, 0);
      assert.equal(nativeBlocked.failedDeletionCount, 1);
      assert.isTrue((yield* maintenance.verify).valid);
      yield* Ref.set(cleanupFailed, false);
      // A single SQLite step reclaims just one page even when incremental_vacuum requests more.
      yield* sql`CREATE TABLE reclaimable (data BLOB)`;
      yield* sql`INSERT INTO reclaimable VALUES (zeroblob(131072))`;
      yield* sql`DROP TABLE reclaimable`;
      const free = sql<{ readonly freelist_count: number }>`PRAGMA freelist_count`;
      assert.isAbove((yield* free)[0]!.freelist_count, 1);
      const result = yield* retention.runOnce;
      assert.equal((yield* free)[0]!.freelist_count, 0);

      assert.equal(result.purgedThreadCount, 1);
      const childRows = yield* sql<{ readonly count: number }>`
        SELECT COUNT(*) AS count
        FROM orchestration_events
        WHERE aggregate_kind = 'thread' AND stream_id = ${childThreadId}
      `;
      assert.equal(childRows[0]?.count, 0);
      assert.isTrue((yield* maintenance.verify).valid);
      const parentProjection = yield* projectionStore.getThreadProjection(parentThreadId);
      assert.equal(parentProjection.subagents[0]?.childThreadId, childThreadId);
      assert.equal(parentProjection.subagents[0]?.result, "Retained completion summary");
    }),
  );

  // Settling a conversation or finishing a delegation must not erase the only searchable history.
  it.effect(
    "keeps settled conversations and their completed children until explicitly deleted",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(Date.parse(retentionNow));
        const sink = yield* EventSinkV2;
        const sql = yield* SqlClient.SqlClient;
        const parentThreadId = ThreadId.make("thread:retention:settled");
        const childThreadId = ThreadId.make("thread:retention:child");
        yield* sink.write({
          events: [
            createdEvent(makeThread({ threadId: parentThreadId }), "settled"),
            createdEvent(makeThread({ threadId: childThreadId, parentThreadId }), "completed"),
            completedSubagentEvent({ parentThreadId, childThreadId, suffix: "completed" }),
          ],
        });
        yield* sql`UPDATE orchestration_v2_projection_threads SET payload_json = json_set(payload_json,
        '$.settledOverride', 'settled', '$.settledByUser', 1, '$.settledAt', ${DateTime.formatIso(completedAt)})
        WHERE thread_id = ${parentThreadId}`;
        const retention = yield* make();
        assert.equal((yield* retention.runOnce).purgedThreadCount, 0);
        const remaining =
          yield* sql`SELECT thread_id FROM orchestration_v2_projection_threads WHERE deleted_at IS NULL AND thread_id IN (${parentThreadId}, ${childThreadId})`;
        assert.equal(remaining.length, 2);
      }),
  );
});

it.effect("retries owned cleanup and leaves a shared workspace for its surviving thread", () =>
  Effect.gen(function* () {
    yield* TestClock.setTime(Date.parse(retentionNow));
    const sink = yield* EventSinkV2;
    const sql = yield* SqlClient.SqlClient;
    const blocked = yield* Ref.make(true);
    const attachmentBlocked = yield* Ref.make(true);
    const cleaned = yield* Ref.make<ReadonlyArray<string>>([]);
    const nativePurges = yield* Ref.make(0);
    const sharedPath = "/expired/shared-workspace";
    const privatePath = "/expired/private-workspace";
    const threads = [
      {
        ...makeThread({ threadId: ThreadId.make("thread:purge-shared") }),
        worktreePath: sharedPath,
        workspaceRoot: sharedPath,
      },
      {
        ...makeThread({ threadId: ThreadId.make("thread:purge-private") }),
        worktreePath: privatePath,
        workspaceRoot: privatePath,
      },
      {
        ...makeThread({ threadId: ThreadId.make("thread:survivor") }),
        worktreePath: null,
        workspaceRoot: sharedPath,
      },
    ];
    for (const thread of threads) {
      yield* sink.write({ events: [createdEvent(thread, thread.id)] });
      if (thread.id !== "thread:survivor") {
        yield* sink.write({
          events: [
            {
              id: EventId.make(`event:delete:${thread.id}`),
              type: "thread.deleted",
              threadId: thread.id,
              providerInstanceId,
              occurredAt: completedAt,
              payload: { ...thread, deletedAt: completedAt },
            },
          ],
        });
      }
    }
    yield* sql`
      INSERT INTO orchestration_v2_effect_outbox (
        effect_id, command_id, thread_id, effect_type, payload_json, status,
        attempt_count, available_at, created_at, updated_at, completed_at, last_error
      ) VALUES (
        'effect:retention:attachment', 'command:retention:attachment', 'thread:purge-private',
        'attachment.cleanup', '{"type":"attachment.cleanup","attachmentIds":["old-file"]}',
        'failed', 1, ${DateTime.formatIso(completedAt)}, ${DateTime.formatIso(completedAt)},
        ${DateTime.formatIso(completedAt)}, ${DateTime.formatIso(completedAt)}, 'permission denied'
      )
    `;
    const runtime = retentionLayer.pipe(
      Layer.provide(sourceRecordingTestLayer),
      Layer.provide(
        Layer.mergeAll(
          Layer.mock(ThreadLifecycleService)({}),
          Layer.mock(CheckpointServiceV2)({}),
          Layer.succeed(ResourceCleanupService, {
            cleanupTerminals: () => Effect.void,
            cleanupPreviews: () => Effect.void,
            cleanupDevices: () => Effect.void,
            cleanupScheduledTasks: () => Effect.void,
            cleanupAttachments: () =>
              Ref.get(attachmentBlocked).pipe(
                Effect.flatMap((stop) =>
                  stop
                    ? Effect.fail(
                        new ResourceCleanupError({
                          operation: "attachment",
                          cause: "permission denied",
                        }),
                      )
                    : Effect.void,
                ),
              ),
          }),
          Layer.mock(ProjectStoreV2)({
            get: (projectId) =>
              Effect.succeedSome({
                projectId,
                title: "Project",
                workspaceRoot: "/canonical/repository",
                defaultModelSelection: null,
                defaultThreadEnvMode: null,
                autoPull: false,
                hasCustomTitle: false,
                pinnedAt: null,
                archivedAt: null,
                faviconPath: null,
                projectIcon: null,
                managedForge: null,
                trackedFolders: [],
                scripts: [],
                createdAt: "2026-08-01T00:00:00Z",
                updatedAt: "2026-08-01T00:00:00Z",
                deletedAt: null,
              }),
          }),
          Layer.mock(ProviderHistoryMaintenance)({
            purgeSessions: () =>
              Ref.update(nativePurges, (count) => count + 1).pipe(Effect.as(emptyNativeOutcome)),
          }),
          Layer.mock(WorkspaceMaintenanceService)({
            cleanupOwnedWorkspace: ({ workspacePath }): Effect.Effect<WorkspaceCleanupResult> =>
              Ref.get(blocked).pipe(
                Effect.flatMap((stop): Effect.Effect<WorkspaceCleanupResult> =>
                  stop
                    ? Effect.succeed({
                        status: "protected" as const,
                        workspacePath,
                        reason: "active process",
                      })
                    : Ref.update(cleaned, (paths) => [...paths, workspacePath]).pipe(
                        Effect.as({ status: "removed" as const, workspacePath, reason: "expired" }),
                      ),
                ),
              ),
          }),
          NodeServices.layer,
        ),
      ),
    );
    yield* Effect.gen(function* () {
      const retention = yield* ThreadRetentionService;
      const first = yield* retention.runOnce;
      assert.equal(first.purgedThreadCount, 1);
      assert.equal(first.failedDeletionCount, 1);
      const remaining = yield* sql<{
        readonly thread_id: string;
      }>`SELECT thread_id FROM orchestration_v2_projection_threads ORDER BY thread_id`;
      assert.deepEqual(
        remaining.map((row) => row.thread_id),
        ["thread:purge-private", "thread:survivor"],
      );
      yield* Ref.set(attachmentBlocked, false);
      assert.equal((yield* retention.runOnce).purgedThreadCount, 0);
      // Catches: native history is deleted irreversibly while a protected workspace retains the thread.
      assert.equal(yield* Ref.get(nativePurges), 1);
      yield* Ref.set(blocked, false);
      assert.equal((yield* retention.runOnce).purgedThreadCount, 1);
      assert.deepEqual(yield* Ref.get(cleaned), [privatePath]);
    }).pipe(Effect.provide(runtime));
  }).pipe(Effect.provide(TestLayer)),
);

// Catches: a deleted child stays retained forever while its live parent attaches the same
// worktree, or a repository-free child's prepared worktree cannot resolve its repository.
it.effect("purges repository-free children of attached and prepared worktrees", () =>
  Effect.gen(function* () {
    yield* TestClock.setTime(Date.parse(retentionNow));
    const sink = yield* EventSinkV2;
    const sql = yield* SqlClient.SqlClient;
    const cleaned = yield* Ref.make<ReadonlyArray<readonly [string, string]>>([]);
    const parentId = ThreadId.make("thread:repository-free-parent");
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const root = yield* fs.realPath(yield* fs.makeTempDirectoryScoped());
    yield* fs.makeDirectory(path.join(root, "disk"));
    yield* fs.symlink(path.join(root, "disk"), path.join(root, "worktrees"));
    const sharedPath = "/worktrees/shared";
    const preparedPath = "/worktrees/prepared";
    // Already gone, and registered under the real path of a symlinked worktrees folder.
    const linkedPath = path.join(root, "worktrees", "linked");
    const parent = {
      ...makeThread({ threadId: parentId }),
      projectId: null,
      workspaceRoot: "/conversations/parent",
    };
    yield* sink.write({ events: [createdEvent(parent, "repository-free-parent")] });
    for (const [name, cwd] of [
      ["shared", sharedPath],
      ["prepared", preparedPath],
      ["linked", linkedPath],
    ] as const) {
      const child = {
        ...makeThread({
          threadId: ThreadId.make(`thread:child-${name}`),
          parentThreadId: parentId,
        }),
        projectId: null,
        workspaceRoot: cwd,
        worktreePath: cwd,
      };
      yield* sink.write({
        events: [
          createdEvent(child, `child-${name}`),
          {
            id: EventId.make(`event:delete:child-${name}`),
            type: "thread.deleted",
            threadId: child.id,
            providerInstanceId,
            occurredAt: completedAt,
            payload: { ...child, deletedAt: completedAt },
          },
        ],
      });
    }
    for (const [id, cwd, kind, gitDirectory] of [
      ["location:repository", "/repository", "forge-mirror", "/repository/.git"],
      ["location:shared", sharedPath, "git-worktree", "/repository/.git/worktrees/shared"],
      ["location:prepared", preparedPath, "git-worktree", "/repository/.git/worktrees/prepared"],
      [
        "location:linked",
        path.join(root, "disk", "linked"),
        "git-worktree",
        "/repository/.git/worktrees/linked",
      ],
    ] as const) {
      const payload = JSON.stringify({
        id,
        environmentId: "environment",
        cwd,
        directoryIdentity: id,
        kind,
        gitDirectory,
        gitCommonDirectory: "/repository/.git",
        gitCommonDirectoryIdentity: "repository-common",
        registeredAt: "2026-08-01T00:00:00.000Z",
      });
      yield* sql`
        INSERT INTO source_locations (location_id, environment_id, cwd, payload_json, health_json)
        VALUES (${id}, 'environment', ${cwd}, ${payload}, '{}')
      `;
    }
    for (const [threadId, locationId] of [
      [parentId, "location:shared"],
      ["thread:child-shared", "location:shared"],
      ["thread:child-prepared", "location:prepared"],
      ["thread:child-linked", "location:linked"],
    ] as const) {
      yield* sql`
        INSERT INTO conversation_location_attachments (attachment_id, thread_id, location_id, payload_json)
        VALUES (${`attachment:${threadId}`}, ${threadId}, ${locationId}, '{"role":"working"}')
      `;
    }
    const runtime = retentionLayer.pipe(
      Layer.provide(sourceRecordingTestLayer),
      Layer.provide(
        Layer.mergeAll(
          Layer.mock(ThreadLifecycleService)({}),
          Layer.mock(CheckpointServiceV2)({}),
          Layer.mock(ResourceCleanupService)({}),
          Layer.mock(ProjectStoreV2)({ get: () => Effect.succeedNone }),
          Layer.mock(ProviderHistoryMaintenance)({
            purgeSessions: () => Effect.succeed(emptyNativeOutcome),
          }),
          Layer.mock(WorkspaceMaintenanceService)({
            // The real service keeps a workspace another retained conversation attaches.
            cleanupOwnedWorkspace: ({
              workspacePath,
              repositoryRoot,
            }): Effect.Effect<WorkspaceCleanupResult> =>
              workspacePath === sharedPath
                ? Effect.succeed({
                    status: "retained" as const,
                    workspacePath,
                    reason: `The workspace is still owned by retained thread ${parentId}.`,
                  })
                : Ref.update(cleaned, (calls) => [
                    ...calls,
                    [workspacePath, repositoryRoot] as const,
                  ]).pipe(
                    Effect.as({ status: "removed" as const, workspacePath, reason: "expired" }),
                  ),
          }),
          NodeServices.layer,
        ),
      ),
    );
    const result = yield* Effect.flatMap(
      ThreadRetentionService,
      (retention) => retention.runOnce,
    ).pipe(Effect.provide(runtime));
    assert.equal(result.failedDeletionCount, 0);
    assert.equal(result.purgedThreadCount, 3);
    assert.sameDeepMembers(
      [...(yield* Ref.get(cleaned))],
      [
        [preparedPath, "/repository"],
        [linkedPath, "/repository"],
      ],
    );
    const remaining = yield* sql<{
      readonly thread_id: string;
    }>`SELECT thread_id FROM orchestration_v2_projection_threads ORDER BY thread_id`;
    assert.deepEqual(
      remaining.map((row) => row.thread_id),
      [parentId],
    );
  }).pipe(Effect.scoped, Effect.provide(Layer.merge(TestLayer, NodeServices.layer))),
);

// Catches: a repository-free or already-removed scratch thread stays soft-deleted forever,
// or purge leaks a real Git checkpoint ref: a written baseline recorded as missing after a
// failed lookup, or any ref Git cannot currently inspect or delete.
it.effect("purges repository-free threads and deletes real Git checkpoint refs", () =>
  Effect.gen(function* () {
    yield* TestClock.setTime(Date.parse(retentionNow));
    const sink = yield* EventSinkV2;
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const checkpoints = yield* CheckpointServiceV2;
    const store = yield* CheckpointStore.CheckpointStore;
    const git = yield* (yield* VcsDriverRegistry.VcsDriverRegistry).get("git");
    const scratch = yield* fs.makeTempDirectoryScoped({ prefix: "t3-retention-scratch-" });
    const removedScratch = path.join(scratch, "removed-task");
    const repository = yield* fs.makeTempDirectoryScoped({ prefix: "t3-retention-git-" });
    const uninspectable = yield* fs.makeTempDirectoryScoped({ prefix: "t3-retention-broken-" });
    yield* fs.makeDirectory(removedScratch);
    yield* git.initRepository({ cwd: repository });
    yield* git.initRepository({ cwd: uninspectable });

    const statuses: Array<ReadonlyArray<string>> = [];
    const refs = new Map<string, Array<CheckpointRef>>();
    const hasRefs = (cwd: string) =>
      Effect.forEach(refs.get(cwd) ?? [], (checkpointRef) =>
        store.hasCheckpointRef({ cwd, checkpointRef }),
      );
    for (const [name, cwd] of [
      ["scratch", scratch],
      ["removed", removedScratch],
      ["git", repository],
      ["broken", uninspectable],
    ] as const) {
      const threadId = ThreadId.make(`thread:retention:${name}`);
      const thread = { ...makeThread({ threadId }), workspaceRoot: cwd };
      const scope = {
        id: CheckpointScopeId.make(`checkpoint-scope:retention:${name}`),
        threadId,
        runId: RunId.make(`run:retention:${name}`),
        nodeId: NodeId.make(`node:retention:${name}`),
        parentScopeId: null,
        providerThreadId: null,
        kind: "root_run" as const,
        ordinalWithinParent: 0,
        advancesAppRunCount: true,
        cwd,
        createdAt: completedAt,
      };
      const captured = [
        yield* checkpoints.capture({
          scope,
          runId: scope.runId,
          nodeId: scope.nodeId,
          ordinalWithinScope: 1,
          appRunOrdinal: 1,
          capturedAt: completedAt,
        }),
      ];
      if (cwd === repository || cwd === uninspectable) {
        yield* checkpoints.captureBaseline({ scope, ordinalWithinScope: 0 });
        const baseline = yield* checkpoints.materializeBaselineCheckpoint({
          scope,
          ordinalWithinScope: 0,
          nodeId: scope.nodeId,
          capturedAt: scope.createdAt,
        });
        captured.push({ ...baseline, status: "missing" });
        refs.set(
          cwd,
          captured.map((checkpoint) => checkpoint.ref),
        );
      }
      statuses.push(captured.map((checkpoint) => checkpoint.status));
      yield* sink.write({
        events: [
          createdEvent(thread, name),
          {
            id: EventId.make(`event:retention:${name}:scope`),
            type: "checkpoint-scope.created",
            threadId,
            runId: scope.runId,
            nodeId: scope.nodeId,
            occurredAt: completedAt,
            payload: scope,
          },
          ...captured.map((checkpoint) => ({
            id: EventId.make(`event:retention:${name}:checkpoint:${checkpoint.ordinalWithinScope}`),
            type: "checkpoint.captured" as const,
            threadId,
            nodeId: scope.nodeId,
            providerInstanceId,
            occurredAt: completedAt,
            payload: checkpoint,
          })),
          {
            id: EventId.make(`event:retention:${name}:deleted`),
            type: "thread.deleted",
            threadId,
            providerInstanceId,
            occurredAt: completedAt,
            payload: { ...thread, deletedAt: completedAt },
          },
        ],
      });
    }
    assert.deepEqual(statuses, [
      ["missing"],
      ["missing"],
      ["ready", "missing"],
      ["ready", "missing"],
    ]);
    assert.deepEqual(yield* hasRefs(repository), [true, true]);
    yield* fs.remove(removedScratch, { recursive: true });
    const config = path.join(uninspectable, ".git", "config");
    const validConfig = yield* fs.readFileString(config);
    yield* fs.writeFileString(config, "[");
    // Repository discovery is cached for five minutes.
    yield* TestClock.adjust("6 minutes");

    const retention = yield* ThreadRetentionService;
    const result = yield* retention.runOnce;
    assert.equal(result.failedDeletionCount, 1);
    assert.equal(result.purgedThreadCount, 3);
    assert.deepEqual(yield* hasRefs(repository), [false, false]);

    yield* fs.writeFileString(config, validConfig);
    assert.deepEqual(yield* hasRefs(uninspectable), [true, true]);
    const lock = path.join(uninspectable, ".git", `${refs.get(uninspectable)![0]}.lock`);
    yield* fs.writeFileString(lock, "");
    assert.equal((yield* retention.runOnce).failedDeletionCount, 1);
    assert.equal((yield* hasRefs(uninspectable))[0], true);
    yield* fs.remove(lock);
    assert.equal((yield* retention.runOnce).purgedThreadCount, 1);
    assert.deepEqual(yield* hasRefs(uninspectable), [false, false]);
  }).pipe(
    Effect.provide(
      retentionLayer.pipe(
        Layer.provide(sourceRecordingTestLayer),
        Layer.provideMerge(
          Layer.mergeAll(
            Layer.mock(ThreadLifecycleService)({}),
            Layer.mock(ResourceCleanupService)({}),
            Layer.mock(ProjectStoreV2)({ get: () => Effect.succeedNone }),
            Layer.mock(ProviderHistoryMaintenance)({
              purgeSessions: () => Effect.succeed(emptyNativeOutcome),
            }),
            Layer.mock(WorkspaceMaintenanceService)({}),
            realCheckpointLayer,
          ),
        ),
        Layer.provideMerge(TestLayer),
      ),
    ),
  ),
);

it.effect(
  "purges repository-free worktrees across Btrfs and APFS identity transitions and fails closed on replaced repositories",
  () =>
    Effect.gen(function* () {
      const runScenario = (input: {
        readonly platform: NodeJS.Platform;
        readonly repositories: ReadonlyArray<{
          readonly id: string;
          readonly cwd: string;
          readonly gitCommonDirectoryIdentity: string;
        }>;
        readonly worktreeIdentity: string;
      }) =>
        Effect.gen(function* () {
          yield* TestClock.setTime(Date.parse(retentionNow));
          const sink = yield* EventSinkV2;
          const sql = yield* SqlClient.SqlClient;
          const cleaned = yield* Ref.make<Array<readonly [string, string]>>([]);
          const worktreePath = "/worktrees/prepared-mixed";
          const child = {
            ...makeThread({ threadId: ThreadId.make("thread:child-mixed") }),
            projectId: null,
            workspaceRoot: worktreePath,
            worktreePath,
            branch: "feature/mixed",
            deletedAt: completedAt,
          };
          yield* sink.write({
            events: [
              createdEvent(child, "child-mixed"),
              {
                id: EventId.make("event:delete:child-mixed"),
                type: "thread.deleted",
                threadId: child.id,
                providerInstanceId,
                occurredAt: completedAt,
                payload: { ...child, deletedAt: completedAt },
              },
            ],
          });
          for (const repo of input.repositories) {
            const payload = JSON.stringify({
              id: repo.id,
              environmentId: "environment",
              cwd: repo.cwd,
              directoryIdentity: repo.id,
              kind: "git-worktree",
              gitDirectory: `${repo.cwd}/.git`,
              gitCommonDirectory: `${repo.cwd}/.git`,
              gitCommonDirectoryIdentity: repo.gitCommonDirectoryIdentity,
              registeredAt: "2026-08-01T00:00:00.000Z",
            });
            yield* sql`
              INSERT INTO source_locations (location_id, environment_id, cwd, payload_json, health_json)
              VALUES (${repo.id}, 'environment', ${repo.cwd}, ${payload}, '{}')
            `;
          }
          const worktreePayload = JSON.stringify({
            id: "location:worktree-mixed",
            environmentId: "environment",
            cwd: worktreePath,
            directoryIdentity: "location:worktree-mixed",
            kind: "git-worktree",
            gitDirectory: "/repository/.git/worktrees/prepared-mixed",
            gitCommonDirectory: "/repository/.git",
            gitCommonDirectoryIdentity: input.worktreeIdentity,
            registeredAt: "2026-08-01T00:00:00.000Z",
          });
          yield* sql`
            INSERT INTO source_locations (location_id, environment_id, cwd, payload_json, health_json)
            VALUES ('location:worktree-mixed', 'environment', ${worktreePath}, ${worktreePayload}, '{}')
          `;
          yield* sql`
            INSERT INTO conversation_location_attachments (attachment_id, thread_id, location_id, payload_json)
            VALUES ('attachment:child-mixed', ${child.id}, 'location:worktree-mixed', '{"role":"working"}')
          `;
          const runtime = retentionLayer.pipe(
            Layer.provide(sourceRecordingTestLayer),
            Layer.provide(
              Layer.mergeAll(
                Layer.mock(ThreadLifecycleService)({}),
                Layer.mock(CheckpointServiceV2)({}),
                Layer.mock(ResourceCleanupService)({}),
                Layer.mock(ProjectStoreV2)({ get: () => Effect.succeedNone }),
                Layer.mock(ProviderHistoryMaintenance)({
                  purgeSessions: () => Effect.succeed(emptyNativeOutcome),
                }),
                Layer.mock(WorkspaceMaintenanceService)({
                  cleanupOwnedWorkspace: ({
                    workspacePath,
                    repositoryRoot,
                  }): Effect.Effect<WorkspaceCleanupResult> =>
                    Ref.update(cleaned, (calls) => [
                      ...calls,
                      [workspacePath, repositoryRoot] as const,
                    ]).pipe(
                      Effect.as({ status: "removed" as const, workspacePath, reason: "expired" }),
                    ),
                }),
                NodeServices.layer,
              ),
            ),
          );
          const result = yield* Effect.flatMap(
            ThreadRetentionService,
            (retention) => retention.runOnce,
          ).pipe(
            Effect.provide(runtime),
            Effect.provideService(HostProcess.Platform, input.platform),
          );
          return { result, cleaned: yield* Ref.get(cleaned) };
        }).pipe(Effect.provide(TestLayer));

      // Linux Btrfs: legacy anonymous repository row matches a new btrfs-<vol> worktree row.
      const btrfsMixed = yield* runScenario({
        platform: "linux",
        repositories: [
          {
            id: "location:repo-legacy",
            cwd: "/repository",
            gitCommonDirectoryIdentity: "42:12345:1700000000000",
          },
        ],
        worktreeIdentity: "btrfs-9f8e7d6c:12345:1700000000000",
      });
      assert.equal(btrfsMixed.result.failedDeletionCount, 0);
      assert.equal(btrfsMixed.result.purgedThreadCount, 1);
      assert.deepEqual(btrfsMixed.cleaned, [["/worktrees/prepared-mixed", "/repository"]]);

      // Linux Btrfs: re-attaching the main repository adds a refreshed row at the same cwd;
      // both rows deduplicate to the single repository root.
      const btrfsRefreshed = yield* runScenario({
        platform: "linux",
        repositories: [
          {
            id: "location:repo-legacy",
            cwd: "/repository",
            gitCommonDirectoryIdentity: "42:12345:1700000000000",
          },
          {
            id: "location:repo-refreshed",
            cwd: "/repository",
            gitCommonDirectoryIdentity: "btrfs-9f8e7d6c:12345:1700000000000",
          },
        ],
        worktreeIdentity: "42:12345:1700000000000",
      });
      assert.equal(btrfsRefreshed.result.failedDeletionCount, 0);
      assert.equal(btrfsRefreshed.result.purgedThreadCount, 1);
      assert.deepEqual(btrfsRefreshed.cleaned, [["/worktrees/prepared-mixed", "/repository"]]);

      // macOS APFS: repository and worktree recorded across a reboot with different st_dev.
      const apfsMixed = yield* runScenario({
        platform: "darwin",
        repositories: [
          {
            id: "location:repo-apfs-old",
            cwd: "/repository",
            gitCommonDirectoryIdentity: "16777234:12345:1700000000000",
          },
        ],
        worktreeIdentity: "16777235:12345:1700000000000",
      });
      assert.equal(apfsMixed.result.failedDeletionCount, 0);
      assert.equal(apfsMixed.result.purgedThreadCount, 1);
      assert.deepEqual(apfsMixed.cleaned, [["/worktrees/prepared-mixed", "/repository"]]);

      // Fail-closed: a replaced repository at the same path (different inode/birthtime) must not match.
      const replaced = yield* runScenario({
        platform: "linux",
        repositories: [
          {
            id: "location:repo-replaced",
            cwd: "/repository",
            gitCommonDirectoryIdentity: "btrfs-9f8e7d6c:99999:1700000099999",
          },
        ],
        worktreeIdentity: "42:12345:1700000000000",
      });
      assert.equal(replaced.result.failedDeletionCount, 1);
      assert.equal(replaced.result.purgedThreadCount, 0);
      assert.deepEqual(replaced.cleaned, []);
    }),
);
