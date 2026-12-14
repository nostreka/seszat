import {
  ConversationLocationError,
  isLiveSubagentShell,
  isProviderNativeSubagentThread,
  type OrchestrationV2AppThread,
  type OrchestrationV2Checkpoint,
  type OrchestrationV2CheckpointScope,
  type OrchestrationV2ProviderThread,
  type OrchestrationV2StoredEvent,
  type OrchestrationV2ThreadShell,
  type TaskFolder,
} from "@seszat/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import type * as FileSystem from "effect/FileSystem";
import * as Stream from "effect/Stream";
import type { ConversationLocationStore } from "../conversationLocations/ConversationLocationStore.ts";
import type { SourceLocationRegistry } from "../sourceRecording/SourceLocationRegistry.ts";
import type { SourceLocationStore } from "../sourceRecording/SourceLocationStore.ts";
import type { EventStoreV2 } from "./EventStore.ts";
import * as Option from "effect/Option";
import type * as Path from "effect/Path";
import type { ProjectionStoreV2 } from "./ProjectionStore.ts";
import type * as ProjectStore from "./ProjectStore.ts";

const UNFINISHED_RUN_STATUSES = new Set(["queued", "preparing", "starting", "running", "waiting"]);
// Failed stays out: errored sessions can keep streaming into the worktree.
const STOPPED_SUBAGENT_STATUSES = new Set(["completed", "interrupted", "cancelled"]);

export const SHARED_WORKSPACE_RESTORE_MESSAGE =
  "File restore requires an isolated worktree. This workspace may contain changes from another thread or a side chat. Rewind the conversation without restoring files instead, or delete side chats you no longer need.";

/** Scope IDs are reused across runs; their projection is not historical evidence. */
export const recordedCheckpointScope = Effect.fn("recordedCheckpointScope")(function* (
  checkpoint: OrchestrationV2Checkpoint,
  events: EventStoreV2["Service"],
) {
  const occurrence = yield* events
    .read({ threadId: checkpoint.threadId, eventType: "checkpoint.captured" })
    .pipe(
      Stream.filter(
        ({ event }) =>
          event.type === "checkpoint.captured" &&
          event.payload.id === checkpoint.id &&
          event.payload.scopeId === checkpoint.scopeId &&
          event.payload.runId === checkpoint.runId &&
          event.payload.ref === checkpoint.ref &&
          event.payload.status === "ready" &&
          DateTime.toEpochMillis(event.payload.capturedAt) ===
            DateTime.toEpochMillis(checkpoint.capturedAt),
      ),
      Stream.runFold(
        () => null as OrchestrationV2StoredEvent | null,
        (_, event) => event,
      ),
    );
  if (occurrence === null) {
    return yield* new ConversationLocationError({
      message: "The checkpoint's recorded capture is unavailable. Rewind without restoring files.",
    });
  }
  const historical = yield* events
    .read({ threadId: checkpoint.threadId, throughSequence: occurrence.sequence })
    .pipe(
      Stream.runFold(
        () => ({
          scope: null as OrchestrationV2CheckpointScope | null,
          thread: null as OrchestrationV2AppThread | null,
          scopeThread: null as OrchestrationV2AppThread | null,
        }),
        (state, { event }) => {
          if (event.type === "checkpoint-scope.created" && event.payload.id === checkpoint.scopeId)
            return { ...state, scope: event.payload, scopeThread: state.thread };
          if (event.type.startsWith("thread.") && "worktreePath" in event.payload)
            return { ...state, thread: event.payload };
          return state;
        },
      ),
    );
  if (historical.scope === null || historical.scopeThread === null) {
    return yield* new ConversationLocationError({
      message:
        "The checkpoint's original workspace evidence is unavailable. Rewind without restoring files.",
    });
  }
  return { scope: historical.scope, thread: historical.scopeThread };
});

/** Resolve against the selected checkpoint's run, never the conversation's current selection. */
export const recordedCheckpointRestoreThread = Effect.fn("recordedCheckpointRestoreThread")(
  function* (
    thread: OrchestrationV2AppThread,
    checkpoint: OrchestrationV2Checkpoint,
    scope: OrchestrationV2CheckpointScope,
    dependencies: {
      readonly locations: ConversationLocationStore["Service"];
      readonly registry: SourceLocationRegistry["Service"];
      readonly sources: SourceLocationStore["Service"];
      readonly fileSystem: FileSystem.FileSystem;
    },
  ) {
    const { locations, registry, sources, fileSystem } = dependencies;
    // Baseline checkpoints have no runId, but their recorded scope has the run
    // which captured the baseline. Never substitute the current root scope here.
    const runId = checkpoint.runId ?? scope.runId;
    // The context in force at capture, not one its run received or selected afterwards.
    const context =
      runId === null
        ? null
        : yield* locations.deliveredForRun(
            thread.id,
            runId,
            DateTime.toEpochMillis(checkpoint.capturedAt),
          );
    if (context === null) {
      const baselines = (yield* sources.forRun(thread.id, runId)).filter(
        (entry) =>
          runId !== null ||
          Date.parse(entry.capturedAt) <= DateTime.toEpochMillis(checkpoint.capturedAt),
      );
      if (baselines.length === 0) return thread;
      const cwd = yield* fileSystem.realPath(scope.cwd);
      const targets = baselines.filter((entry) => entry.cwd === scope.cwd || entry.cwd === cwd);
      if (targets.length === 0) {
        return yield* new ConversationLocationError({
          message:
            "The checkpoint scope does not match its recorded source baseline. Rewind without restoring files.",
        });
      }
      for (const baseline of targets) {
        const recorded = yield* sources.get(baseline.locationId);
        if (recorded === null || recorded.location.cwd !== cwd) {
          return yield* new ConversationLocationError({
            message:
              "The checkpoint's recorded source identity is unavailable or changed. Rewind without restoring files.",
          });
        }
        yield* registry.validate(recorded.location);
      }
      return thread;
    }
    const cwd = yield* fileSystem.realPath(scope.cwd);
    const targets = context.locations.filter(
      (entry) => entry.role === "working" && entry.location.cwd === cwd,
    );
    if (targets.length !== 1) {
      return yield* new ConversationLocationError({
        message:
          "The checkpoint scope does not identify exactly one working location in its recorded run. Rewind without restoring files.",
      });
    }
    const location = targets[0]!.location;
    yield* registry.validate(location);
    // Only a dedicated Git worktree can pass the existing whole-checkout isolation guard.
    return {
      ...thread,
      worktreePath:
        location.kind === "git-worktree" && location.gitDirectory !== location.gitCommonDirectory
          ? location.cwd
          : null,
    };
  },
);

// A checkpoint snapshots the whole checkout. Check at command admission and
// again before provider rollback so a newly shared worktree is rejected too.
export const isCheckpointRestoreIsolated = Effect.fn("orchestrationV2.isCheckpointRestoreIsolated")(
  function* (
    thread: Pick<OrchestrationV2AppThread, "id" | "worktreePath">,
    scope: Pick<OrchestrationV2CheckpointScope, "cwd">,
    /** The task folder the thread works in: a file restore reaches its repository worktrees too. */
    taskFolder: Pick<TaskFolder, "repositories"> | null,
    dependencies: {
      readonly fileSystem: FileSystem.FileSystem;
      readonly projections: ProjectionStoreV2["Service"];
      readonly locations?: ConversationLocationStore["Service"];
      readonly projects: ProjectStore.ProjectStoreV2["Service"];
      readonly path: Path.Path;
    },
  ) {
    const { fileSystem, projections, projects, path } = dependencies;
    const contains = (parent: string, child: string) => {
      const relative = path.relative(parent, child);
      return (
        relative === "" ||
        (!path.isAbsolute(relative) && relative !== ".." && !relative.startsWith(`..${path.sep}`))
      );
    };
    const worktreePath = thread.worktreePath;
    let shared = worktreePath == null;
    if (!shared && worktreePath !== null) {
      // Storage cleanup may have removed the worktree; rollback recreates it.
      const resolve = Effect.fnUntraced(function* (target: string) {
        let cursor = path.resolve(target);
        const trailing: Array<string> = [];
        for (;;) {
          const resolved = yield* fileSystem.realPath(cursor).pipe(
            Effect.catchIf(
              (error) => error.reason._tag === "NotFound",
              (_error) => Effect.succeed(null),
            ),
          );
          if (resolved !== null) {
            return trailing.length === 0 ? resolved : path.join(resolved, ...trailing.toReversed());
          }
          const parent = path.dirname(cursor);
          if (parent === cursor) {
            return trailing.length === 0 ? cursor : path.join(cursor, ...trailing.toReversed());
          }
          trailing.push(path.basename(cursor));
          cursor = parent;
        }
      });
      const cwd = yield* resolve(scope.cwd);
      const worktreeCwd = yield* resolve(worktreePath);
      shared = cwd !== worktreeCwd;
      if (!shared) {
        const restored = [
          cwd,
          ...(yield* Effect.forEach(taskFolder?.repositories ?? [], (repository) =>
            resolve(repository.worktreePath),
          )),
        ];
        const shell = yield* projections.getShellSnapshot();
        const threads = [...shell.threads, ...shell.archivedThreads];
        const threadsById = new Map(threads.map((candidate) => [candidate.id, candidate]));
        const subagentAncestors = (candidate: OrchestrationV2ThreadShell) => {
          const ancestors: OrchestrationV2AppThread["id"][] = [];
          const seen = new Set<string>();
          let current: OrchestrationV2ThreadShell | undefined = candidate;
          while (current !== undefined && !seen.has(current.id)) {
            seen.add(current.id);
            if (current.lineage.relationshipToParent !== "subagent") return undefined;
            const parentId: OrchestrationV2AppThread["id"] | null = current.lineage.parentThreadId;
            if (parentId === null) return undefined;
            ancestors.push(parentId);
            if (parentId === thread.id) return ancestors;
            current = threadsById.get(parentId);
          }
          return undefined;
        };
        const ancestorProviders = new Map<
          OrchestrationV2AppThread["id"],
          ReadonlyArray<OrchestrationV2ProviderThread>
        >();
        const checkedPaths = new Set<string>();
        for (const otherThread of threads) {
          if (otherThread.id === thread.id || otherThread.deletedAt !== null) continue;
          // An idle side chat that only answered questions never touched the shared worktree.
          if (
            otherThread.lineage.sideChat === true &&
            otherThread.activeRunId === null &&
            otherThread.worktreePath === worktreePath
          ) {
            const { turnItems } = yield* projections.getThreadRecords(
              otherThread.id,
              ["turnItems"],
              {
                turnItemTypes: ["command_execution", "file_change", "dynamic_tool"],
              },
            );
            if (turnItems.length === 0) continue;
          }
          const other = yield* projections.getCheckpointContext(otherThread.id);
          const nativeSubagent = isProviderNativeSubagentThread(otherThread);
          const ancestors = subagentAncestors(otherThread);
          // Native children can be runless; their completion lives on the parent's task record.
          if (
            otherThread.worktreePath === worktreePath &&
            (STOPPED_SUBAGENT_STATUSES.has(otherThread.status) ||
              (nativeSubagent && otherThread.status === "idle" && other.runs.length === 0)) &&
            otherThread.activeRunId === null &&
            !isLiveSubagentShell(otherThread) &&
            ancestors !== undefined &&
            !other.runs.some((run) => UNFINISHED_RUN_STATUSES.has(run.status)) &&
            otherThread.lineage.parentThreadId !== null &&
            otherThread.forkedFrom?.type === "node"
          ) {
            const taskNodeId = otherThread.forkedFrom.nodeId;
            const { subagents } = yield* projections.getThreadRecords(
              otherThread.lineage.parentThreadId,
              ["subagents"],
              { subagentIds: [taskNodeId] },
            );
            const task = subagents.find(
              (candidate) =>
                candidate.id === taskNodeId && candidate.childThreadId === otherThread.id,
            );
            if (
              task !== undefined &&
              STOPPED_SUBAGENT_STATUSES.has(task.status) &&
              task.origin === (nativeSubagent ? "provider_native" : "app_owned")
            ) {
              if (!nativeSubagent && task.status === "completed") continue;
              // Runless shells omit background work, and a stop can leave tool work unsettled;
              // inspect the raw records before restoring files.
              const { providerThreads, turnItems } = yield* projections.getThreadRecords(
                otherThread.id,
                ["providerThreads", "turnItems"],
                {
                  turnItemTypes: ["command_execution", "file_change", "dynamic_tool", "subagent"],
                  turnItemStatuses: ["pending", "running", "waiting"],
                },
              );
              if (
                turnItems.length === 0 &&
                !providerThreads.some(
                  (providerThread) =>
                    providerThread.status === "active" ||
                    (providerThread.pendingBackgroundTasks?.length ?? 0) > 0,
                )
              ) {
                // Claude can keep a child's unattributed background commands on an ancestor session.
                let pendingAncestorWork = false;
                for (const ancestorId of ancestors) {
                  let providers = ancestorProviders.get(ancestorId);
                  if (providers === undefined) {
                    const records = yield* projections.getThreadRecords(ancestorId, [
                      "providerThreads",
                    ]);
                    providers = records.providerThreads;
                    ancestorProviders.set(ancestorId, providers);
                  }
                  if (
                    providers.some(
                      (provider) =>
                        provider.providerInstanceId === task.providerInstanceId &&
                        (provider.pendingBackgroundTasks?.length ?? 0) > 0,
                    )
                  ) {
                    pendingAncestorWork = true;
                    break;
                  }
                }
                if (!pendingAncestorWork) continue;
              }
            }
          }
          const providerContext = yield* projections.getThreadProviderContext(otherThread.id);
          const paths = [
            otherThread.workspaceRoot,
            otherThread.worktreePath,
            ...other.checkpointScopes.map((candidate) => candidate.cwd),
            ...((yield* dependencies.locations === undefined
              ? Effect.succeed(null)
              : dependencies.locations.current(otherThread.id))?.locations.map(
              (entry) => entry.location.cwd,
            ) ?? []),
            // A failed turn can leave an errored session with a live event stream.
            // A session shared across threads keeps the cwd it was opened with,
            // often another thread's; each turn runs in the thread's own
            // worktree or project root, which this list already covers.
            ...providerContext.providerSessions
              .filter(
                (session) =>
                  session.status !== "stopped" &&
                  !session.capabilities.sessions.supportsMultipleProviderThreadsPerSession,
              )
              .map((session) => session.cwd),
          ].filter((value): value is string => value !== null);
          if (
            otherThread.workspaceRoot === null &&
            otherThread.worktreePath === null &&
            otherThread.projectId !== null
          ) {
            const project = yield* projects.get(otherThread.projectId, { includeDeleted: true });
            if (Option.isNone(project)) return false;
            paths.push(project.value.workspaceRoot);
          }
          for (const candidate of paths) {
            if (checkedPaths.has(candidate)) continue;
            checkedPaths.add(candidate);
            const otherCwd = yield* resolve(candidate);
            if (
              restored.some((folder) => contains(folder, otherCwd) || contains(otherCwd, folder))
            ) {
              shared = true;
              break;
            }
          }
          if (shared) break;
        }
      }
    }
    return !shared;
  },
);
