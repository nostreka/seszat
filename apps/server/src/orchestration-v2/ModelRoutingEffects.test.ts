import { ConversationLocationService } from "../conversationLocations/ConversationLocationService.ts";
import {
  storageBlockReason,
  AutomaticWorkAdmission,
} from "../maintenance/AutomaticWorkAdmission.ts";
import {
  WorkspaceStorageReservationError,
  WorkspaceStorageReservations,
} from "../maintenance/WorkspaceStorageReservations.ts";
import {
  CommandId,
  ConversationLocationError,
  EnvironmentId,
  LocationId,
  NodeId,
  ProjectId,
  RunId,
  ThreadId,
  type OrchestrationV2Command,
  type OrchestrationV2PreparedWorkspace,
  type OrchestrationV2ThreadProjection,
} from "@seszat/contracts";
import { expect, it } from "@effect/vitest";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import { ConversationLocationStore } from "../conversationLocations/ConversationLocationStore.ts";
import { ProviderRegistry } from "../provider/ProviderRegistry.ts";
import { OrchestrationEffectExecutorV2 } from "./EffectWorker.ts";
import { EffectOutboxV2, type OrchestrationEffectV2 } from "./EffectOutbox.ts";
import * as ServerSettings from "../serverSettings.ts";
import { layer as modelRoutingEffectsLayer } from "./ModelRoutingEffects.ts";
import {
  type ModelRoutingRequirement,
  isModelRoutingWaiting,
  ModelRoutingError,
  ModelRoutingService,
} from "./ModelRoutingService.ts";
import type { ProjectionRecordField, ProjectionRecordFilter } from "./ProjectionStore.ts";
import { ProviderTurnStartServiceV2 } from "./ProviderTurnStartService.ts";
import { ThreadManagementService } from "./ThreadManagementService.ts";

const runSelection = { instanceId: "parent-instance", model: "parent-model" };
const parentThreadId = ThreadId.make("thread:routing-parent");
const taskId = NodeId.make("node:routing-task");
const sourceLocationId = LocationId.make("location:source");

const allocateEffect = {
  id: "effect:routing",
  commandId: CommandId.make("command:routing"),
  threadId: parentThreadId,
  request: {
    type: "model-routing.allocate",
    parentRunId: RunId.make("run:parent"),
    parentNodeId: NodeId.make("node:parent"),
    taskId,
    sourceCommandId: CommandId.make("command:source"),
    requirements: {
      role: "implementer",
      complexity: "standard",
      excludeFamilies: [],
      differentFromTaskIds: [],
    },
    runtimeMode: "auto",
    interactionMode: "default",
  },
} as unknown as OrchestrationEffectV2;

const preparedWorkspaceFixture: OrchestrationV2PreparedWorkspace = {
  location: {
    id: LocationId.make("location:prepared"),
    environmentId: EnvironmentId.make("env:test"),
    cwd: "/tmp/prepared/worktree",
    directoryIdentity: "dev:1",
    kind: "git-worktree",
    gitDirectory: "/tmp/repo/.git/worktrees/prepared",
    gitCommonDirectory: "/tmp/repo/.git",
    gitCommonDirectoryIdentity: "dev:repo",
    registeredAt: "2026-12-14T00:00:00.000Z",
  },
  executionCwd: "/tmp/prepared/worktree",
  projectId: null,
  baselineId: "baseline:initial",
  worktreePath: "/tmp/prepared/worktree",
  branch: "seszat/prepared",
};

/** A parent owning one queued task, with whatever workspace the case needs. */
const parentProjection = (input: {
  readonly projectId: ProjectId | null;
  readonly task?: Record<string, unknown>;
  readonly extraSubagents?: ReadonlyArray<Record<string, unknown>>;
}) =>
  ({
    thread: { id: parentThreadId, projectId: input.projectId },
    runs: [{ id: RunId.make("run:parent"), modelSelection: runSelection }],
    messages: [],
    subagents: [
      {
        id: taskId,
        status: "pending",
        childThreadId: null,
        prompt: "Investigate",
        title: null,
        ...input.task,
      },
      ...(input.extraSubagents ?? []),
    ],
  }) as unknown as OrchestrationV2ThreadProjection;

/** Exercises routing without opening a provider session or ever loading full projections. */
const runAllocation = (input: {
  readonly effect?: OrchestrationEffectV2;
  readonly projection?: OrchestrationV2ThreadProjection;
  readonly projectionsByThread?: ReadonlyMap<ThreadId, OrchestrationV2ThreadProjection>;
  readonly getProjection?: (
    threadId: ThreadId,
    callIndex: number,
  ) => OrchestrationV2ThreadProjection;
  readonly routing: Record<string, unknown>;
  readonly locations?: Partial<ConversationLocationService["Service"]>;
  readonly storageReason?: string;
  readonly reserve?: WorkspaceStorageReservations["Service"]["reserve"];
  readonly onDispatch?: (command: OrchestrationV2Command) => Effect.Effect<void, unknown>;
}) =>
  Effect.gen(function* () {
    const dispatched: Array<OrchestrationV2Command> = [];
    const recordReads: Array<{
      readonly threadId: ThreadId;
      readonly fields: ReadonlyArray<ProjectionRecordField>;
      readonly filter: ProjectionRecordFilter | undefined;
    }> = [];
    let readCount = 0;
    const resolveProjection = (threadId: ThreadId) => {
      const index = readCount++;
      if (input.getProjection !== undefined) return input.getProjection(threadId, index);
      const mapped = input.projectionsByThread?.get(threadId);
      if (mapped !== undefined) return mapped;
      return input.projection!;
    };
    const layer = modelRoutingEffectsLayer.pipe(
      Layer.provide(
        Layer.mergeAll(
          Layer.succeed(AutomaticWorkAdmission, {
            blockedReason: Effect.succeed(input.storageReason ?? null),
          }),
          Layer.mock(WorkspaceStorageReservations)({
            reserve: input.reserve ?? (() => Effect.void),
          }),
          Layer.mock(ConversationLocationService)(input.locations ?? {}),
          Layer.succeed(OrchestrationEffectExecutorV2, { execute: () => Effect.void }),
          ServerSettings.layerTest(),
          Layer.mock(EffectOutboxV2)({ hasUndeliveredStop: () => Effect.succeed(false) }),
          Layer.mock(ThreadManagementService)({
            getThreadProjection: () =>
              Effect.die(
                "ModelRoutingEffects must use targeted getThreadRecords, not getThreadProjection",
              ),
            getThreadRecords: (
              threadId: ThreadId,
              fields: ReadonlyArray<ProjectionRecordField>,
              filter?: ProjectionRecordFilter,
            ) =>
              Effect.sync(() => {
                recordReads.push({ threadId, fields, filter });
                const source = resolveProjection(threadId);
                const result: Record<string, unknown> = { thread: source.thread };
                for (const field of fields) {
                  if (field === "runs") {
                    const runs = source.runs ?? [];
                    result.runs =
                      filter?.runIds === undefined
                        ? runs
                        : runs.filter((run) => filter.runIds!.includes(run.id));
                  } else if (field === "messages") {
                    const messages = source.messages ?? [];
                    result.messages =
                      filter?.messageIds === undefined
                        ? messages
                        : messages.filter((message) => filter.messageIds!.includes(message.id));
                  } else if (field === "subagents") {
                    const subagents = source.subagents ?? [];
                    result.subagents = subagents.filter((subagent) => {
                      if (
                        filter?.subagentIds !== undefined &&
                        !filter.subagentIds.includes(subagent.id)
                      )
                        return false;
                      if (
                        filter?.subagentChildThreadIds !== undefined &&
                        (subagent.childThreadId === null ||
                          !filter.subagentChildThreadIds.includes(subagent.childThreadId))
                      )
                        return false;
                      return true;
                    });
                  } else {
                    result[field] = source[field] ?? [];
                  }
                }
                return result;
              }),
            dispatch: (command: OrchestrationV2Command) =>
              Effect.gen(function* () {
                dispatched.push(command);
                if (input.onDispatch !== undefined) yield* input.onDispatch(command);
                return { sequence: 1, storedEvents: [] };
              }),
          } as unknown as Partial<ThreadManagementService["Service"]>),
          Layer.mock(ProviderRegistry)({
            getProviders: Effect.succeed([]),
          } satisfies Partial<ProviderRegistry["Service"]>),
          Layer.mock(ConversationLocationStore)({
            current: () => Effect.succeed(null),
          } as unknown as Partial<ConversationLocationStore["Service"]>),
          Layer.mock(ProviderTurnStartServiceV2)({}),
          Layer.mock(ModelRoutingService)(
            input.routing as unknown as Partial<ModelRoutingService["Service"]>,
          ),
        ),
      ),
    );
    yield* Effect.gen(function* () {
      const executor = yield* OrchestrationEffectExecutorV2;
      yield* executor.execute(input.effect ?? allocateEffect, { willRetry: false });
    }).pipe(
      Effect.provide(layer),
      Effect.catchIf(isModelRoutingWaiting, () => Effect.void),
    );
    return { dispatched, recordReads };
  });

// Catches a remote restart bypassing model admission because the child has no local parent.
it.effect("uses the receiving host's allocation for each provider start on a linked thread", () =>
  Effect.gen(function* () {
    const threadId = ThreadId.make("thread:remote-delegate:test");
    const started: Array<unknown> = [];
    for (const type of ["provider-turn.start", "provider-turn.restart"]) {
      const runId = RunId.make(type);
      yield* runAllocation({
        effect: { ...allocateEffect, threadId, request: { type, runId } } as OrchestrationEffectV2,
        projection: {
          thread: {
            id: threadId,
            lineage: { relationshipToParent: null },
            delegatedFrom: { threadId: parentThreadId },
          },
          runs: [
            { id: runId, status: "starting", userMessageId: null, modelSelection: runSelection },
          ],
          messages: [],
        } as unknown as OrchestrationV2ThreadProjection,
        routing: {
          remoteAllocation: (id: ThreadId) => {
            expect(id).toBe(threadId);
            return Effect.succeed({
              allocationId: "box",
              localTargetRef: runSelection.instanceId,
              model: runSelection.model,
              options: [],
            });
          },
          beforeStart: (input: unknown) => Effect.sync(() => started.push(input)),
        },
      });
    }
    expect(started).toEqual([
      { allocationId: "box", threadId, runId: "provider-turn.start" },
      { allocationId: "box", threadId, runId: "provider-turn.restart" },
    ]);
  }),
);

// Catches a subagent turn start loading full parent/child projections instead of targeted records.
it.effect("reads only targeted run and subagent records when starting a local subagent turn", () =>
  Effect.gen(function* () {
    const childThreadId = ThreadId.make("thread:subagent-child");
    const runId = RunId.make("run:child-1");
    const bound: Array<unknown> = [];
    const started: Array<unknown> = [];
    const { recordReads } = yield* runAllocation({
      effect: {
        ...allocateEffect,
        threadId: childThreadId,
        request: { type: "provider-turn.start", runId },
      } as OrchestrationEffectV2,
      projectionsByThread: new Map([
        [
          childThreadId,
          {
            thread: {
              id: childThreadId,
              lineage: { relationshipToParent: "subagent", parentThreadId },
              delegatedFrom: null,
            },
            runs: [
              {
                id: runId,
                status: "starting",
                userMessageId: "msg:1",
                modelSelection: runSelection,
              },
            ],
            messages: [],
          } as unknown as OrchestrationV2ThreadProjection,
        ],
        [
          parentThreadId,
          parentProjection({
            projectId: null,
            task: { childThreadId, routing: { allocationId: "alloc:child" } },
          }),
        ],
      ]),
      routing: {
        bind: (allocationId: string, boundTaskId: NodeId, boundParent: ThreadId) =>
          Effect.sync(() => bound.push({ allocationId, boundTaskId, boundParent })),
        beforeStart: (input: unknown) => Effect.sync(() => started.push(input)),
      },
    });

    expect(recordReads).toEqual([
      { threadId: childThreadId, fields: ["runs"], filter: { runIds: [runId] } },
      {
        threadId: parentThreadId,
        fields: ["subagents"],
        filter: { subagentChildThreadIds: [childThreadId] },
      },
    ]);
    expect(bound).toEqual([
      { allocationId: "alloc:child", boundTaskId: taskId, boundParent: parentThreadId },
    ]);
    expect(started).toEqual([{ allocationId: "alloc:child", threadId: childThreadId, runId }]);
  }),
);

// catches: a misconfigured coordinator leaves the delegated task
// queued forever, because settling its allocation fails for that same missing
// configuration and aborts before the durable failure is ever recorded.
it.effect("records an unavailable task even when the allocation cannot be settled remotely", () =>
  Effect.gen(function* () {
    const unconfigured = () =>
      Effect.fail(
        new ModelRoutingError({
          message: "The routing coordinator requires HTTPS or loopback.",
          retryable: false,
        }),
      );
    const { dispatched } = yield* runAllocation({
      projection: parentProjection({ projectId: ProjectId.make("project:parent") }),
      routing: { allocate: unconfigured, releaseExecution: unconfigured },
    });

    expect(dispatched).toHaveLength(1);
    expect(dispatched[0]).toMatchObject({
      type: "delegated_task.routing.update",
      taskId,
      state: "unavailable",
      reason: "The routing coordinator requires HTTPS or loopback.",
    });
  }),
);

// catches: a child given its own prepared worktree outside any project is
// allocated against the parent's project, so a provider that cannot run a
// repository-free conversation wins and the child fails before working.
it.effect("judges a separately prepared worktree by its own project, not the parent's", () =>
  Effect.gen(function* () {
    const requests: ModelRoutingRequirement[] = [];
    yield* runAllocation({
      projection: parentProjection({
        projectId: ProjectId.make("project:parent"),
        task: { preparedWorkspace: { projectId: null, executionCwd: "/tmp/prepared" } },
      }),
      routing: {
        allocate: (request: ModelRoutingRequirement) =>
          Effect.sync(() => requests.push(request)).pipe(
            Effect.andThen(
              Effect.fail(new ModelRoutingError({ message: "stop here", retryable: false })),
            ),
          ),
        releaseExecution: () => Effect.void,
      },
    });

    expect(requests[0]).toMatchObject({
      parentSelection: runSelection,
      context: { repositoryFree: true, locationContext: true },
    });
  }),
);

// catches: disk pressure consumes a delegation's retry budget or prepares its worktree before admission.
it.effect("keeps low-storage delegations pending and retries after space recovers", () =>
  Effect.gen(function* () {
    const reason = storageBlockReason("/state", 9 * 1024 ** 3, 193 * 1024 ** 3)!;
    const projection = parentProjection({
      projectId: null,
      task: { workspaceRequest: { locationId: "source" } },
    });
    const { dispatched: blocked } = yield* runAllocation({
      projection,
      routing: {},
      storageReason: reason,
    });
    expect(blocked).toMatchObject([
      { type: "delegated_task.routing.update", state: "pending", reason },
    ]);
    const refusal = new WorkspaceStorageReservationError({
      directory: "/worktrees",
      freeBytes: 25 * 1024 ** 3,
      reservedBytes: 10 * 1024 ** 3,
      requiredBytes: 20 * 1024 ** 3,
    });
    const { dispatched: reserved } = yield* runAllocation({
      projection,
      routing: {},
      reserve: () => Effect.fail(refusal),
    });
    expect(reserved).toMatchObject([
      { type: "delegated_task.routing.update", state: "pending", reason: refusal.message },
    ]);
    expect(storageBlockReason("/state", 20 * 1024 ** 3, 193 * 1024 ** 3)).toBeNull();
    let allocated = false;
    yield* runAllocation({
      projection: parentProjection({ projectId: null }),
      routing: {
        allocate: () =>
          Effect.sync(() => {
            allocated = true;
          }).pipe(
            Effect.andThen(
              Effect.fail(
                new ModelRoutingError({ message: "reached allocator", retryable: false }),
              ),
            ),
          ),
        releaseExecution: () => Effect.void,
      },
    });
    expect(allocated).toBe(true);
  }),
);

// Catches worktree preparation running before family dependencies and model availability are resolved.
it.effect(
  "resolves dependencies and model availability before preparing a delegated workspace",
  () =>
    Effect.gen(function* () {
      const events: Array<string> = [];
      const dependencyTaskId = NodeId.make("node:other-task");
      const waitingEffect = {
        ...allocateEffect,
        request: {
          ...allocateEffect.request,
          requirements: {
            role: "implementer",
            complexity: "standard",
            excludeFamilies: [],
            differentFromTaskIds: [dependencyTaskId],
          },
        },
      } as unknown as OrchestrationEffectV2;

      const { dispatched: waitingDispatched } = yield* runAllocation({
        effect: waitingEffect,
        projection: parentProjection({
          projectId: ProjectId.make("project:parent"),
          task: { workspaceRequest: { locationId: sourceLocationId } },
          extraSubagents: [{ id: dependencyTaskId, status: "pending", model: null }],
        }),
        locations: {
          resolveDelegatedWorkspaceMetadata: () =>
            Effect.sync(() => {
              events.push("metadata");
              return { projectId: null };
            }),
          prepareDelegatedWorkspace: () =>
            Effect.sync(() => {
              events.push("prepare");
              return preparedWorkspaceFixture;
            }),
        },
        routing: {},
      });
      expect(events).toEqual([]);
      expect(waitingDispatched).toMatchObject([
        { type: "delegated_task.routing.update", state: "pending" },
      ]);

      const { dispatched: retryableModelDispatched } = yield* runAllocation({
        projection: parentProjection({
          projectId: ProjectId.make("project:parent"),
          task: { workspaceRequest: { locationId: sourceLocationId } },
        }),
        locations: {
          resolveDelegatedWorkspaceMetadata: () =>
            Effect.sync(() => {
              events.push("metadata");
              return { projectId: null };
            }),
          prepareDelegatedWorkspace: () =>
            Effect.sync(() => {
              events.push("prepare");
              return preparedWorkspaceFixture;
            }),
          cleanupDelegatedWorkspace: () =>
            Effect.sync(() => {
              events.push("cleanup");
            }),
        },
        routing: {
          allocate: (request: ModelRoutingRequirement) =>
            Effect.sync(() => {
              events.push(`allocate:${request.context?.repositoryFree ? "free" : "project"}`);
            }).pipe(
              Effect.andThen(
                Effect.fail(
                  new ModelRoutingError({
                    message: "All eligible models are busy.",
                    retryable: true,
                  }),
                ),
              ),
            ),
        },
      });
      expect(events).toEqual(["metadata", "allocate:free"]);
      expect(retryableModelDispatched).toMatchObject([
        { type: "delegated_task.routing.update", state: "pending" },
      ]);
    }),
);

// Catches cancelled or failed delegated workspace preparations leaking worktrees or failing to release allocations.
it.effect("cleans up unfinished delegated workspaces on cancel and permanent setup failure", () =>
  Effect.gen(function* () {
    const actions: Array<string> = [];

    // Cancelled before preparation starts: cleans up any leftover partial prep and releases execution.
    yield* runAllocation({
      projection: parentProjection({
        projectId: null,
        task: { status: "cancelled", workspaceRequest: { locationId: sourceLocationId } },
      }),
      locations: {
        cleanupDelegatedWorkspace: ({ operationId }) =>
          Effect.sync(() => {
            actions.push(`cleanup:${operationId}`);
          }),
      },
      routing: {
        releaseExecution: (id: string) =>
          Effect.sync(() => {
            actions.push(`release:${id}`);
          }),
      },
    });
    expect(actions).toEqual([`cleanup:delegate-workspace:${taskId}`, `release:${taskId}`]);

    // Cancelled while prepareDelegatedWorkspace is running: cleans up instead of creating child.
    actions.length = 0;
    const { dispatched: cancelledMidPrep } = yield* runAllocation({
      getProjection: (_threadId, callIndex) =>
        parentProjection({
          projectId: null,
          task: {
            status: callIndex === 0 ? "pending" : "cancelled",
            workspaceRequest: { locationId: sourceLocationId },
          },
        }),
      locations: {
        resolveDelegatedWorkspaceMetadata: () => Effect.succeed({ projectId: null }),
        prepareDelegatedWorkspace: () =>
          Effect.sync(() => {
            actions.push("prepare");
            return preparedWorkspaceFixture;
          }),
        cleanupDelegatedWorkspace: () =>
          Effect.sync(() => {
            actions.push("cleanup");
          }),
      },
      routing: {
        allocate: () =>
          Effect.succeed({
            allocationId: "alloc:1",
            modelFamily: "openai",
            selection: runSelection,
            reason: "selected",
          }),
        bind: () => Effect.void,
        releaseExecution: () =>
          Effect.sync(() => {
            actions.push("release");
          }),
      },
    });
    expect(cancelledMidPrep).toEqual([]);
    expect(actions).toEqual(["prepare", "cleanup", "release"]);

    // Permanent setup failure: cleans up unfinished preparation, releases allocation, marks unavailable.
    actions.length = 0;
    const { dispatched: setupFailed } = yield* runAllocation({
      projection: parentProjection({
        projectId: null,
        task: { workspaceRequest: { locationId: sourceLocationId } },
      }),
      locations: {
        resolveDelegatedWorkspaceMetadata: () => Effect.succeed({ projectId: null }),
        prepareDelegatedWorkspace: () =>
          Effect.fail(new ConversationLocationError({ message: "Setup exited with code 1." })),
        cleanupDelegatedWorkspace: () =>
          Effect.sync(() => {
            actions.push("cleanup");
          }),
      },
      routing: {
        allocate: () =>
          Effect.succeed({
            allocationId: "alloc:2",
            modelFamily: "openai",
            selection: runSelection,
            reason: "selected",
          }),
        bind: () => Effect.void,
        releaseExecution: (_id: string, outcome?: string) =>
          Effect.sync(() => {
            actions.push(`release:${outcome ?? "cancelled"}`);
          }),
      },
    });
    expect(actions).toEqual(["cleanup", "release:startFailed"]);
    expect(setupFailed).toMatchObject([
      {
        type: "delegated_task.routing.update",
        state: "unavailable",
        reason: "Setup exited with code 1.",
      },
    ]);
  }),
);

// Catches a task whose only eligible models stay exhausted for days waiting
// silently instead of failing back to the parent, which alone can relax it.
it.effect("fails a delegated task back when no model frees up within 30 minutes", () =>
  Effect.gen(function* () {
    const now = yield* Clock.currentTimeMillis;
    const waitUntil = (minutes: number | null) =>
      runAllocation({
        projection: parentProjection({ projectId: ProjectId.make("project:parent") }),
        routing: {
          allocate: () =>
            Effect.fail(
              new ModelRoutingError({
                message: "Every eligible complex target is temporarily exhausted.",
                retryable: true,
                exhausted: true,
                availableAt:
                  minutes === null ? null : new Date(now + minutes * 60_000).toISOString(),
              }),
            ),
          releaseExecution: () => Effect.void,
        },
      });

    expect((yield* waitUntil(10)).dispatched).toMatchObject([{ state: "pending" }]);
    for (const minutes of [3 * 24 * 60, null]) {
      const { dispatched } = yield* waitUntil(minutes);
      expect(dispatched).toMatchObject([
        { type: "delegated_task.routing.update", state: "unavailable" },
      ]);
      expect((dispatched[0] as { reason: string }).reason).toMatch(
        minutes === null ? /known to free up/ : /frees up before/,
      );
    }
  }),
);
