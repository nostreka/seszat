import { ConversationLocationService } from "../conversationLocations/ConversationLocationService.ts";
import {
  storageBlockReason,
  AutomaticWorkAdmission,
} from "../maintenance/AutomaticWorkAdmission.ts";
import {
  CommandId,
  NodeId,
  ProjectId,
  RunId,
  ThreadId,
  type OrchestrationV2Command,
  type OrchestrationV2ThreadProjection,
} from "@seszat/contracts";
import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import { ConversationLocationStore } from "../conversationLocations/ConversationLocationStore.ts";
import { ProviderRegistry } from "../provider/ProviderRegistry.ts";
import { OrchestrationEffectExecutorV2 } from "./EffectWorker.ts";
import type { OrchestrationEffectV2 } from "./EffectOutbox.ts";
import { layer as modelRoutingEffectsLayer } from "./ModelRoutingEffects.ts";
import {
  type ModelRoutingRequirement,
  isModelRoutingWaiting,
  ModelRoutingError,
  ModelRoutingService,
} from "./ModelRoutingService.ts";
import { ProviderTurnStartServiceV2 } from "./ProviderTurnStartService.ts";
import { ThreadManagementService } from "./ThreadManagementService.ts";

const runSelection = { instanceId: "parent-instance", model: "parent-model" };
const parentThreadId = ThreadId.make("thread:routing-parent");
const taskId = NodeId.make("node:routing-task");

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

/** A parent owning one queued task, with whatever workspace the case needs. */
const parentProjection = (input: {
  readonly projectId: ProjectId | null;
  readonly task?: Record<string, unknown>;
}) =>
  ({
    thread: { id: parentThreadId, projectId: input.projectId },
    runs: [{ id: RunId.make("run:parent"), modelSelection: runSelection }],
    subagents: [
      {
        id: taskId,
        status: "pending",
        childThreadId: null,
        prompt: "Investigate",
        title: null,
        ...input.task,
      },
    ],
  }) as unknown as OrchestrationV2ThreadProjection;

/** Exercises routing without opening a provider session. */
const runAllocation = (input: {
  readonly effect?: OrchestrationEffectV2;
  readonly projection: OrchestrationV2ThreadProjection;
  readonly routing: Record<string, unknown>;
  readonly storageReason?: string;
}) =>
  Effect.gen(function* () {
    const dispatched: Array<OrchestrationV2Command> = [];
    const layer = modelRoutingEffectsLayer.pipe(
      Layer.provide(
        Layer.mergeAll(
          Layer.succeed(AutomaticWorkAdmission, {
            blockedReason: Effect.succeed(input.storageReason ?? null),
          }),
          Layer.mock(ConversationLocationService)({}),
          Layer.succeed(OrchestrationEffectExecutorV2, { execute: () => Effect.void }),
          Layer.mock(ThreadManagementService)({
            getThreadProjection: () => Effect.succeed(input.projection),
            dispatch: (command: OrchestrationV2Command) =>
              Effect.sync(() => {
                dispatched.push(command);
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
    return dispatched;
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
          runs: [{ id: runId, status: "starting", modelSelection: runSelection }],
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
    const dispatched = yield* runAllocation({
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
    const blocked = yield* runAllocation({ projection, routing: {}, storageReason: reason });
    expect(blocked).toMatchObject([
      { type: "delegated_task.routing.update", state: "pending", reason },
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
