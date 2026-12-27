import {
  ConversationLocationStore,
  layer as conversationLocationStoreLayer,
} from "../conversationLocations/ConversationLocationStore.ts";
import { makeSubagentChildThread } from "@seszat/provider-core/server/subagentProjection";
import type { NotificationRuns } from "@seszat/provider-core/server/notification";
import { sourceRecordingTestLayer } from "../testkit/SourceRecording.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as SourceControlProviderRegistry from "../sourceControl/SourceControlProviderRegistry.ts";
import * as McpProviderSessions from "@seszat/provider-core/server/McpProviderSessions";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  EventId,
  MessageId,
  type ModelSelection,
  NodeId,
  type OrchestrationV2Run,
  type OrchestrationV2ThreadProjection,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderThreadId,
  RunId,
  ThreadId,
  TurnItemId,
} from "@seszat/contracts";
import * as Queue from "effect/Queue";
import * as Deferred from "effect/Deferred";
import * as Ref from "effect/Ref";
import * as Schedule from "effect/Schedule";
import {
  type CapturedTurn,
  makeCapturingCodexAdapter,
} from "../../testkit/CapturingCodexAdapter.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import { scratchFolders } from "../peer/RemoteDelegation.testkit.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { HttpClient } from "effect/http";
import * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";
import * as Stream from "effect/Stream";

import * as CheckpointStore from "../checkpointing/CheckpointStore.ts";
import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as McpSessionRegistryTestkit from "../mcp/McpSessionRegistry.testkit.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProjectEnrichmentService from "../project/ProjectEnrichmentService.ts";
import * as ProjectService from "../project/ProjectService.ts";
import type { ProviderInstance } from "@seszat/provider-core/server/driver";
import * as ModelManifest from "../provider/ModelManifest.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as VcsDriverRegistry from "../vcs/VcsDriverRegistry.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import * as WorkspacePaths from "../workspace/WorkspacePaths.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as RuntimeLayer from "./runtimeLayer.ts";
import { ModelRoutingService } from "./ModelRoutingService.ts";
import * as ProviderTurnStartServiceTestkit from "../../testkit/ProviderTurnStartFixtures.ts";
import type * as ProviderAdapter from "@seszat/provider-core/server/ProviderAdapter";
import * as OrchestratorMcp from "../mcp/OrchestratorMcpService.ts";
import type { McpInvocationScope } from "../mcp/McpInvocationContext.ts";
import { RemoteDelegation } from "../peer/RemoteDelegation.ts";
import { ProviderRegistry } from "../provider/ProviderRegistry.ts";
import { ScheduledTaskService } from "../scheduledTasks/ScheduledTaskService.ts";
import { SecretRequests } from "../secrets/SecretRequests.ts";
import { GitVcsDriver } from "../vcs/GitVcsDriver.ts";
import { ThreadLaunchService } from "./ThreadLaunchService.ts";
import { ThreadManagementService } from "./ThreadManagementService.ts";
import * as ProviderContinuationRequests from "@seszat/provider-core/server/ProviderContinuationRequests";

const layerPlatformTest = Layer.merge(
  Layer.mergeAll(
    NodeServices.layer,
    NodeCrypto.layer,
    Layer.succeed(
      HttpClient.HttpClient,
      HttpClient.make(() => Effect.die("Unexpected HTTP request during local delegation")),
    ),
  ),
  Layer.mock(SourceControlProviderRegistry.SourceControlProviderRegistry)({
    resolveLink: () => Effect.die("unused title link"),
  }),
);

const layerServerConfig = ServerConfig.layerTest(process.cwd(), {
  prefix: "t3-orchestration-v2-delegated-completion-",
});

const modelSelection = {
  instanceId: ProviderInstanceId.make("codex"),
  model: "gpt-5.4",
} satisfies ModelSelection;

const layerVcsDriverRegistryTest = VcsDriverRegistry.layer.pipe(
  Layer.provide(VcsProcess.layer),
  Layer.provide(layerServerConfig),
  Layer.provide(layerPlatformTest),
);

const layerCheckpointStoreTest = CheckpointStore.layer.pipe(
  Layer.provide(layerVcsDriverRegistryTest),
);

const driver = ProviderDriverKind.make("codex");
const orchestrationAdapter = {
  instanceId: modelSelection.instanceId,
  driver,
  getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
  openSession: () => Effect.die("sessions are not used by delegated completion tests"),
} as ProviderAdapter.ProviderAdapter["Service"];
const providerInstance = {
  instanceId: modelSelection.instanceId,
  driverKind: driver,
  continuationIdentity: {
    driverKind: driver,
    continuationKey: "codex:test",
  },
  displayName: "Codex test",
  enabled: true,
  snapshot: { getSnapshot: Effect.succeed({}) } as unknown as ProviderInstance["snapshot"],
  orchestrationAdapter,
  textGeneration: {} as ProviderInstance["textGeneration"],
} satisfies ProviderInstance;

const layerTestProviderInstanceRegistry = Layer.merge(
  ModelManifest.layerTest,
  Layer.succeed(ProviderInstanceRegistry.ProviderInstanceRegistry, {
    getInstance: (instanceId) =>
      Effect.succeed(instanceId === providerInstance.instanceId ? providerInstance : undefined),
    listInstances: Effect.succeed([providerInstance]),
    listUnavailable: Effect.succeed([]),
    streamChanges: Stream.empty,
    subscribeChanges: Effect.never,
  }),
);

const layerTest = Layer.mergeAll(
  RuntimeLayer.layer.pipe(Layer.provide(Layer.mock(ModelRoutingService)({}))),
  RuntimeLayer.layerEventSink,
  ThreadCommandExecutor.layer,
  EffectOutbox.layer,
).pipe(
  Layer.provideMerge(RuntimeLayer.layerProjectService),
  Layer.provide(ThreadCommandExecutor.layer),
  Layer.provide(
    Layer.mock(WorkspacePaths.WorkspacePaths)({
      normalizeWorkspaceRoot: (workspaceRoot) => Effect.succeed(workspaceRoot),
    }),
  ),
  Layer.provide(Layer.merge(ProviderTurnStartServiceTestkit.layer, conversationLocationStoreLayer)),
  Layer.provide(
    Layer.succeed(ProjectEnrichmentService.ProjectEnrichmentService, {
      peek: () =>
        Effect.succeed({
          repositoryIdentity: null,
          faviconPath: null,
          repositoryIdentityResolved: false,
        }),
      request: () => Effect.void,
      readRepositoryIdentity: () => Effect.succeed(null),
      getAvailable: () =>
        Effect.succeed({
          repositoryIdentity: null,
          faviconPath: null,
          repositoryIdentityResolved: false,
        }),
      invalidate: () => Effect.void,
      refreshRepositoryIdentity: () => Effect.void,
      subscribeChanges: Effect.never,
    }),
  ),
  Layer.provide(McpSessionRegistryTestkit.layer),
  Layer.provide(sourceRecordingTestLayer),
  Layer.provideMerge(conversationLocationStoreLayer),
  Layer.provide(McpProviderSessions.layer),
  Layer.provide(SqlitePersistence.layerMemory),
  Layer.provide(layerCheckpointStoreTest),
  Layer.provide(ServerEnvironment.layerIdentity),
  Layer.provide(layerServerConfig),
  Layer.provide(ServerSettings.layerTest()),
  Layer.provide(layerTestProviderInstanceRegistry),
  Layer.provide(layerPlatformTest),
);

const seedParentWithTerminalTask = (input: {
  readonly threadId: ThreadId;
  readonly projectId: ProjectId;
  readonly runId: RunId;
  readonly rootNodeId: NodeId;
  readonly taskId: NodeId;
  readonly deliveryState: "pending" | "delivered" | "claimed" | "acknowledged" | "disposed";
  readonly completionWake?: "always" | "settled_only";
  readonly deliveryTaskIds?: ReadonlyArray<NodeId>;
  readonly parentRunStatus?: "running" | "completed" | "rolled_back";
  readonly siblingTasks?: ReadonlyArray<{
    readonly id: NodeId;
    readonly deliveryState: "delivered" | "claimed";
  }>;
  readonly now: DateTime.Utc;
}) =>
  Effect.gen(function* () {
    const projects = yield* ProjectService.ProjectService;
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const eventSink = yield* EventSink.EventSinkV2;
    const providerThreadId = ProviderThreadId.make(
      `provider-thread:${String(input.threadId).replace("thread:", "")}`,
    );

    yield* projects.create({
      commandId: CommandId.make(`command:seed-project:${input.threadId}`),
      projectId: input.projectId,
      title: "Delegated completion delivery",
      workspaceRoot: `/workspace/${input.projectId}`,
    });

    yield* orchestrator.dispatch({
      type: "thread.create",
      createdBy: "user",
      creationSource: "web",
      commandId: CommandId.make(`command:seed-create:${input.threadId}`),
      threadId: input.threadId,
      projectId: input.projectId,
      title: "Delegated completion delivery",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      workspaceRoot: "/workspace",
      worktreePath: null,
    });

    yield* eventSink.write({
      commandId: CommandId.make(`command:seed-projection:${input.threadId}`),
      events: [
        {
          id: EventId.make(`event:seed-provider-thread:${input.threadId}`),
          type: "provider-thread.updated",
          threadId: input.threadId,
          driver,
          providerInstanceId: modelSelection.instanceId,
          occurredAt: input.now,
          payload: {
            id: providerThreadId,
            driver,
            providerInstanceId: modelSelection.instanceId,
            providerSessionId: null,
            appThreadId: input.threadId,
            ownerNodeId: input.rootNodeId,
            nativeThreadRef: {
              driver,
              nativeId: `native:${input.threadId}`,
              strength: "strong",
            },
            nativeConversationHeadRef: null,
            status: "active",
            firstRunOrdinal: 1,
            lastRunOrdinal: 1,
            handoffIds: [],
            forkedFrom: null,
            createdAt: input.now,
            updatedAt: input.now,
          },
        },
        {
          id: EventId.make(`event:seed-run:${input.threadId}`),
          type: "run.updated",
          threadId: input.threadId,
          runId: input.runId,
          nodeId: input.rootNodeId,
          providerInstanceId: modelSelection.instanceId,
          occurredAt: input.now,
          payload: {
            id: input.runId,
            threadId: input.threadId,
            ordinal: 1,
            providerInstanceId: modelSelection.instanceId,
            modelSelection,
            providerThreadId,
            userMessageId: MessageId.make(`message:seed-user:${input.threadId}`),
            rootNodeId: input.rootNodeId,
            activeAttemptId: null,
            status: input.parentRunStatus ?? "running",
            requestedAt: input.now,
            startedAt: input.now,
            completedAt: (input.parentRunStatus ?? "running") === "running" ? null : input.now,
            checkpointId: null,
            contextHandoffId: null,
            delegatedCompletion: {
              disposition: "open",
              nextGeneration: 2,
              delivery:
                input.deliveryTaskIds === undefined
                  ? null
                  : {
                      generation: 1,
                      messageId: MessageId.make(`message:delegated-delivery:${input.threadId}`),
                      taskIds: input.deliveryTaskIds,
                    },
            },
          },
        },
        ...[
          { id: input.taskId, deliveryState: input.deliveryState },
          ...(input.siblingTasks ?? []),
        ].map((task) => ({
          id: EventId.make(`event:seed-task:${input.threadId}:${task.id}`),
          type: "subagent.updated" as const,
          threadId: input.threadId,
          runId: input.runId,
          nodeId: task.id,
          driver,
          providerInstanceId: modelSelection.instanceId,
          occurredAt: input.now,
          payload: {
            id: task.id,
            threadId: input.threadId,
            runId: input.runId,
            parentNodeId: input.rootNodeId,
            origin: "app_owned" as const,
            createdBy: "agent" as const,
            driver,
            providerInstanceId: modelSelection.instanceId,
            providerThreadId: null,
            childThreadId: null,
            nativeTaskRef: null,
            prompt: "Inspect the delivered ownership edge.",
            title: null,
            model: null,
            completionWake: input.completionWake ?? "settled_only",
            completionDelivery: {
              state: task.deliveryState,
              observedByRunId: task.deliveryState === "acknowledged" ? input.runId : null,
            },
            status: "completed" as const,
            result: "child finished",
            startedAt: input.now,
            completedAt: input.now,
            updatedAt: input.now,
          },
        })),
      ],
    });
  });

it.layer(layerTest)("delegated completion delivery repairs", (it) => {
  // Narrow close reads must still cancel the task card while leaving unrelated tasks alone.
  it.effect("closes only the requested child's collaboration", () =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const parent = {
        threadId: ThreadId.make("thread:close-parent"),
        projectId: ProjectId.make("project:close-parent"),
        runId: RunId.make("run:close-parent"),
        rootNodeId: NodeId.make("node:close-parent"),
        now: yield* DateTime.now,
      };
      const other = NodeId.make("node:other-task");
      yield* seedParentWithTerminalTask({
        ...parent,
        taskId: other,
        deliveryState: "acknowledged",
      });
      const child = yield* delegateChild({
        ...parent,
        name: "close-child",
        turnItem: true,
        status: "queued",
      });
      yield* orchestrator.dispatch({
        type: "delegated_task.close",
        commandId: CommandId.make("command:close-child"),
        parentThreadId: parent.threadId,
        taskId: child.task.id,
      });
      const result = yield* orchestrator.getThreadProjection(parent.threadId);
      assert.equal(
        (yield* orchestrator.getThreadProjection(child.childThreadId)).runs[0]?.status,
        "cancelled",
      );
      assert.isDefined(result.subagents.find((row) => row.id === child.task.id)?.closedAt);
      assert.isUndefined(result.subagents.find((row) => row.id === other)?.closedAt);
      assert.equal(
        result.turnItems.find((item) => item.nodeId === child.task.id)?.status,
        "cancelled",
      );
    }),
  );
});

const runEvent = (input: {
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly ordinal: number;
  readonly status: OrchestrationV2Run["status"];
  readonly now: DateTime.Utc;
  readonly providerThreadId?: ProviderThreadId;
  readonly userMessageId?: MessageId;
  readonly delegatedCompletion?: OrchestrationV2Run["delegatedCompletion"];
}) => ({
  id: EventId.make(`event:${input.runId}:${input.status}`),
  type: "run.updated" as const,
  threadId: input.threadId,
  runId: input.runId,
  providerInstanceId: modelSelection.instanceId,
  occurredAt: input.now,
  payload: {
    id: input.runId,
    threadId: input.threadId,
    ordinal: input.ordinal,
    providerInstanceId: modelSelection.instanceId,
    modelSelection,
    providerThreadId: input.providerThreadId ?? null,
    userMessageId: input.userMessageId ?? MessageId.make(`message:${input.runId}`),
    rootNodeId: null,
    activeAttemptId: null,
    status: input.status,
    requestedAt: input.now,
    startedAt: input.now,
    completedAt: input.status === "running" ? null : input.now,
    checkpointId: null,
    contextHandoffId: null,
    ...(input.delegatedCompletion === undefined
      ? {}
      : { delegatedCompletion: input.delegatedCompletion }),
  },
});

const parentProviderThreadId = (threadId: ThreadId) =>
  ProviderThreadId.make(`provider-thread:${String(threadId).replace("thread:", "")}`);

const subagentTurnItemEvent = (input: {
  readonly threadId: ThreadId;
  readonly runId: RunId;
  readonly taskId: NodeId;
  readonly childThreadId: ThreadId | null;
  readonly status: "running" | "completed";
  readonly now: DateTime.Utc;
}) => ({
  id: EventId.make(`event:${input.taskId}:turn-item:${input.status}`),
  type: "turn-item.updated" as const,
  threadId: input.threadId,
  runId: input.runId,
  nodeId: input.taskId,
  driver,
  occurredAt: input.now,
  payload: {
    id: TurnItemId.make(`turn-item:${input.taskId}`),
    threadId: input.threadId,
    runId: input.runId,
    nodeId: input.taskId,
    providerThreadId: parentProviderThreadId(input.threadId),
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    ordinal: 1,
    status: input.status,
    title: "Review the diff",
    startedAt: input.now,
    completedAt: input.status === "running" ? null : input.now,
    updatedAt: input.now,
    type: "subagent" as const,
    subagentId: input.taskId,
    origin: "app_owned" as const,
    driver,
    providerInstanceId: modelSelection.instanceId,
    childThreadId: input.childThreadId,
    prompt: "Review the diff.",
    result: input.status === "running" ? null : "child finished",
  },
});

// A delegated child with a running task on the parent and a run of its own.
const delegateChild = (input: {
  readonly threadId: ThreadId;
  readonly projectId: ProjectId;
  readonly runId: RunId;
  readonly rootNodeId: NodeId;
  readonly name: string;
  readonly turnItem?: boolean;
  readonly status?: "queued" | "running";
  readonly now: DateTime.Utc;
}) =>
  Effect.gen(function* () {
    const sink = yield* EventSink.EventSinkV2;
    const taskId = NodeId.make(`node:${input.name}`);
    const childThreadId = ThreadId.make(`thread:${input.name}`);
    const run = runEvent({
      threadId: childThreadId,
      runId: RunId.make(`run:${input.name}`),
      ordinal: 1,
      status: input.status ?? "running",
      now: input.now,
    });
    yield* sink.write({
      events: [
        {
          id: EventId.make(`event:${input.name}:thread`),
          type: "thread.created",
          threadId: childThreadId,
          occurredAt: input.now,
          payload: {
            createdBy: "agent",
            creationSource: "server",
            id: childThreadId,
            projectId: input.projectId,
            title: input.name,
            providerInstanceId: modelSelection.instanceId,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            workspaceRoot: null,
            worktreePath: null,
            activeProviderThreadId: null,
            lineage: {
              parentThreadId: input.threadId,
              relationshipToParent: "subagent",
              rootThreadId: input.threadId,
            },
            forkedFrom: { type: "node", nodeId: taskId },
            createdAt: input.now,
            updatedAt: input.now,
            archivedAt: null,
            settledOverride: null,
            settledAt: null,
            lastVisitedAt: null,
            deletedAt: null,
          },
        },
        {
          id: EventId.make(`event:${input.name}:task`),
          type: "subagent.updated",
          threadId: input.threadId,
          runId: input.runId,
          nodeId: taskId,
          driver,
          providerInstanceId: modelSelection.instanceId,
          occurredAt: input.now,
          payload: {
            id: taskId,
            threadId: input.threadId,
            runId: input.runId,
            parentNodeId: input.rootNodeId,
            origin: "app_owned",
            createdBy: "agent",
            driver,
            providerInstanceId: modelSelection.instanceId,
            providerThreadId: null,
            childThreadId,
            nativeTaskRef: null,
            prompt: `Run ${input.name}.`,
            title: null,
            model: null,
            completionWake: "always",
            status: "running",
            result: null,
            startedAt: input.now,
            completedAt: null,
            updatedAt: input.now,
          },
        },
        ...(input.turnItem === true
          ? [
              subagentTurnItemEvent({
                threadId: input.threadId,
                runId: input.runId,
                taskId,
                childThreadId,
                status: "running",
                now: input.now,
              }),
            ]
          : []),
        run,
      ],
    });
    return { task: { id: taskId }, childThreadId, run: run.payload };
  });

it.layer(Layer.merge(layerTest, ProviderContinuationRequests.layer))(
  "subagent follow-ups",
  (it) => {
    it.effect("re-offers a completion steered into a run that ended before accepting it", () =>
      Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const sink = yield* EventSink.EventSinkV2;
        const requests = yield* ProviderContinuationRequests.ProviderContinuationRequests;
        const now = yield* DateTime.now;
        const steerIntoFailedRun = (name: string, accepted: boolean) =>
          Effect.gen(function* () {
            const threadId = ThreadId.make(`thread:${name}`);
            const runId = RunId.make(`run:${name}`);
            const taskId = NodeId.make(`node:${name}-task`);
            const messageId = MessageId.make(`message:delegated-delivery:${threadId}`);
            yield* seedParentWithTerminalTask({
              threadId,
              projectId: ProjectId.make(`project:${name}`),
              runId,
              rootNodeId: NodeId.make(`node:${name}-root`),
              taskId,
              deliveryState: "claimed",
              completionWake: "always",
              deliveryTaskIds: [taskId],
              now,
            });
            yield* sink.write({
              events: [
                {
                  id: EventId.make(`event:${name}:steer`),
                  type: "message.updated",
                  threadId,
                  runId,
                  occurredAt: now,
                  payload: {
                    id: messageId,
                    threadId,
                    runId,
                    nodeId: NodeId.make(`node:${name}-root`),
                    role: "user",
                    text: `Delegated task ${taskId} reached a terminal state.`,
                    attachments: [],
                    streaming: false,
                    createdBy: "agent",
                    creationSource: "server",
                    createdAt: now,
                    updatedAt: now,
                    delegatedCompletion: { parentRunId: runId, generation: 1, taskIds: [taskId] },
                  },
                },
              ],
            });
            if (accepted) {
              yield* orchestrator.dispatch({
                type: "notification.delivery.accept",
                commandId: CommandId.make(`command:${name}:accept`),
                threadId,
                messageId,
              });
            }
            const steered = (yield* orchestrator.getThreadProjection(threadId)).runs[0]!;
            yield* sink.write({
              events: [
                {
                  ...runEvent({ threadId, runId, ordinal: 1, status: "failed", now }),
                  payload: { ...steered, status: "failed", completedAt: now },
                },
              ],
            });
            return { threadId, runId, taskId, messageId };
          });
        // Terminal runs are handled in commit order, so the accepted steer settles first.
        const accepted = yield* steerIntoFailedRun("steer-accepted", true);
        const lost = yield* steerIntoFailedRun("steer-lost", false);

        let wake = yield* requests.take;
        while (wake.threadId !== accepted.threadId && wake.threadId !== lost.threadId) {
          wake = yield* requests.take;
        }
        assert.equal(wake.threadId, lost.threadId);
        assert.deepEqual(wake.delegatedCompletion, {
          parentRunId: lost.runId,
          generation: 1,
          messageId: lost.messageId,
        });
        yield* orchestrator.dispatch({
          type: "message.dispatch",
          createdBy: "agent",
          creationSource: "server",
          commandId: CommandId.make("command:steer-lost:redeliver"),
          threadId: lost.threadId,
          messageId: lost.messageId,
          text: "Child finished",
          attachments: [],
          delegatedCompletion: { parentRunId: lost.runId, generation: 1, taskIds: [lost.taskId] },
          dispatchMode: { type: "queue_after_active" },
        });
        const redelivered = yield* orchestrator.getThreadProjection(lost.threadId);
        const deliveryRun = redelivered.runs.find((run) => run.userMessageId === lost.messageId);
        assert.isDefined(deliveryRun);
        assert.notEqual(deliveryRun?.id, lost.runId);
        assert.equal(
          redelivered.messages.find((message) => message.id === lost.messageId)?.runId,
          deliveryRun?.id,
        );
      }),
    );
  },
);

it.layer(layerTest)("location changes", (it) => {
  // Catches settling a delegated follow-up before the run that received new locations finishes.
  it.effect("keeps a follow-up owned while refreshing its live location context", () =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const sink = yield* EventSink.EventSinkV2;
      const locations = yield* ConversationLocationStore;
      const now = yield* DateTime.now;
      const parentId = ThreadId.make("thread:location-continuation-parent");
      const childId = ThreadId.make("thread:location-continuation-child");
      const parentRunId = RunId.make("run:location-continuation-parent");
      const taskId = NodeId.make("node:location-continuation-task");
      const sourceRunId = RunId.make("run:location-continuation-source");
      yield* seedParentWithTerminalTask({
        threadId: parentId,
        projectId: ProjectId.make("project:location-continuation"),
        runId: parentRunId,
        rootNodeId: NodeId.make("node:location-continuation-parent-root"),
        taskId,
        deliveryState: "delivered",
        completionWake: "always",
        now,
      });
      const parent = yield* orchestrator.getThreadProjection(parentId);
      // The follow-up is still running on this provider thread.
      const childProviderThread = {
        ...parent.providerThreads[0]!,
        id: ProviderThreadId.make("provider-thread:location-continuation-child"),
        appThreadId: childId,
        ownerNodeId: null,
        nativeThreadRef: {
          driver,
          nativeId: "native:location-continuation-child",
          strength: "strong" as const,
        },
      };
      const child = makeSubagentChildThread({
        parentThread: parent.thread,
        childThreadId: childId,
        parentNodeId: taskId,
        activeProviderThreadId: childProviderThread.id,
        providerInstanceId: modelSelection.instanceId,
        modelSelection,
        title: "Location child",
        now,
        createdBy: "agent",
        creationSource: "mcp",
      });
      const { completionDelivery: _delivery, ...task } = parent.subagents[0]!;
      // A follow-up run of the task, running when the context change arrives.
      const sourceRun = {
        ...parent.runs[0]!,
        id: sourceRunId,
        threadId: childId,
        rootNodeId: null,
        providerThreadId: childProviderThread.id,
        delegatedTaskId: taskId,
        status: "running" as const,
        completedAt: null,
      };
      yield* sink.write({
        commandId: CommandId.make("command:runtime-reconcile:location-continuation-seed"),
        events: [
          {
            id: EventId.make("location-continuation-child-created"),
            type: "thread.created",
            threadId: childId,
            occurredAt: now,
            payload: child,
          },
          {
            id: EventId.make("location-continuation-child-provider-thread"),
            type: "provider-thread.updated",
            threadId: childId,
            driver,
            providerInstanceId: modelSelection.instanceId,
            occurredAt: now,
            payload: childProviderThread,
          },
          {
            id: EventId.make("location-continuation-task-running"),
            type: "subagent.updated",
            threadId: parentId,
            occurredAt: now,
            payload: {
              ...task,
              childThreadId: childId,
              status: "running",
              result: null,
              completedAt: null,
            },
          },
          {
            id: EventId.make("location-continuation-source-running"),
            type: "run.updated",
            threadId: childId,
            runId: sourceRunId,
            occurredAt: now,
            payload: sourceRun,
          },
        ],
      });
      const binding = { threadId: childId, runId: sourceRunId, revision: 1 };
      yield* locations.publish({
        attachments: [],
        snapshot: {
          threadId: childId,
          revision: binding.revision,
          createdAt: DateTime.formatIso(now),
          executionCwd: "/workspace/scratch",
          locations: [],
        },
      });
      yield* locations.bindRun(binding);
      yield* orchestrator.recoverDelegatedTasks;
      const updated = yield* orchestrator.getThreadProjection(childId);
      assert.equal(updated.runs.length, 1);
      assert.equal(updated.runs[0]?.delegatedTaskId, taskId);
      assert.equal(updated.runs[0]?.status, "running");
      assert.equal((yield* locations.forRun(childId, sourceRunId))?.revision, 1);
      const held = yield* orchestrator.getThreadProjection(parentId);
      assert.notEqual(held.subagents[0]!.status, "interrupted");
      assert.isNull(held.subagents[0]!.result);

      yield* sink.write({
        commandId: CommandId.make("command:runtime-reconcile:location-continuation-finished"),
        events: [
          {
            id: EventId.make("location-continuation-finished"),
            type: "run.updated",
            threadId: childId,
            runId: sourceRunId,
            occurredAt: now,
            payload: { ...sourceRun, status: "completed", startedAt: now, completedAt: now },
          },
        ],
      });
      yield* orchestrator.recoverDelegatedTasks;
      const settled = yield* orchestrator.getThreadProjection(parentId);
      assert.equal(settled.subagents[0]!.status, "completed");
      assert.include(settled.runs[0]!.delegatedCompletion?.delivery?.taskIds ?? [], taskId);
    }),
  );

  const taskMcpDeps = Layer.mergeAll(
    NodeCrypto.layer,
    ServerSettings.layerTest(),
    Layer.mock(RemoteDelegation)({}),
    Layer.mock(ProviderRegistry)({}),
    Layer.mock(ScheduledTaskService)({}),
    Layer.mock(SecretRequests)({}),
    Layer.mock(GitVcsDriver)({}),
    Layer.mock(ThreadLaunchService)({}),
    Layer.mock(ProviderAdapterRegistry.ProviderAdapterRegistryV2)({}),
  );

  const makeParentScope = (threadId: ThreadId): McpInvocationScope => ({
    thread: {
      threadId,
      providerSessionId: "parent",
      providerInstanceId: modelSelection.instanceId,
    },
    client: undefined,
    environmentId: EnvironmentId.make("local"),
    requestNamespace: "parent",
    capabilities: new Set(["orchestration"]),
    issuedAt: 1,
  });

  const seedCompletedLocalChild = (input: {
    readonly parentId: ThreadId;
    readonly childId: ThreadId;
    readonly taskId: NodeId;
    readonly childRunId: RunId;
    readonly summary: string;
    readonly now: DateTime.Utc;
  }) =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const sink = yield* EventSink.EventSinkV2;
      const parent = yield* orchestrator.getThreadProjection(input.parentId);
      const childProviderThread = {
        ...parent.providerThreads[0]!,
        id: ProviderThreadId.make(`provider-thread:${input.childId}`),
        appThreadId: input.childId,
        ownerNodeId: null,
        nativeThreadRef: {
          driver,
          nativeId: `native:${input.childId}`,
          strength: "strong" as const,
        },
      };
      const child = makeSubagentChildThread({
        parentThread: parent.thread,
        childThreadId: input.childId,
        parentNodeId: input.taskId,
        activeProviderThreadId: childProviderThread.id,
        providerInstanceId: modelSelection.instanceId,
        modelSelection,
        title: "Completed child",
        now: input.now,
        createdBy: "agent",
        creationSource: "mcp",
      });
      const task = parent.subagents.find((candidate) => candidate.id === input.taskId)!;
      const childRun = {
        ...parent.runs[0]!,
        id: input.childRunId,
        threadId: input.childId,
        rootNodeId: null,
        providerThreadId: childProviderThread.id,
        delegatedTaskId: input.taskId,
        status: "completed" as const,
        completedAt: input.now,
      };
      const assistantMessageId = MessageId.make(`message:${input.childId}:assistant`);
      yield* sink.write({
        commandId: CommandId.make(`command:seed-completed-child:${input.childId}`),
        events: [
          {
            id: EventId.make(`event:${input.childId}:thread`),
            type: "thread.created",
            threadId: input.childId,
            occurredAt: input.now,
            payload: child,
          },
          {
            id: EventId.make(`event:${input.childId}:provider-thread`),
            type: "provider-thread.updated",
            threadId: input.childId,
            driver,
            providerInstanceId: modelSelection.instanceId,
            occurredAt: input.now,
            payload: childProviderThread,
          },
          {
            id: EventId.make(`event:${input.childId}:run`),
            type: "run.updated",
            threadId: input.childId,
            runId: input.childRunId,
            occurredAt: input.now,
            payload: childRun,
          },
          {
            id: EventId.make(`event:${input.childId}:assistant-message`),
            type: "message.updated",
            threadId: input.childId,
            runId: input.childRunId,
            providerInstanceId: modelSelection.instanceId,
            occurredAt: input.now,
            payload: {
              id: assistantMessageId,
              threadId: input.childId,
              runId: input.childRunId,
              nodeId: null,
              role: "assistant",
              streaming: false,
              createdBy: "agent",
              creationSource: "provider",
              text: input.summary,
              attachments: [],
              createdAt: input.now,
              updatedAt: input.now,
            },
          },
          {
            id: EventId.make(`event:${input.childId}:assistant-turn-item`),
            type: "turn-item.updated",
            threadId: input.childId,
            runId: input.childRunId,
            providerInstanceId: modelSelection.instanceId,
            occurredAt: input.now,
            payload: {
              id: TurnItemId.make(`turn-item:${input.childId}:assistant`),
              threadId: input.childId,
              runId: input.childRunId,
              nodeId: null,
              providerThreadId: childProviderThread.id,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: 1,
              status: "completed",
              title: null,
              startedAt: input.now,
              completedAt: input.now,
              updatedAt: input.now,
              type: "assistant_message",
              messageId: assistantMessageId,
              text: input.summary,
              streaming: false,
            },
          },
          {
            id: EventId.make(`event:${input.parentId}:task-link:${input.taskId}`),
            type: "subagent.updated",
            threadId: input.parentId,
            runId: task.runId ?? undefined,
            nodeId: input.taskId,
            driver,
            providerInstanceId: modelSelection.instanceId,
            occurredAt: input.now,
            payload: {
              ...task,
              childThreadId: input.childId,
              result: input.summary,
            },
          },
        ],
      });
    });

  // Covers task_status and seszat_thread_read acknowledging completed children after a parent location change and run transition.
  it.effect(
    "acknowledges a completed child after a parent location change and run transition",
    () =>
      Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const sink = yield* EventSink.EventSinkV2;
        const locations = yield* ConversationLocationStore;
        const mcp = yield* OrchestratorMcp.OrchestratorMcpService;
        const now = yield* DateTime.now;
        const parentId = ThreadId.make("thread:ack-after-location-parent");
        const childId = ThreadId.make("thread:ack-after-location-child");
        const readChildId = ThreadId.make("thread:ack-after-location-read-child");
        const parentRun1Id = RunId.make("run:ack-after-location-parent-1");
        const parentRun2Id = RunId.make("run:ack-after-location-parent-2");
        const taskId = NodeId.make("node:ack-after-location-task");
        const readTaskId = NodeId.make("node:ack-after-location-read-task");
        const childRunId = RunId.make("run:ack-after-location-child-1");
        const readChildRunId = RunId.make("run:ack-after-location-read-child-1");

        yield* seedParentWithTerminalTask({
          threadId: parentId,
          projectId: ProjectId.make("project:ack-after-location"),
          runId: parentRun1Id,
          rootNodeId: NodeId.make("node:ack-after-location-parent-root"),
          taskId,
          deliveryState: "delivered",
          deliveryTaskIds: [taskId, readTaskId],
          siblingTasks: [{ id: readTaskId, deliveryState: "delivered" }],
          parentRunStatus: "completed",
          now,
        });
        yield* seedCompletedLocalChild({
          parentId,
          childId,
          taskId,
          childRunId,
          summary: "child finished after location change",
          now,
        });
        yield* seedCompletedLocalChild({
          parentId,
          childId: readChildId,
          taskId: readTaskId,
          childRunId: readChildRunId,
          summary: "second child finished after location change",
          now,
        });

        // Parent changes attached locations and transitions to a subsequent active run (e.g. wake/follow-up turn).
        yield* locations.publish({
          attachments: [],
          snapshot: {
            threadId: parentId,
            revision: 1,
            createdAt: DateTime.formatIso(now),
            executionCwd: "/workspace/initial",
            locations: [],
          },
        });
        yield* locations.bindRun({ threadId: parentId, runId: parentRun1Id, revision: 1 });
        yield* locations.publish({
          attachments: [],
          snapshot: {
            threadId: parentId,
            revision: 2,
            createdAt: DateTime.formatIso(now),
            executionCwd: "/workspace/updated",
            locations: [],
          },
        });
        yield* sink.write({
          commandId: CommandId.make("command:ack-after-location-parent-run-2"),
          events: [
            runEvent({
              threadId: parentId,
              runId: parentRun2Id,
              ordinal: 2,
              status: "running",
              now,
            }),
          ],
        });
        yield* locations.bindRun({ threadId: parentId, runId: parentRun2Id, revision: 2 });

        const parentScope = makeParentScope(parentId);
        const firstStatus = yield* mcp.taskStatus(parentScope, taskId);
        assert.equal(firstStatus.status, "completed");
        assert.equal(firstStatus.closed, false);
        assert.equal(firstStatus.summary, "child finished after location change");

        const afterFirst = yield* orchestrator.getThreadProjection(parentId);
        assert.deepEqual(
          afterFirst.subagents.find((task) => task.id === taskId)?.completionDelivery,
          {
            state: "acknowledged",
            observedByRunId: parentRun2Id,
          },
        );

        // Repeated task_status remains idempotent and keeps returning the result.
        const secondStatus = yield* mcp.taskStatus(parentScope, taskId);
        assert.equal(secondStatus.summary, "child finished after location change");

        // seszat_thread_read as the first acknowledger after a location change and run transition.
        const read = yield* mcp.readThread(parentScope, {
          threadId: readChildId,
          view: "messages",
        });
        assert.include(
          read.items.map((item) => item.text),
          "second child finished after location change",
        );
        const afterRead = yield* orchestrator.getThreadProjection(parentId);
        assert.deepEqual(
          afterRead.subagents.find((task) => task.id === readTaskId)?.completionDelivery,
          {
            state: "acknowledged",
            observedByRunId: parentRun2Id,
          },
        );
      }).pipe(Effect.provide(OrchestratorMcp.layer.pipe(Layer.provide(taskMcpDeps)))),
  );

  // Catches a transient completion-delivery.acknowledge failure hiding an already-stored result.
  it.effect(
    "preserves stored task results and delivery state when acknowledgement dispatch fails transiently",
    () =>
      Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const sink = yield* EventSink.EventSinkV2;
        const baseThreadManagement = yield* ThreadManagementService;
        const failAck = yield* Ref.make(true);
        const ackAttempts = yield* Ref.make(0);

        const flakyThreadManagementLayer = Layer.succeed(ThreadManagementService, {
          ...baseThreadManagement,
          dispatch: (command) =>
            Effect.gen(function* () {
              if (command.type === "delegated_task.completion-delivery.acknowledge") {
                yield* Ref.update(ackAttempts, (count) => count + 1);
                if (yield* Ref.get(failAck)) {
                  return yield* new Orchestrator.OrchestratorDispatchError({
                    commandId: command.commandId,
                    commandType: command.type,
                    cause: "Simulated transient acknowledgement failure",
                  });
                }
              }
              return yield* baseThreadManagement.dispatch(command);
            }),
        });

        const mcpLayer = OrchestratorMcp.layer.pipe(
          Layer.provide(Layer.merge(flakyThreadManagementLayer, taskMcpDeps)),
        );

        const now = yield* DateTime.now;
        const parentId = ThreadId.make("thread:flaky-ack-parent");
        const childId = ThreadId.make("thread:flaky-ack-child");
        const parentRun1Id = RunId.make("run:flaky-ack-parent-1");
        const parentRun2Id = RunId.make("run:flaky-ack-parent-2");
        const localTaskId = NodeId.make("node:flaky-ack-local-task");
        const remoteTaskId = NodeId.make("node:flaky-ack-remote-task");
        const childRunId = RunId.make("run:flaky-ack-child-1");

        yield* seedParentWithTerminalTask({
          threadId: parentId,
          projectId: ProjectId.make("project:flaky-ack"),
          runId: parentRun1Id,
          rootNodeId: NodeId.make("node:flaky-ack-parent-root"),
          taskId: localTaskId,
          deliveryState: "delivered",
          deliveryTaskIds: [localTaskId, remoteTaskId],
          parentRunStatus: "completed",
          now,
        });
        yield* seedCompletedLocalChild({
          parentId,
          childId,
          taskId: localTaskId,
          childRunId,
          summary: "local child finished",
          now,
        });
        const parentBefore = yield* orchestrator.getThreadProjection(parentId);
        const baseTask = parentBefore.subagents[0]!;
        yield* sink.write({
          commandId: CommandId.make("command:flaky-ack-seed-remote-and-run2"),
          events: [
            runEvent({
              threadId: parentId,
              runId: parentRun2Id,
              ordinal: 2,
              status: "running",
              now,
            }),
            {
              id: EventId.make("event:flaky-ack-remote-task"),
              type: "subagent.updated",
              threadId: parentId,
              runId: parentRun1Id,
              nodeId: remoteTaskId,
              driver,
              providerInstanceId: modelSelection.instanceId,
              occurredAt: now,
              payload: {
                ...baseTask,
                id: remoteTaskId,
                childThreadId: null,
                remoteChild: {
                  environmentId: EnvironmentId.make("peer:remote"),
                  threadId: ThreadId.make("thread:remote-child"),
                  label: "Remote",
                  runId: RunId.make("run:remote-child-1"),
                  title: "Remote child",
                },
                completionDelivery: { state: "delivered", observedByRunId: null },
                status: "completed",
                result: "remote child finished",
              },
            },
          ],
        });

        const parentScope = makeParentScope(parentId);
        yield* Effect.gen(function* () {
          const mcp = yield* OrchestratorMcp.OrchestratorMcpService;

          const localStatus = yield* mcp.taskStatus(parentScope, localTaskId);
          assert.equal(localStatus.status, "completed");
          assert.equal(localStatus.closed, false);
          assert.equal(localStatus.summary, "local child finished");

          const threadRead = yield* mcp.readThread(parentScope, {
            threadId: childId,
            view: "messages",
          });
          assert.include(
            threadRead.items.map((item) => item.text),
            "local child finished",
          );

          const remoteStatus = yield* mcp.taskStatus(parentScope, remoteTaskId);
          assert.equal(remoteStatus.status, "completed");
          assert.equal(remoteStatus.closed, false);
          assert.equal(remoteStatus.summary, "remote child finished");

          assert.equal(yield* Ref.get(ackAttempts), 3);

          // Delivery identity stays intact while acknowledgement failed.
          const duringFailure = yield* orchestrator.getThreadProjection(parentId);
          assert.deepEqual(
            duringFailure.subagents.find((task) => task.id === localTaskId)?.completionDelivery,
            { state: "delivered", observedByRunId: null },
          );
          assert.deepEqual(
            duringFailure.subagents.find((task) => task.id === remoteTaskId)?.completionDelivery,
            { state: "delivered", observedByRunId: null },
          );

          // Once the transient failure clears, the next read acknowledges normally.
          yield* Ref.set(failAck, false);
          const recovered = yield* mcp.taskStatus(parentScope, localTaskId);
          assert.equal(recovered.summary, "local child finished");

          const afterRecovery = yield* orchestrator.getThreadProjection(parentId);
          assert.deepEqual(
            afterRecovery.subagents.find((task) => task.id === localTaskId)?.completionDelivery,
            { state: "acknowledged", observedByRunId: parentRun2Id },
          );
        }).pipe(Effect.provide(mcpLayer));
      }),
  );
});

// The fake can finish a turn before the orchestration worker subscribes to its live events.
function makeBufferedAdapter(
  ...args: Parameters<typeof makeCapturingCodexAdapter>
): ProviderAdapter.ProviderAdapter["Service"] {
  const base = makeCapturingCodexAdapter(...args);
  return {
    ...base,
    openSession: (input) =>
      Effect.gen(function* () {
        const session = yield* base.openSession(input);
        const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
        yield* session.events.pipe(
          Stream.runForEach((e) => Queue.offer(events, e)),
          Effect.forkScoped({ startImmediately: true }),
        );
        return { ...session, events: Stream.fromQueue(events) };
      }),
  };
}

// A child's reports and completion used to queue when the host withheld the owner's library.
it.live.each(["isolated", "shared", "linked", "restart", "mixed"] as const)(
  "keeps the delegating sender on reports and completions in %s threads",
  (kind) =>
    Effect.gen(function* () {
      const turns = yield* Ref.make<ReadonlyArray<CapturedTurn>>([]);
      const finish = yield* Deferred.make<void>();
      let started = 0;
      const adapter = makeBufferedAdapter(turns, {
        response: "Done",
        modelSelection,
        holdTurn: Effect.suspend(() =>
          ++started === 2 || (kind === "mixed" && started === 3)
            ? Deferred.await(finish)
            : Effect.never,
        ),
      });
      yield* Effect.gen(function* () {
        const o = yield* Orchestrator.OrchestratorV2;
        const threadId = ThreadId.make("parent");
        const context =
          kind === "isolated"
            ? { version: 1 as const, records: [], excludePersonalGuidance: true as const }
            : undefined;
        const send = (id: string, senderThreadId?: ThreadId) =>
          o.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(id),
            threadId,
            messageId: MessageId.make(id),
            text: id,
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            deliveryIntent: kind === "restart" && id === "owner correction" ? "restart" : "auto",
            ...(senderThreadId
              ? { createdBy: "agent", creationSource: "mcp", senderThreadId }
              : (kind === "linked" || kind === "restart") && id === "start"
                ? {
                    createdBy: "agent",
                    creationSource: "mcp",
                    context: { version: 1, records: [], senderLinkId: "peer" },
                  }
                : { createdBy: "user", creationSource: "web", context }),
          });
        const wait = (id: ThreadId, ready: (p: OrchestrationV2ThreadProjection) => boolean) =>
          o.getThreadProjection(id).pipe(
            Effect.flatMap((p) =>
              ready(p)
                ? Effect.succeed(p)
                : Effect.fail(
                    `waiting for ${id} (${p.runs[0]?.status}, ${p.providerTurns[0]?.status}, ${p.subagents[0]?.status})`,
                  ),
            ),
            Effect.retry({ times: 200, schedule: Schedule.spaced("25 millis") }),
          );
        const live = (id: ThreadId) =>
          wait(id, (p) => p.providerTurns.some((t) => t.status === "running"));
        yield* o.dispatch({
          type: "thread.create",
          commandId: CommandId.make("create"),
          threadId,
          createdBy: "user",
          creationSource: "web",
          projectId: null,
          title: "Parent",
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          workspaceRoot: null,
          worktreePath: null,
        });
        if (kind === "shared")
          yield* o.dispatch({
            type: "thread.share",
            commandId: CommandId.make("share"),
            threadId,
            subject: "bob",
          });
        yield* send("start");
        const run = (yield* live(threadId)).runs[0]!;
        yield* o.dispatch({
          type: "delegated_task.request",
          createdBy: "agent",
          creationSource: "mcp",
          commandId: CommandId.make("delegate"),
          parentThreadId: threadId,
          parentRunId: run.id,
          parentNodeId: run.rootNodeId!,
          task: "Child",
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          completionWake: "always",
        });
        const child = (yield* o.getThreadProjection(threadId)).subagents[0]!.childThreadId!;
        yield* live(child);
        yield* send("owner correction");
        // An owner restart replaces the trigger under the same run ID, but not the child's sender.
        if (kind === "restart")
          yield* wait(
            threadId,
            (p) =>
              p.runs[0]?.userMessageId === "owner correction" &&
              p.providerTurns.some(
                (t) => t.status === "running" && t.runAttemptId === p.runs[0]?.activeAttemptId,
              ),
          );
        yield* send("report", child);
        // A queued follow-up from a link used to deliver the combined result as the owner.
        if (kind === "mixed")
          yield* o.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("follow-up"),
            threadId: child,
            messageId: MessageId.make("follow-up"),
            text: "Follow up",
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: "agent",
            creationSource: "mcp",
            context: { version: 1, records: [], senderLinkId: "peer" },
          });
        yield* Deferred.succeed(finish, undefined);
        const result = yield* wait(threadId, (p) => p.messages.some((m) => m.delegatedCompletion));
        const completion = result.messages.find((m) => m.delegatedCompletion)!;
        assert.equal(result.messages.find((m) => m.id === "owner correction")?.runId, run.id);
        if (kind === "mixed") {
          assert.notEqual(completion.runId, run.id);
          assert.equal(completion.context?.sourceSender, "unknown");
          assert.isTrue(completion.context?.excludePersonalGuidance);
          return;
        }
        for (const message of [result.messages.find((m) => m.id === "report")!, completion]) {
          assert.equal(message.runId === run.id, kind !== "restart");
          if (kind === "isolated") assert.isTrue(message.context?.excludePersonalGuidance);
        }
        // Either attempt may have started late work, with or without the run named.
        if (kind === "restart")
          for (const runs of [{ sourceRunId: run.id }, {}]) {
            const messageId = MessageId.make(`late-${Object.keys(runs).length}`);
            yield* o.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make(messageId),
              threadId,
              messageId,
              text: "Command finished",
              notification: {
                source: { kind: "command" },
                outcome: "completed",
                summary: "Command finished",
                ...runs,
              },
              attachments: [],
              dispatchMode: { type: "queue_after_active" },
              createdBy: "agent",
              creationSource: "server",
            });
            const { messages } = yield* wait(threadId, (p) =>
              p.messages.some((m) => m.id === messageId),
            );
            assert.equal(
              messages.find((m) => m.id === messageId)?.context?.sourceSender,
              "unknown",
            );
          }
      }).pipe(
        Effect.provide(
          ProviderReplayHarness.layerWithRegistry(
            { name: "delegated-sender" },
            ProviderAdapterRegistry.layerFromAdapters([adapter]),
            { managedFolders: scratchFolders, runContinuationWorker: true },
          ),
        ),
      );
    }).pipe(Effect.scoped),
  20000,
);

it.live("a late notification acts for the sender of the run that started its work", () =>
  Effect.gen(function* () {
    const turns = yield* Ref.make<ReadonlyArray<CapturedTurn>>([]);
    const adapter = makeBufferedAdapter(turns, { response: "Done", modelSelection });
    yield* Effect.gen(function* () {
      const o = yield* Orchestrator.OrchestratorV2;
      const settled = (id: ThreadId, messageId: string) =>
        o.getThreadProjection(id).pipe(
          Effect.flatMap((p) => {
            const run = p.runs.find((candidate) => candidate.userMessageId === messageId);
            return run?.status === "completed"
              ? Effect.succeed({ run, message: p.messages.find((m) => m.id === messageId)! })
              : Effect.fail(`waiting for ${messageId} (${run?.status})`);
          }),
          Effect.retry({ times: 200, schedule: Schedule.spaced("25 millis") }),
        );
      const create = (id: string) =>
        o
          .dispatch({
            type: "thread.create",
            commandId: CommandId.make(`create-${id}`),
            threadId: ThreadId.make(id),
            createdBy: "user",
            creationSource: "web",
            projectId: null,
            title: id,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            workspaceRoot: null,
            worktreePath: null,
          })
          .pipe(Effect.as(ThreadId.make(id)));
      const send = (threadId: ThreadId, id: string, from: "owner" | "link") =>
        o
          .dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(id),
            threadId,
            messageId: MessageId.make(id),
            text: id,
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            ...(from === "owner"
              ? { createdBy: "user", creationSource: "web" }
              : {
                  createdBy: "agent",
                  creationSource: "mcp",
                  context: { version: 1, records: [], senderLinkId: "peer" },
                }),
          })
          .pipe(Effect.andThen(settled(threadId, id)));
      const wake = (threadId: ThreadId, id: string, runs: NotificationRuns) =>
        o
          .dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(id),
            threadId,
            messageId: MessageId.make(id),
            text: "Command finished",
            notification: {
              source: { kind: "command" },
              outcome: "completed",
              summary: "Command finished",
              ...runs,
            },
            attachments: [],
            dispatchMode: { type: "queue_after_active" },
            createdBy: "agent",
            creationSource: "server",
          })
          .pipe(
            Effect.andThen(settled(threadId, id)),
            Effect.map(({ message }) => [
              message.context?.sourceSender,
              message.context?.excludePersonalGuidance === true,
            ]),
          );

      const alone = yield* create("alone");
      // A thread nobody has worked in yet, then one with a single sender.
      assert.deepEqual(yield* wake(alone, "alone-first", {}), ["owner", false]);
      yield* send(alone, "alone-message", "owner");
      assert.deepEqual(yield* wake(alone, "alone-wake", {}), ["owner", false]);

      const mixed = yield* create("mixed");
      const linked = (yield* send(mixed, "from-link", "link")).run.id;
      const owned = (yield* send(mixed, "from-owner", "owner")).run.id;
      const [linkSender, linkExcluded] = yield* wake(mixed, "link-work", { sourceRunId: linked });
      assert.match(String(linkSender), /^\["link","peer"/);
      assert.isTrue(linkExcluded);
      assert.deepEqual(yield* wake(mixed, "owner-work", { sourceRunId: owned }), ["owner", false]);
      const unknown = ["unknown", true];
      assert.deepEqual(yield* wake(mixed, "both-work", { sourceRunIds: [linked, owned] }), unknown);
      assert.deepEqual(
        yield* wake(mixed, "partly-known-work", {
          sourceRunId: owned,
          sourceRunsIncomplete: true,
        }),
        unknown,
      );
      assert.deepEqual(yield* wake(mixed, "unknown-work", {}), unknown);
    }).pipe(
      Effect.provide(
        ProviderReplayHarness.layerWithRegistry(
          { name: "late-notification-sender" },
          ProviderAdapterRegistry.layerFromAdapters([adapter]),
          { managedFolders: scratchFolders, runContinuationWorker: true },
        ),
      ),
    );
  }).pipe(Effect.scoped),
);
