import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as OrchestratorMcp from "../mcp/OrchestratorMcpService.ts";
import type { McpInvocationScope } from "../mcp/McpInvocationContext.ts";
import { RemoteDelegation } from "../peer/RemoteDelegation.ts";
import { ProjectService } from "../project/ProjectService.ts";
import { ProviderRegistry } from "../provider/ProviderRegistry.ts";
import { ScheduledTaskService } from "../scheduledTasks/ScheduledTaskService.ts";
import { SecretRequests } from "../secrets/SecretRequests.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import { GitVcsDriver } from "../vcs/GitVcsDriver.ts";
import { ThreadLaunchService } from "./ThreadLaunchService.ts";
import { runOutputChain } from "./RunOutputChain.ts";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Fiber from "effect/Fiber";
import * as Deferred from "effect/Deferred";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import { CodexAppServerRequestError } from "@seszat/effect-codex-app-server/errors";
import * as ProviderAdapter from "@seszat/provider-core/server/ProviderAdapter";
import { subagentUserWait } from "@seszat/shared/agentAwareness";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { DispatchModeLimit } from "./DispatchModeLimit.ts";
import * as DelegatedTaskQuestionReactor from "./DelegatedTaskQuestionReactor.ts";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  EventId,
  MessageId,
  NodeId,
  type OrchestrationV2ServerCommand,
  OrchestrationV2TurnItemJson,
  OrchestrationV2UserInputQuestion,
  ProjectId,
  ProviderDriverKind,
  type RemoteBrowserDescriptor,
  type RunId,
  RuntimeRequestId,
  ScheduledTaskId,
  ThreadId,
} from "@seszat/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Schedule from "effect/Schedule";

import {
  type CapturedTurn,
  makeCapturingCodexAdapter,
} from "../../testkit/CapturingCodexAdapter.ts";
import { TEST_MODEL_SELECTION as modelSelection } from "../../testkit/PersistenceFixtures.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import { ThreadManagementService } from "./ThreadManagementService.ts";
import * as ProviderEventIngestor from "./ProviderEventIngestor.ts";
import * as ProviderRuntimeRecoveryService from "./ProviderRuntimeRecoveryService.ts";

const threadId = ThreadId.make("thread:cut");
const otherThreadId = ThreadId.make("thread:other");

/** A server whose first `heldTurns` turns run until a restart cuts them; later turns end at once. */
const restartedServer = Effect.fn(function* (
  heldTurns = 1,
  databaseLayer?: ProviderReplayHarness.ProviderReplayLayerOptions["databaseLayer"],
  firstOutputSchema?: Readonly<Record<string, Schema.Json>>,
  background = false,
) {
  const release = yield* Deferred.make<void>();
  let releaseNext = yield* Deferred.make<void>();
  const turns = yield* Ref.make<ReadonlyArray<CapturedTurn>>([]);
  let held = 0;
  let holdNext = false;
  const failStartTurn: {
    current?:
      | ((
          turnInput: ProviderAdapter.ProviderAdapterTurnInput,
        ) => Effect.Effect<void, ProviderAdapter.ProviderAdapterError>)
      | undefined;
  } = {};
  const adapter = makeCapturingCodexAdapter(turns, {
    response: "Done",
    modelSelection,
    failStartTurn: (turnInput) => failStartTurn.current?.(turnInput) ?? Effect.void,
    holdTurn: Effect.suspend(() => {
      if (holdNext) {
        holdNext = false;
        return Deferred.await(releaseNext);
      }
      if (held === heldTurns) return Effect.void;
      held += 1;
      return Deferred.await(release);
    }),
  });
  // Runs while recovery is part-way, once it has read the given thread.
  const duringRecovery: { current: (visited: ThreadId) => Effect.Effect<void> } = {
    current: () => Effect.void,
  };
  const layer = ProviderReplayHarness.layerWithRegistry(
    { name: "restart-recovery" },
    ProviderAdapterRegistry.layerFromAdapters([adapter]),
    {
      ...(databaseLayer && { databaseLayer }),
      runEffectWorker: false,
      runContinuationWorker: true,
      continueThreadsAfterServerUpdate: true,
      settings: ProviderReplayHarness.enabledInstanceSettings({
        driver: ProviderDriverKind.make("codex"),
        modelSelection,
      }),
      wrapProjectionStore: (store) => ({
        ...store,
        getRuntimeRecoveryProjection: (id) =>
          store.getRuntimeRecoveryProjection(id).pipe(Effect.tap(() => duringRecovery.current(id))),
      }),
    },
  );
  const create = Effect.fn(function* (id: ThreadId) {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make(`create:${id}`),
      threadId: id,
      projectId: ProjectId.make("project:restart-recovery"),
      workspaceRoot: null,
      title: "Restart recovery",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
    if (background && id === threadId) {
      yield* orchestrator.dispatch({
        type: "thread.settle",
        threadId: id,
        commandId: CommandId.make("close"),
      });
    }
  });
  const send = Effect.fn(function* (
    id: ThreadId,
    text: string,
    from: "user" | "agent" | "server",
    outputSchema?: Readonly<Record<string, Schema.Json>>,
  ) {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(`send:${text}`),
      threadId: id,
      messageId: MessageId.make(`message:${text}`),
      ...(outputSchema && { outputSchema }),
      ...(background && id === threadId && text === "first"
        ? { background: true, scheduledTaskId: ScheduledTaskId.make("audit") }
        : {}),
      text,
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
      createdBy: from === "user" ? "user" : "agent",
      creationSource: from === "user" ? "web" : from === "agent" ? "mcp" : "server",
    });
  });
  const eventually = <A, E, R>(check: Effect.Effect<A, E, R>, ready: (value: A) => boolean) =>
    check.pipe(
      Effect.flatMap((value) => (ready(value) ? Effect.succeed(value) : Effect.fail("not yet"))),
      Effect.retry({ times: 200, schedule: Schedule.spaced("25 millis") }),
    );
  /** The prompts the provider got, once `text` is one of them. */
  const received = Effect.fn(function* (id: ThreadId, text: string) {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const texts = Effect.map(Ref.get(turns), (all) => all.map((turn) => turn.text));
    return yield* eventually(texts, (all) => all.some((got) => got.includes(text))).pipe(
      Effect.catch(() =>
        Effect.flatMap(orchestrator.getThreadProjection(id), ({ runs }) =>
          Effect.die(
            new Error(
              `"${text}" never reached the provider: ${runs.map((run) => `${run.status}${run.queueHeld === true ? " (held)" : ""}`).join(", ")}`,
            ),
          ),
        ),
      ),
    );
  });
  /** Leaves an approval unanswered in the thread's latest turn. */
  const openApproval = Effect.fn(function* (id: ThreadId) {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const sink = yield* EventSink.EventSinkV2;
    const { providerTurns, providerSessions } = yield* orchestrator.getThreadProjection(id);
    const requestId = RuntimeRequestId.make(`request:${id}`);
    const nodeId = NodeId.make(`node:${id}:approval`);
    const now = yield* DateTime.now;
    yield* sink.write({
      events: [
        {
          id: EventId.make(`event:${id}:approval`),
          type: "runtime-request.updated",
          threadId: id,
          nodeId,
          occurredAt: now,
          payload: {
            id: requestId,
            nodeId,
            kind: "command",
            status: "pending",
            nativeRequestRef: null,
            providerTurnId: providerTurns.at(-1)!.id,
            responseCapability: { type: "live", providerSessionId: providerSessions[0]!.id },
            createdAt: now,
            resolvedAt: null,
          },
        },
      ],
    });
    return requestId;
  });
  /** Starts the turn the restart cuts, then stops the effect worker as a lost process does. */
  const cutFirstTurn = Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    yield* create(threadId);
    yield* create(otherThreadId);
    yield* send(threadId, "first", "user", firstOutputSchema);
    return yield* Effect.gen(function* () {
      yield* EffectWorker.runDaemon.pipe(Effect.forkScoped);
      yield* received(threadId, "first");
      yield* send(otherThreadId, "other", "user");
      yield* eventually(orchestrator.getThreadProjection(otherThreadId), (projection) =>
        // Until its checkpoint is captured, a finished turn still makes new messages queue.
        projection.runs.some((run) => run.status === "completed" && run.checkpointId !== null),
      );
      return yield* eventually(orchestrator.getThreadProjection(threadId), (projection) =>
        projection.providerTurns.some((turn) => turn.status === "running"),
      );
    }).pipe(Effect.scoped);
  });
  // Scope the worker inside server.layer so it stops before the layer removes its Git repository.
  const restart = Effect.gen(function* () {
    const recovery = yield* ProviderRuntimeRecoveryService.ProviderRuntimeRecoveryService;
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    yield* recovery.recover;
    yield* orchestrator.recoverDelegatedTasks;
    yield* orchestrator.resumeQueuedRuns;
    yield* EffectWorker.runDaemon.pipe(Effect.forkScoped);
  });
  return {
    layer,
    holdNext: Effect.gen(function* () {
      releaseNext = yield* Deferred.make<void>();
      holdNext = true;
    }),
    release: Deferred.succeed(release, undefined),
    releaseNext: Effect.suspend(() => Deferred.succeed(releaseNext, undefined)),
    duringRecovery,
    failStartTurn,
    turns: Ref.get(turns),
    create,
    send,
    received,
    eventually,
    openApproval,
    cutFirstTurn,
    restart,
  };
});

it.live.each(["restart", "approval", "takeover"] as const)(
  "a scheduled thread reopens quietly and only surfaces for the person (%s)",
  (trigger) =>
    Effect.gen(function* () {
      const server = yield* restartedServer(1, undefined, undefined, true);
      yield* Effect.gen(function* () {
        const engine = yield* Orchestrator.OrchestratorV2;
        const { thread, runs } = yield* server.cutFirstTurn;
        assert.isTrue(thread.background);
        assert.isNull(thread.settledAt);
        if (trigger === "approval") yield* server.openApproval(threadId);
        if (trigger === "takeover") yield* askForPage(threadId, runs[0]!.id);
        if (trigger === "restart") {
          yield* server.restart;
          yield* server.received(threadId, "Continue where you left off");
          yield* server.eventually(
            engine.getThreadProjection(threadId),
            (p) => p.runs[1]?.checkpointId != null,
          );
        }
        assert.equal((yield* engine.getThreadShell(threadId))?.background, trigger === "restart");
      }).pipe(Effect.scoped, Effect.provide(server.layer));
    }),
  30000,
);

// regression: recovery cancelled every unsettled start once it was done, including the start of a
// turn sent while it ran, so that turn stayed `starting` for good.
it.live.each([threadId, otherThreadId])(
  "starts a turn that was sent while restart recovery was settling %s",
  (settling) =>
    Effect.gen(function* () {
      const server = yield* restartedServer();
      yield* Effect.gen(function* () {
        const context = yield* Effect.context<Orchestrator.OrchestratorV2>();
        yield* server.cutFirstTurn;
        // Recovery visits an idle thread only when something in it is still open.
        yield* server.openApproval(otherThreadId);
        let sent = false;
        server.duringRecovery.current = (visited) =>
          Effect.suspend(() => {
            if (sent || visited !== settling) return Effect.void;
            sent = true;
            return server
              .send(otherThreadId, "sent during recovery", "server")
              .pipe(Effect.provideContext(context), Effect.orDie);
          });
        yield* server.restart;
        yield* server.received(otherThreadId, "sent during recovery");
      }).pipe(Effect.scoped, Effect.provide(server.layer));
    }),
  30_000,
);

// regression: a notice that started a turn before the thread's own continuation made that one skip
// itself, so the agent never heard that its turn was cut.
it.live(
  "tells a turn that overtakes the continuation to continue the cut turn",
  () =>
    Effect.gen(function* () {
      const server = yield* restartedServer();
      yield* Effect.gen(function* () {
        const context = yield* Effect.context<Orchestrator.OrchestratorV2>();
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        yield* server.cutFirstTurn;
        // Changed last, so recovery visits it after it settled the cut thread.
        yield* server.openApproval(otherThreadId);
        server.duringRecovery.current = (visited) =>
          visited === otherThreadId
            ? server
                .send(threadId, "a subagent stopped", "server")
                .pipe(Effect.provideContext(context), Effect.orDie)
            : Effect.void;
        yield* server.restart;
        const texts = yield* server.received(threadId, "a subagent stopped");
        const { runs } = yield* orchestrator.getThreadProjection(threadId);
        assert.isFalse(runs.some((run) => run.restartContinuationOfRunId !== undefined));
        assert.include(texts.at(-1), "continue where you left off");
      }).pipe(Effect.scoped, Effect.provide(server.layer));
    }),
  30_000,
);

// regression: a turn cut while it waited for an approval got no continuation, and recovery held the
// queue until a later turn completed, so nothing ever ran in the thread again.
it.live(
  "continues a turn that was waiting for an approval, then its queue",
  () =>
    Effect.gen(function* () {
      const server = yield* restartedServer();
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const { runs } = yield* server.cutFirstTurn;
        const requestId = yield* server.openApproval(threadId);
        yield* server.send(threadId, "queued by an agent", "agent");
        yield* server.restart;
        const texts = yield* server.received(threadId, "queued by an agent");
        assert.equal(texts.length, 4);
        assert.include(texts[2], "Continue where you left off");
        const projection = yield* orchestrator.getThreadProjection(threadId);
        assert.isTrue(
          projection.runs.some((run) => run.restartContinuationOfRunId === runs[0]!.id),
        );
        // The approval was never given: the agent has to ask again.
        const request = projection.runtimeRequests.find((candidate) => candidate.id === requestId);
        assert.equal(request?.status, "expired");
        assert.isUndefined(request?.decision);
      }).pipe(Effect.scoped, Effect.provide(server.layer));
    }),
  30_000,
);

// regression: a cut turn that gets no continuation never completes, so nothing released what an
// agent had queued behind it. What a person queued still waits for their review.
it.live.each(["cannot be planned", "is given up"] as const)(
  "starts an agent's queued message when a continuation %s",
  (reason) =>
    Effect.gen(function* () {
      const server = yield* restartedServer();
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const sink = yield* EventSink.EventSinkV2;
        const { runs, providerSessions } = yield* server.cutFirstTurn;
        const [run] = runs;
        const [session] = providerSessions;
        const now = yield* DateTime.now;
        yield* server.send(threadId, "queued by a person", "user");
        yield* server.send(threadId, "queued by an agent", "agent");
        yield* reason === "cannot be planned"
          ? sink.write({
              events: [
                {
                  id: EventId.make("event:session-stopped"),
                  type: "provider-session.updated",
                  threadId,
                  driver: session!.driver,
                  providerInstanceId: session!.providerInstanceId,
                  occurredAt: now,
                  payload: { ...session!, status: "stopped", updatedAt: now },
                },
              ],
            })
          : // The turn already lost its process more often than a continuation may.
            sink.writeWithEffects({
              events: [],
              effects: [
                {
                  id: `effect:restart-continuation:${run!.id}`,
                  commandId: CommandId.make("command:earlier-restarts"),
                  threadId,
                  request: {
                    type: "provider-runtime.continue",
                    sourceRunId: run!.id,
                    processLossCount: 4,
                  },
                },
              ],
            });
        yield* server.restart;
        assert.equal((yield* server.received(threadId, "queued by an agent")).length, 3);
        const projection = yield* orchestrator.getThreadProjection(threadId);
        assert.include(projection.runs[1], { status: "queued", queueHeld: true });
      }).pipe(Effect.scoped, Effect.provide(server.layer));
    }),
  30_000,
);

/** A parent in the middle of a turn that delegated a task, whose subagent is working on it. */
const delegate = Effect.fn(function* (server: Effect.Success<ReturnType<typeof restartedServer>>) {
  yield* server.create(threadId);
  yield* server.send(threadId, "first", "user");
  return yield* delegateFrom(server, threadId);
});

const delegateFrom = Effect.fn(function* (
  server: Effect.Success<ReturnType<typeof restartedServer>>,
  parentThreadId: ThreadId,
) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const working = (id: ThreadId) =>
    server.eventually(orchestrator.getThreadProjection(id), (projection) =>
      projection.providerTurns.some((turn) => turn.status === "running"),
    );
  const parentRun = (yield* working(parentThreadId)).runs.at(-1)!;
  yield* orchestrator.dispatch({
    type: "delegated_task.request",
    createdBy: "agent",
    creationSource: "mcp",
    commandId: CommandId.make("delegate"),
    parentThreadId,
    parentRunId: parentRun.id,
    parentNodeId: parentRun.rootNodeId!,
    task: "delegated work",
    modelSelection,
    runtimeMode: "full-access",
    interactionMode: "default",
    completionWake: "always",
  });
  const childThreadId = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents[0]!
    .childThreadId!;
  const childRun = (yield* working(childThreadId)).runs[0]!;
  return { parentRun, childThreadId, childRun };
});

it.live("a snapshot identifies each finished background return until the next close", () =>
  Effect.gen(function* () {
    const server = yield* restartedServer(0, undefined, undefined, true);
    yield* Effect.gen(function* () {
      const engine = yield* Orchestrator.OrchestratorV2;
      yield* EffectWorker.runDaemon.pipe(Effect.forkScoped);
      yield* server.create(threadId);
      const read = engine.getThreadShell(threadId);
      let previous: string | undefined;
      for (const id of ["one", "two"]) {
        assert.isUndefined((yield* read)?.backgroundReturnId);
        yield* engine.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`run:${id}`),
          threadId,
          messageId: MessageId.make(id),
          text: id,
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "agent",
          creationSource: "mcp",
          scheduledTaskId: ScheduledTaskId.make("nightly"),
          background: true,
        });
        assert.isUndefined((yield* read)?.backgroundReturnId);
        yield* engine.dispatch({
          type: "thread.unsettle",
          commandId: CommandId.make(`return:${id}`),
          threadId,
          reason: "user",
        });
        yield* server.eventually(
          engine.getThreadProjection(threadId),
          (p) => p.runs.at(-1)?.checkpointId != null,
        );
        const snapshot = yield* read;
        assert.isFalse(snapshot?.background);
        assert.isString(snapshot?.backgroundReturnId);
        assert.notEqual(snapshot?.backgroundReturnId, previous);
        previous = snapshot?.backgroundReturnId;
        yield* engine.dispatch({
          type: "thread.settle",
          commandId: CommandId.make(`close:${id}`),
          threadId,
        });
      }
      assert.isUndefined((yield* read)?.backgroundReturnId);
    }).pipe(Effect.scoped, Effect.provide(server.layer));
  }),
);

it.live(
  "a fork starts visible and its subagent brings back only that fork",
  () =>
    Effect.gen(function* () {
      const server = yield* restartedServer(0, undefined, undefined, true);
      yield* Effect.gen(function* () {
        const engine = yield* Orchestrator.OrchestratorV2;
        yield* EffectWorker.runDaemon.pipe(Effect.forkScoped);
        yield* server.create(threadId);
        yield* server.send(threadId, "first", "user");
        yield* server.eventually(
          engine.getThreadProjection(threadId),
          (p) => p.runs[0]?.checkpointId != null,
        );
        const fork = ThreadId.make("fork");
        yield* engine.dispatch({
          type: "thread.fork",
          commandId: CommandId.make("fork"),
          sourceThreadId: threadId,
          targetThreadId: fork,
          sourcePoint: { type: "latest_stable" },
          createdBy: "user",
          creationSource: "web",
        });
        assert.isTrue((yield* engine.getThreadShell(threadId))?.background);
        assert.notEqual((yield* engine.getThreadProjection(fork)).thread.background, true);
        yield* engine.dispatch({
          type: "thread.settle",
          commandId: CommandId.make("close-fork"),
          threadId: fork,
        });
        yield* server.holdNext;
        yield* engine.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make("schedule-fork"),
          threadId: fork,
          messageId: MessageId.make("scheduled"),
          text: "Check",
          attachments: [],
          dispatchMode: { type: "queue_after_active" },
          createdBy: "user",
          creationSource: "web",
          scheduledTaskId: ScheduledTaskId.make("scheduled"),
          background: true,
        });
        yield* server.received(fork, "Check");
        yield* server.holdNext;
        const { childThreadId } = yield* delegateFrom(server, fork);
        assert.isTrue((yield* engine.getThreadShell(fork))?.background);
        yield* server.openApproval(childThreadId);
        assert.notEqual((yield* engine.getThreadProjection(childThreadId)).thread.background, true);
        assert.isFalse((yield* engine.getThreadShell(fork))?.background);
        assert.isTrue((yield* engine.getThreadShell(threadId))?.background);
      }).pipe(Effect.scoped, Effect.provide(server.layer));
    }),
  30000,
);

const askForPage = Effect.fn(function* (id: ThreadId, runId: RunId) {
  const engine = yield* Orchestrator.OrchestratorV2;
  const ask = {
    type: "page_request.record",
    commandId: CommandId.make("page"),
    threadId: id,
    runId,
    instruction: "Sign in",
    page: {
      tabId: "tab",
      remoteBrowser: {
        tab: "tab",
        thread: id,
        browser: "firefox",
        worker: "worker",
        peer: "owner",
      },
      origin: "https://example.test",
      step: "page",
      private: false,
    },
  } as const;
  yield* engine.dispatch(ask);
  const requestId = (yield* engine.getThreadShell(id))!.pendingRuntimeRequest!.id;
  const answer = {
    type: "runtime-request.respond",
    commandId: CommandId.make("answer-page"),
    threadId: id,
    requestId,
    createdBy: "user",
    creationSource: "web",
    answers: { takeover: "Finished signing in" },
  } as const;
  return { ask, requestId, answer };
});

const withPageRequest = <E, R>(
  test: (input: {
    server: Effect.Success<ReturnType<typeof restartedServer>>;
    engine: Orchestrator.OrchestratorV2["Service"];
    ask: Extract<OrchestrationV2ServerCommand, { type: "page_request.record" }>;
    requestId: RuntimeRequestId;
    answer: Extract<OrchestrationV2ServerCommand, { type: "runtime-request.respond" }>;
  }) => Effect.Effect<void, E, R>,
  outputSchema?: Readonly<Record<string, Schema.Json>>,
) =>
  Effect.gen(function* () {
    const server = yield* restartedServer(1, undefined, outputSchema);
    yield* Effect.gen(function* () {
      const engine = yield* Orchestrator.OrchestratorV2;
      const { runs } = yield* server.cutFirstTurn;
      const { ask, requestId, answer } = yield* askForPage(threadId, runs[0]!.id);
      yield* test({ server, engine, ask, requestId, answer });
    }).pipe(Effect.scoped, Effect.provide(server.layer));
  });

const browserReturn = (requestId: RuntimeRequestId, id = "return-page") =>
  ({
    type: "page_request.return",
    commandId: CommandId.make(id),
    threadId,
    requestId,
    tabId: "tab",
  }) as const;

const pageStates = [
  { state: "returned before restart", before: undefined, deliveries: 1, continuations: 0 },
  { state: "returned after restart", before: undefined, deliveries: 1, continuations: 0 },
  { state: "waiting", before: undefined, deliveries: 0, continuations: 0 },
  { state: "queued", before: "queued", deliveries: 1, continuations: 0 },
  { state: "starting", before: "starting", deliveries: 1, continuations: 0 },
  { state: "running", before: "running", deliveries: 1, continuations: 1 },
  { state: "answered", before: "completed", deliveries: 1, continuations: 0 },
  { state: "stopped", before: "queued", deliveries: 0, continuations: 0 },
] as const;
it.live.each(
  pageStates.flatMap((row) =>
    (row.before === "queued" ? ["none", "before", "after"] : ["none", "after"]).map((extra) => ({
      ...row,
      extra,
    })),
  ),
)(
  "recovers a $state page request with another queued message ($extra)",
  ({ state, extra, before: status, deliveries, continuations }) =>
    withPageRequest(({ server, engine, answer, requestId }) =>
      Effect.gen(function* () {
        const read = engine.getThreadProjection(threadId);
        const accepted = state === "running" || state === "answered";
        if (state === "starting" || accepted) yield* finishAskingTurn(server);
        if (extra === "before") yield* server.send(threadId, "another message", "user");
        if (status !== undefined) yield* engine.dispatch(answer);
        if (extra === "after") yield* server.send(threadId, "another message", "user");
        if (state === "stopped") {
          yield* engine.dispatch({
            type: "thread.stop",
            threadId,
            commandId: CommandId.make("stop"),
          });
        }
        if (accepted) {
          if (state === "running") yield* server.holdNext;
          if (state === "answered" && extra !== "none") {
            // Keep the other message queued when the hand-back completes before restart.
            const queued = (yield* read).runs[2]!;
            const sink = yield* EventSink.EventSinkV2;
            yield* sink.write({
              events: [
                {
                  type: "run.updated",
                  id: EventId.make("hold-extra"),
                  threadId,
                  runId: queued.id,
                  occurredAt: yield* DateTime.now,
                  payload: { ...queued, queueHeld: true },
                },
              ],
            });
          }
          yield* Effect.gen(function* () {
            yield* EffectWorker.runDaemon.pipe(Effect.forkScoped);
            yield* server.received(threadId, "Finished signing in");
            const { runs } = yield* server.eventually(read, (p) =>
              state === "running"
                ? p.providerTurns[1]?.status === "running"
                : p.runs[1]?.checkpointId != null,
            );
            if (state === "answered")
              yield* (yield* EffectOutbox.EffectOutboxV2).awaitSettled(
                `effect:checkpoint.capture:${runs[1]!.id}`,
              );
          }).pipe(Effect.scoped);
        }
        const before = yield* read;
        if (extra !== "none")
          assert.equal(
            before.runs.find((run) => run.userMessageId === "message:another message")?.status,
            "queued",
          );
        if (status !== undefined) {
          const handBack = before.runs.find(
            (run) => run.pageContinuationOfRunId === before.runs[0]?.id,
          );
          assert.equal(handBack?.status, status);
          assert.equal(handBack?.queueHeld === true, state === "stopped");
        }
        // Browser persists the receipt independently. Its first refresh can find a
        // return made before the server died, or a new one after startup.
        const receipt = state === "returned before restart" ? browserReturn(requestId) : undefined;
        yield* server.restart;
        const reported = receipt !== undefined || state === "returned after restart";
        if (reported) {
          const stale = yield* engine.dispatch({
            ...browserReturn(requestId, "wrong-tab"),
            tabId: "another",
          });
          assert.isEmpty(stale.storedEvents);
          yield* Effect.all(
            [
              engine.dispatch(receipt ?? browserReturn(requestId)),
              engine.dispatch(browserReturn(requestId, "again")),
            ],
            { concurrency: 2 },
          );
          yield* Effect.flip(engine.dispatch(answer));
        }
        const expected = reported
          ? "The page is yours again"
          : state === "running"
            ? "Continue where you left off"
            : state === "queued" || state === "starting"
              ? "Finished signing in"
              : undefined;
        if (expected) {
          yield* server.received(threadId, expected);
          yield* server.eventually(read, (p) =>
            p.runs.some(
              (run) =>
                run.checkpointId != null &&
                (state === "running"
                  ? run.restartContinuationOfRunId === before.runs[1]?.id
                  : run.pageContinuationOfRunId === before.runs[0]?.id),
            ),
          );
        }
        const outbox = yield* EffectOutbox.EffectOutboxV2;
        const restartId = `effect:restart-continuation:${before.runs[0]!.id}`;
        if (state === "stopped")
          assert.equal((yield* outbox.awaitSettled(restartId)).status, "succeeded");
        else assert.isTrue(Option.isNone(yield* outbox.get(restartId)));
        const after = yield* read;
        assert.equal(
          after.runtimeRequests.find((r) => r.id === requestId)?.status,
          state === "waiting" ? "pending" : "resolved",
        );
        const texts = (yield* server.turns)
          .filter((t) => t.threadId === threadId)
          .map((t) => t.text);
        assert.lengthOf(
          texts.filter((text) =>
            text.includes(reported ? "The page is yours again" : "Finished signing in"),
          ),
          deliveries,
        );
        assert.lengthOf(
          texts.filter((text) => text.includes("Continue where you left off")),
          continuations,
        );
        assert.lengthOf(after.runs, before.runs.length + continuations + Number(reported));
        if (state === "stopped")
          assert.include(
            after.runs.find((run) => run.pageContinuationOfRunId !== undefined),
            { status: "queued", queueHeld: true },
          );
        if (extra !== "none")
          assert.include(
            after.runs.find((run) => run.userMessageId === "message:another message"),
            { status: "queued", queueHeld: true },
          );
      }),
    ),
  30_000,
);

const finishAskingTurn = Effect.fn(function* (
  server: Effect.Success<ReturnType<typeof restartedServer>>,
  id = threadId,
) {
  const engine = yield* Orchestrator.OrchestratorV2;
  yield* EffectWorker.runDaemon.pipe(Effect.forkScoped);
  yield* server.release;
  const projection = yield* server.eventually(
    engine.getThreadProjection(id),
    (p) => p.runs[0]?.checkpointId != null,
  );
  // The checkpoint is visible before the worker releases its claim. Stopping it
  // between those writes would block the next start before the simulated restart.
  yield* (yield* EffectOutbox.EffectOutboxV2).awaitSettled(
    `effect:checkpoint.capture:${projection.runs[0]!.id}`,
  );
  return projection;
}, Effect.scoped);

it.live.each(["owed", "submitted", "written", "interrupted", "legacy option"] as const)(
  "carries an outstanding result only across a page hand-back (%s)",
  (state) => {
    const schema = { type: "object", properties: { done: { type: "boolean" } } };
    return withPageRequest(
      ({ server, engine, ask, answer, requestId }) =>
        Effect.gen(function* () {
          const threads = yield* ThreadManagementService;
          const submit = threads.submitRunOutput({
            threadId,
            commandId: CommandId.make("output"),
            json: '{"done":true}',
          });
          if (state === "submitted") yield* submit;
          if (state !== "interrupted") yield* finishAskingTurn(server);
          yield* server.restart;
          const owed = state === "owed" || state === "interrupted" || state === "legacy option";
          const wait = threads.waitForThread({
            scope: { person: null, purpose: "read" },
            threadId,
            runId: ask.runId,
            untilOutput: true,
            untilDelegatedWorkSettled: state === "owed",
            timeoutMs: 5000,
          });
          const waiter = owed ? yield* wait.pipe(Effect.forkScoped) : undefined;
          yield* server.holdNext;
          yield* engine.dispatch(
            state === "written"
              ? answer
              : state === "legacy option"
                ? { ...answer, answers: { takeover: ["The page is yours again"] } }
                : browserReturn(requestId),
          );
          const read = engine.getThreadProjection(threadId);
          const { runs } = yield* server.eventually(
            read,
            (p) => p.providerTurns.at(-1)?.status === "running" && p.runs.length === 2,
          );
          const next = runs[1]!;
          assert.deepEqual(next.outputSchema, owed ? schema : undefined);
          if (owed) assert.equal((yield* submit).runId, next.id);
          yield* server.releaseNext;
          yield* server.eventually(read, (p) => p.runs[1]?.checkpointId != null);
          if (waiter) {
            const observed = yield* Fiber.join(waiter);
            assert.isFalse(observed.timedOut);
            assert.equal(observed.run?.id, next.id);
            if (state === "owed") assert.equal(observed.resultRun?.id, next.id);
            assert.deepEqual(observed.run?.output?.value, { done: true });
            assert.equal((yield* wait).run?.id, next.id);
          }
        }),
      schema,
    );
  },
  30_000,
);

it.live.each(
  ["the asking turn", "an intervening turn"].flatMap((sender) =>
    ["before", "after"].map((timing) => ({ sender, timing })),
  ),
)(
  "omits the schema when $sender delivers the report $timing the hand-back is queued",
  ({ sender, timing }) =>
    withPageRequest(
      ({ server, engine, ask, requestId }) =>
        Effect.gen(function* () {
          const threads = yield* ThreadManagementService;
          const read = engine.getThreadProjection(threadId);
          const intervening = sender === "an intervening turn";
          if (intervening) {
            yield* finishAskingTurn(server);
            yield* server.holdNext;
            yield* server.send(threadId, "check progress", "user");
          }
          yield* EffectWorker.runDaemon.pipe(Effect.forkScoped);
          if (intervening)
            yield* server.eventually(read, (p) => p.providerTurns[1]?.status === "running");
          const submit = threads.submitRunOutput({
            threadId,
            commandId: CommandId.make("already-delivered"),
            json: '{"done":true}',
          });
          if (timing === "before") assert.equal((yield* submit).runId, ask.runId);
          yield* engine.dispatch(browserReturn(requestId));
          const queued = (yield* read).runs.at(-1)!;
          assert.equal(queued.status, "queued");
          assert.equal(queued.outputSchema !== undefined, timing === "after");
          if (timing === "after") assert.equal((yield* submit).runId, ask.runId);
          yield* intervening ? server.releaseNext : server.release;
          const texts = yield* server.received(threadId, "The page is yours again");
          const { runs } = yield* server.eventually(read, (p) =>
            p.runs.some((run) => run.id === queued.id && run.checkpointId != null),
          );
          assert.isUndefined(runs.find((run) => run.id === queued.id)?.outputSchema);
          assert.notInclude(texts.at(-1)!, "t3_submit_output");
          const result = yield* threads.waitForThread({
            scope: { person: null, purpose: "read" },
            threadId,
            runId: ask.runId,
            untilOutput: true,
            timeoutMs: 1000,
          });
          assert.isFalse(result.timedOut);
          assert.equal(result.run?.id, ask.runId);
          assert.deepEqual(result.run?.output?.value, { done: true });
        }),
      { type: "object", properties: { done: { type: "boolean" } } },
    ),
  30_000,
);

it.live(
  "a rolled-back page report leaves the other tab's report outstanding",
  () =>
    withPageRequest(
      ({ server, engine, ask, requestId }) =>
        Effect.gen(function* () {
          const threads = yield* ThreadManagementService;
          const read = engine.getThreadProjection(threadId);
          yield* engine.dispatch({
            ...ask,
            commandId: CommandId.make("second-page"),
            page: {
              ...ask.page,
              tabId: "second",
              remoteBrowser: { ...ask.page.remoteBrowser, tab: "second" },
            },
          });
          const { checkpoints, runs } = yield* finishAskingTurn(server);
          const checkpoint = checkpoints.find((c) => c.id === runs[0]!.checkpointId)!;
          yield* EffectWorker.runDaemon.pipe(Effect.forkScoped);
          yield* server.holdNext;
          yield* engine.dispatch(browserReturn(requestId));
          yield* server.eventually(read, (p) => p.providerTurns[1]?.status === "running");
          const submit = (id: string) =>
            threads.submitRunOutput({
              threadId,
              commandId: CommandId.make(id),
              json: '{"done":true}',
            });
          yield* submit("first");
          yield* server.releaseNext;
          yield* server.eventually(read, (p) => p.runs[1]?.checkpointId != null);
          yield* engine.dispatch({
            type: "checkpoint.rollback",
            threadId,
            commandId: CommandId.make("rewind"),
            scopeId: checkpoint.scopeId,
            checkpointId: checkpoint.id,
            restoreFiles: false,
          });
          const rolled = yield* server.eventually(read, (p) => p.runs[1]?.status === "rolled_back");
          assert.isUndefined(runOutputChain(rolled.runs, rolled.runs[0]!).report);
          assert.isUndefined(runOutputChain(rolled.runs, rolled.runs[1]!).report);
          yield* server.holdNext;
          yield* engine.dispatch({
            ...browserReturn(RuntimeRequestId.make("page:second-page"), "return-second"),
            tabId: "second",
          });
          const next = (yield* server.eventually(
            read,
            (p) => p.providerTurns[2]?.status === "running",
          )).runs[2]!;
          assert.deepEqual(next.outputSchema, { type: "object" });
          assert.equal((yield* submit("replacement")).runId, next.id);
          yield* server.releaseNext;
          const result = yield* threads.waitForThread({
            scope: { person: null, purpose: "read" },
            threadId,
            runId: ask.runId,
            untilOutput: true,
            timeoutMs: 5000,
          });
          assert.equal(result.run?.id, next.id);
          assert.isFalse(result.timedOut);
          yield* server.eventually(read, (p) => p.runs[2]?.checkpointId != null);
        }),
      { type: "object" },
    ),
  30_000,
);

it.live.each(["first", "first while second queued", "second after interruption"] as const)(
  "two returned pages share one report, delivered by the %s",
  (order) =>
    withPageRequest(
      ({ server, engine, ask, requestId }) =>
        Effect.gen(function* () {
          const threads = yield* ThreadManagementService;
          const read = engine.getThreadProjection(threadId);
          yield* engine.dispatch({
            ...ask,
            commandId: CommandId.make("second-page"),
            page: {
              ...ask.page,
              tabId: "second",
              remoteBrowser: { ...ask.page.remoteBrowser, tab: "second" },
            },
          });
          const second = {
            ...browserReturn(RuntimeRequestId.make("page:second-page"), "return-second"),
            tabId: "second",
          };
          const wait = threads.waitForThread({
            scope: { person: null, purpose: "read" },
            threadId,
            runId: ask.runId,
            untilOutput: true,
            timeoutMs: 5000,
          });
          yield* finishAskingTurn(server);
          yield* EffectWorker.runDaemon.pipe(Effect.forkScoped);
          const waiter = yield* wait.pipe(Effect.forkScoped);
          yield* server.holdNext;
          yield* engine.dispatch(browserReturn(requestId));
          const first = (yield* server.eventually(
            read,
            (p) => p.providerTurns[1]?.status === "running",
          )).runs[1]!;
          assert.equal(first.pageContinuationOfRunId, ask.runId);
          assert.deepEqual(first.outputSchema, { type: "object" });
          const submit = (id: string) =>
            threads.submitRunOutput({
              threadId,
              commandId: CommandId.make(id),
              json: '{"done":true}',
            });
          if (order === "first while second queued") yield* engine.dispatch(second);
          if (order === "second after interruption") {
            yield* engine.dispatch({
              type: "run.interrupt",
              commandId: CommandId.make("interrupt-first"),
              threadId,
              runId: first.id,
            });
            yield* server.holdNext;
          } else {
            assert.equal((yield* submit("first-report")).runId, first.id);
            yield* Effect.flip(submit("duplicate-report"));
            yield* server.releaseNext;
          }
          yield* server.eventually(read, (p) => p.runs[1]?.checkpointId != null);
          if (order !== "first while second queued") yield* engine.dispatch(second);
          if (order === "second after interruption") {
            yield* server.eventually(read, (p) => p.providerTurns[2]?.status === "running");
            yield* submit("second-report");
            yield* server.releaseNext;
          }
          const { runs } = yield* server.eventually(read, (p) => p.runs[2]?.checkpointId != null);
          const delivered = order === "second after interruption" ? runs[2]! : first;
          assert.equal(runs[2]?.pageContinuationOfRunId, ask.runId);
          assert.equal(runs[2]?.outputSchema !== undefined, order === "second after interruption");
          assert.lengthOf(
            runs.filter((run) => run.output !== undefined),
            1,
          );
          for (const result of [yield* Fiber.join(waiter), yield* wait]) {
            assert.isFalse(result.timedOut);
            assert.equal(result.run?.id, delivered.id);
            assert.deepEqual(result.run?.output?.value, { done: true });
          }
        }),
      { type: "object" },
    ),
  30_000,
);

it.live(
  "keeps the report submitted just before a restart cut the page hand-back",
  () =>
    withPageRequest(
      ({ server, engine, ask, requestId }) =>
        Effect.gen(function* () {
          const threads = yield* ThreadManagementService;
          const read = engine.getThreadProjection(threadId);
          yield* finishAskingTurn(server);
          yield* server.holdNext;
          const submitted = yield* Effect.gen(function* () {
            yield* EffectWorker.runDaemon.pipe(Effect.forkScoped);
            yield* engine.dispatch(browserReturn(requestId));
            yield* server.eventually(read, (p) => p.providerTurns[1]?.status === "running");
            return yield* threads.submitRunOutput({
              threadId,
              commandId: CommandId.make("report-before-restart"),
              json: '{"done":true}',
            });
          }).pipe(Effect.scoped);
          yield* server.restart;
          const { runs } = yield* server.eventually(read, (p) => p.runs[2]?.checkpointId != null);
          assert.equal(runs[2]?.restartContinuationOfRunId, submitted.runId);
          assert.isUndefined(runs[2]?.outputSchema);
          for (const runId of [ask.runId, submitted.runId]) {
            const result = yield* threads.waitForThread({
              scope: { person: null, purpose: "read" },
              threadId,
              runId,
              untilOutput: true,
              timeoutMs: 1000,
            });
            assert.isFalse(result.timedOut);
            assert.equal(result.run?.id, submitted.runId);
            assert.deepEqual(result.run?.output?.value, { done: true });
          }
        }),
      { type: "object" },
    ),
  30_000,
);

it.live.each(["fresh context", "Stop"] as const)(
  "thread_wait stops following a page report at %s",
  (boundary) =>
    withPageRequest(
      ({ server, engine, ask, requestId }) =>
        Effect.gen(function* () {
          const threads = yield* ThreadManagementService;
          const read = engine.getThreadProjection(threadId);
          if (boundary === "fresh context") {
            yield* finishAskingTurn(server);
            yield* EffectWorker.runDaemon.pipe(Effect.forkScoped);
            yield* engine.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make("clear"),
              threadId,
              messageId: MessageId.make("clear"),
              text: "Start over",
              attachments: [],
              dispatchMode: { type: "queue_after_active" },
              createdBy: "user",
              creationSource: "web",
              freshContext: true,
            });
            yield* server.eventually(read, (p) => p.runs[1]?.checkpointId != null);
          }
          yield* engine.dispatch(browserReturn(requestId));
          if (boundary === "Stop") {
            yield* engine.dispatch({
              type: "thread.stop",
              threadId,
              commandId: CommandId.make("stop"),
            });
            yield* EffectWorker.runDaemon.pipe(Effect.forkScoped);
            yield* server.eventually(read, (p) => p.runs[0]?.status === "interrupted");
          } else {
            const { runs } = yield* server.eventually(read, (p) => p.runs[2]?.checkpointId != null);
            assert.isUndefined(runs[2]?.outputSchema);
          }
          const result = yield* threads.waitForThread({
            scope: { person: null, purpose: "read" },
            threadId,
            runId: ask.runId,
            untilOutput: true,
            untilDelegatedWorkSettled: true,
            timeoutMs: 1000,
          });
          assert.isFalse(result.timedOut);
          if (boundary === "Stop") assert.isTrue(result.run?.queueHeld);
          else assert.equal(result.run?.id, ask.runId);
        }),
      { type: "object" },
    ),
  30_000,
);

it.live(
  "continues an unrelated cut turn before delivering an earlier page's answer once",
  () =>
    withPageRequest(({ server, engine, answer }) =>
      Effect.gen(function* () {
        yield* finishAskingTurn(server);
        yield* server.holdNext;
        yield* server.send(threadId, "ordinary turn", "user");
        const read = engine.getThreadProjection(threadId);
        yield* Effect.gen(function* () {
          yield* EffectWorker.runDaemon.pipe(Effect.forkScoped);
          yield* server.eventually(read, (p) => p.providerTurns[1]?.status === "running");
        }).pipe(Effect.scoped);
        yield* engine.dispatch(answer);
        const [, cut, queued] = (yield* read).runs;
        assert.equal(queued?.status, "queued");
        yield* server.restart;
        yield* server.received(threadId, "Finished signing in");
        const { runs } = yield* server.eventually(read, (p) =>
          p.runs.some((run) => run.id === queued!.id && run.checkpointId != null),
        );
        const turns = (yield* server.turns).filter((t) => t.threadId === threadId);
        assert.lengthOf(turns, 4);
        assert.include(turns[2]?.text, "Continue where you left off");
        assert.include(turns[3]?.text, "Finished signing in");
        assert.lengthOf(
          runs.filter((run) => run.restartContinuationOfRunId === cut!.id),
          1,
        );
      }),
    ),
  30_000,
);

it.live(
  "cancels the page request, node and card when the provider rewinds the asking turn",
  () =>
    withPageRequest(({ server, engine, answer, requestId }) =>
      Effect.gen(function* () {
        const { providerThreads } = yield* finishAskingTurn(server);
        const providerThread = providerThreads[0]!;
        const ingestor = yield* ProviderEventIngestor.ProviderEventIngestorV2;
        yield* ingestor.ingestNormalized({
          threadId,
          providerSessionId: providerThread.providerSessionId!,
          providerInstanceId: providerThread.providerInstanceId,
          event: {
            type: "provider_thread.updated",
            driver: providerThread.driver,
            providerThread,
            retainedNativeTurnIds: [],
          },
        });
        const after = yield* engine.getThreadProjection(threadId);
        assert.equal(after.runs[0]?.status, "rolled_back");
        const request = after.runtimeRequests.find((r) => r.id === requestId)!;
        assert.equal(request.status, "cancelled");
        assert.equal(after.nodes.find((node) => node.id === request.nodeId)?.status, "cancelled");
        assert.equal(
          after.turnItems.find((item) => item.nodeId === request.nodeId)?.status,
          "cancelled",
        );
        assert.isNull((yield* engine.getThreadShell(threadId))?.pendingRuntimeRequest);
        yield* Effect.flip(engine.dispatch(answer));
      }),
    ),
  30_000,
);

it.live(
  "Send now cannot steer a hand-back into the asking turn",
  () =>
    withPageRequest(({ engine, answer, ask }) =>
      Effect.gen(function* () {
        yield* engine.dispatch(answer);
        const queued = (yield* engine.getThreadProjection(threadId)).runs[1]!;
        assert.equal(queued.status, "queued");
        yield* Effect.flip(
          engine.dispatch({
            type: "queued-message.promote-to-steer",
            threadId,
            commandId: CommandId.make("send-now"),
            queuedRunId: queued.id,
            targetRunId: ask.runId,
          }),
        );
        assert.equal((yield* engine.getThreadProjection(threadId)).runs[1]?.status, "queued");
      }),
    ),
  30_000,
);

it.live(
  "an interrupted turn with no live session leaves the page answerable",
  () =>
    withPageRequest(({ engine, requestId, answer }) =>
      Effect.gen(function* () {
        const { providerTurns } = yield* engine.getThreadProjection(threadId);
        const turn = providerTurns[0]!;
        yield* engine.dispatch({
          type: "thread.background-work.settle",
          commandId: CommandId.make("settle"),
          threadId,
          providerTurnId: turn.id,
          providerThreadId: turn.providerThreadId,
        });
        const p = yield* engine.getThreadProjection(threadId);
        assert.equal(p.runs[0]?.status, "interrupted");
        const request = p.runtimeRequests.find((r) => r.id === requestId)!;
        assert.equal(request.status, "pending");
        assert.equal(p.nodes.find((n) => n.id === request.nodeId)?.status, "waiting");
        assert.equal(p.turnItems.find((i) => i.nodeId === request.nodeId)?.status, "waiting");
        yield* engine.dispatch(answer);
      }),
    ),
  30_000,
);

it.live(
  "a pending handoff refuses new page requests and departure ends the existing wait",
  () =>
    withPageRequest(({ server, engine, ask, answer }) =>
      Effect.gen(function* () {
        const destination = {
          handoffId: "move",
          environmentId: EnvironmentId.make("next"),
          label: "Next",
        };
        yield* engine.dispatch({
          type: "thread.handoff.update",
          commandId: CommandId.make("pending"),
          threadId,
          expected: null,
          handoff: { ...destination, state: "pending" },
        });
        yield* Effect.flip(
          engine.dispatch({ ...ask, commandId: CommandId.make("ask-in-transit") }),
        );
        yield* engine.dispatch({
          type: "thread.handoff.update",
          commandId: CommandId.make("abort"),
          threadId,
          expected: "pending",
          handoff: null,
        });
        yield* EffectWorker.runDaemon.pipe(Effect.forkScoped);
        yield* server.release;
        yield* server.eventually(
          engine.getThreadProjection(threadId),
          (p) => p.runs[0]?.checkpointId != null,
        );
        yield* engine.dispatch({
          type: "thread.handoff.update",
          commandId: CommandId.make("begin"),
          threadId,
          expected: null,
          handoff: { ...destination, state: "departing" },
        });
        assert.isTrue((yield* engine.getThreadShell(threadId))?.pendingRuntimeRequest?.userOnly);
        yield* engine.dispatch({
          type: "thread.handoff.update",
          commandId: CommandId.make("finish"),
          threadId,
          expected: "departing",
          handoff: { ...destination, state: "departed", threadId: otherThreadId },
        });
        assert.isNull((yield* engine.getThreadShell(threadId))?.pendingRuntimeRequest);
        yield* Effect.flip(engine.dispatch(answer));
      }),
    ),
  30_000,
);

const makeOrdinaryQuestion = Effect.fn(function* (threadId: ThreadId, requestId: RuntimeRequestId) {
  const engine = yield* Orchestrator.OrchestratorV2;
  // Keep the same message-mode question, without the Browser extension.
  const sink = yield* EventSink.EventSinkV2;
  const { turnItems, runtimeRequests } = yield* engine.getThreadProjection(threadId);
  const item = turnItems.find((i) => i.type === "user_input_request" && i.requestId === requestId);
  assert(item?.type === "user_input_request");
  const request = runtimeRequests.find((r) => r.id === requestId)!;
  const occurredAt = yield* DateTime.now;
  yield* sink.write({
    events: [
      {
        id: EventId.make("ordinary-request"),
        threadId,
        occurredAt,
        type: "runtime-request.updated",
        payload: { ...request, userOnly: undefined },
      },
      {
        id: EventId.make("ordinary-question"),
        threadId,
        occurredAt,
        type: "turn-item.updated",
        payload: { ...item, page: undefined },
      },
    ],
  });
});

it.live.each(["page", "ordinary"] as const)(
  "rolling back cancels a %s question, node and runtime request",
  (kind) =>
    withPageRequest(({ server, engine, requestId, answer }) =>
      Effect.gen(function* () {
        if (kind === "ordinary") yield* makeOrdinaryQuestion(threadId, requestId);
        yield* EffectWorker.runDaemon.pipe(Effect.forkScoped);
        yield* server.release;
        const done = yield* server.eventually(
          engine.getThreadProjection(threadId),
          (p) => p.runs[0]?.checkpointId != null,
        );
        const baseline = done.checkpoints.find(
          (c) => (c.appRunOrdinal ?? c.ordinalWithinScope) === 0,
        )!;
        yield* engine.dispatch({
          type: "checkpoint.rollback",
          commandId: CommandId.make("rewind"),
          threadId,
          scopeId: baseline.scopeId,
          checkpointId: baseline.id,
          restoreFiles: false,
        });
        const rolled = yield* server.eventually(
          engine.getThreadProjection(threadId),
          (p) => p.runs[0]?.status === "rolled_back",
        );
        const request = rolled.runtimeRequests.find((r) => r.id === requestId)!;
        assert.equal(request.status, "cancelled");
        assert.equal(rolled.nodes.find((n) => n.id === request.nodeId)?.status, "cancelled");
        assert.equal(
          rolled.turnItems.find((i) => i.nodeId === request.nodeId)?.status,
          "cancelled",
        );
        assert.isNull((yield* engine.getThreadShell(threadId))?.pendingRuntimeRequest);
        yield* Effect.flip(engine.dispatch(answer));
      }),
    ),
  30_000,
);

it.live(
  "a restart during the asking turn waits for the person, and archiving ends the request",
  () =>
    withPageRequest(({ engine, server, ask }) =>
      Effect.gen(function* () {
        const { runId, page } = ask;
        yield* Effect.flip(
          engine.dispatch({
            ...ask,
            commandId: CommandId.make("wrong-thread"),
            page: { ...page, remoteBrowser: { ...page.remoteBrowser, thread: otherThreadId } },
          }),
        );
        yield* server.restart;
        const outbox = yield* EffectOutbox.EffectOutboxV2;
        assert.isTrue(Option.isNone(yield* outbox.get(`effect:restart-continuation:${runId}`)));
        assert.isTrue((yield* engine.getThreadShell(threadId))?.pendingRuntimeRequest?.userOnly);
        yield* engine.dispatch({
          type: "thread.archive",
          commandId: CommandId.make("archive"),
          threadId,
        });
        const archived = yield* engine.getThreadProjection(threadId);
        assert.equal(archived.runtimeRequests[0]?.status, "cancelled");
        assert.equal(
          archived.turnItems.find((item) => item.type === "user_input_request")?.status,
          "cancelled",
        );
      }),
    ),
  30_000,
);

const taskMcp = OrchestratorMcp.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      NodeCrypto.layer,
      Layer.mock(RemoteDelegation)({}),
      Layer.mock(ProjectService)({}),
      Layer.mock(ProviderRegistry)({}),
      Layer.mock(ScheduledTaskService)({}),
      Layer.mock(SecretRequests)({}),
      Layer.mock(ServerSettingsService)({}),
      Layer.mock(GitVcsDriver)({}),
      Layer.mock(ThreadLaunchService)({}),
      Layer.mock(ProviderAdapterRegistry.ProviderAdapterRegistryV2)({}),
    ),
  ),
);
const parentScope: McpInvocationScope = {
  thread: { threadId, providerSessionId: "parent", providerInstanceId: modelSelection.instanceId },
  client: undefined,
  environmentId: EnvironmentId.make("local"),
  requestNamespace: "parent",
  capabilities: new Set(["orchestration"]),
  issuedAt: 1,
};

it.live.each(
  (["task_cancel", "parent Stop"] as const).flatMap((action) =>
    (["asking", "waiting", "queued", "following"] as const).map((phase) => ({ action, phase })),
  ),
)(
  "$action cancels a delegated page task while $phase",
  ({ action, phase }) =>
    Effect.gen(function* () {
      const server = yield* restartedServer(2);
      yield* Effect.gen(function* () {
        const engine = yield* Orchestrator.OrchestratorV2;
        const mcp = yield* OrchestratorMcp.OrchestratorMcpService;
        yield* EffectWorker.runDaemon.pipe(Effect.forkScoped);
        const { childThreadId, childRun } = yield* delegate(server);
        const { ask, requestId } = yield* askForPage(childThreadId, childRun.id);
        const other = RuntimeRequestId.make("page:ordinary");
        if (phase === "following") {
          yield* engine.dispatch({
            ...ask,
            commandId: CommandId.make("ordinary"),
            page: {
              ...ask.page,
              tabId: "other",
              remoteBrowser: { ...ask.page.remoteBrowser, tab: "other" },
            },
          });
        }
        const parent = engine.getThreadProjection(threadId);
        const child = engine.getThreadProjection(childThreadId);
        const taskId = (yield* parent).subagents[0]!.id;
        const status = mcp.taskStatus(parentScope, taskId);
        const receipt = { ...browserReturn(requestId), threadId: childThreadId };
        if (phase === "waiting" || phase === "following") {
          yield* server.release;
          yield* server.eventually(child, (p) => p.runs[0]?.checkpointId != null);
        }
        if (phase === "following") yield* makeOrdinaryQuestion(childThreadId, other);
        if (phase === "queued" || phase === "following") {
          yield* server.holdNext;
          yield* engine.dispatch(receipt);
          if (phase === "queued") assert.equal((yield* child).runs[1]?.status, "queued");
          else yield* server.eventually(child, (p) => p.providerTurns[1]?.status === "running");
          assert.isNull((yield* status).latestTerminalRunId);
        }
        if (action === "task_cancel") {
          const response = yield* mcp.cancelTask(parentScope, {
            taskId,
            clientRequestId: "cancel",
          });
          assert.equal(response.status, "cancelled");
        } else {
          yield* engine.dispatch({
            type: "thread.stop",
            threadId,
            commandId: CommandId.make("parent-stop"),
          });
          const outbox = yield* EffectOutbox.EffectOutboxV2;
          assert.equal(
            (yield* outbox.awaitSettled("effect:parent-stop:delegated-tasks.stop")).status,
            "succeeded",
          );
        }
        const stopped = yield* child;
        assert.equal(
          stopped.runtimeRequests.find((r) => r.id === requestId)?.status,
          phase === "asking" || phase === "waiting" ? "cancelled" : "resolved",
        );
        assert.isEmpty(stopped.runs.filter((run) => run.status === "queued"));
        assert.isEmpty(
          (yield* engine.dispatch({ ...receipt, commandId: CommandId.make("late") })).storedEvents,
        );
        const cancelled = yield* status;
        assert.include(cancelled, { status: "cancelled", workState: "result_available" });
        assert.isUndefined(cancelled.waitingFor);
        assert.isUndefined(cancelled.next);
        assert.equal((yield* parent).subagents[0]?.status, "cancelled");
        if (phase === "following") {
          // The original turn's ordinary question is dismissed when its continuation ends.
          yield* server.eventually(
            child,
            (p) => p.runtimeRequests.find((r) => r.id === other)?.status === "resolved",
          );
        }
        const done = yield* server.eventually(parent, (p) => p.subagents[0]?.result != null);
        assert.lengthOf(done.runs, 1);
        assert.lengthOf(done.subagents, 1);
        assert.equal(done.subagents[0]?.status, "cancelled");
        assert.equal(done.subagents[0]?.completionDelivery?.state, "disposed");
        assert.equal((yield* status).status, "cancelled");
        // Neither the child nor parent may still be writing Git objects at teardown.
        yield* server.release;
        yield* server.eventually(child, (p) =>
          p.runs.every((run) => run.startedAt === null || run.checkpointId != null),
        );
        yield* server.eventually(parent, (p) => p.runs[0]?.checkpointId != null);
        assert.lengthOf((yield* parent).runs, 1);
        if (action === "parent Stop") {
          yield* engine.dispatch({
            type: "thread.archive",
            threadId,
            commandId: CommandId.make("archive-parent"),
          });
          assert.isNotNull((yield* parent).thread.archivedAt);
        }
      }).pipe(Effect.scoped, Effect.provide(taskMcp), Effect.provide(server.layer));
    }),
  30_000,
);

it.live(
  "task_status tells the parent only that the child awaits the person",
  () =>
    Effect.gen(function* () {
      const server = yield* restartedServer(2, undefined, undefined, true);
      yield* Effect.gen(function* () {
        const engine = yield* Orchestrator.OrchestratorV2;
        const mcp = yield* OrchestratorMcp.OrchestratorMcpService;
        yield* EffectWorker.runDaemon.pipe(Effect.forkScoped);
        const { childThreadId, childRun } = yield* delegate(server);
        assert.isTrue((yield* engine.getThreadShell(threadId))?.background);
        const { ask } = yield* askForPage(childThreadId, childRun.id);
        assert.isFalse((yield* engine.getThreadShell(threadId))?.background);
        yield* server.release;
        yield* server.eventually(
          engine.getThreadProjection(childThreadId),
          (p) => p.runs[0]?.checkpointId != null,
        );
        const taskId = (yield* engine.getThreadProjection(threadId)).subagents[0]!.id;
        const status = yield* mcp.taskStatus(parentScope, taskId);
        assert.include(status, {
          waitingFor: "person",
          hasPendingQuestion: false,
          summary: null,
          latestTerminalSummary: null,
        });
        assert.include(status.next, "person");
        assert.notMatch(status.next!, /page|tab/i);
        for (const privateText of [ask.instruction, ask.page.origin, '"page"', '"tab"'])
          assert.notInclude(JSON.stringify(status), privateText);
      }).pipe(Effect.scoped, Effect.provide(taskMcp), Effect.provide(server.layer));
    }),
  30_000,
);

it.live.each(["dismiss", "archive", "ordinary question"] as const)(
  "settles the original delegated task once when no page is waiting (%s)",
  (action) =>
    Effect.gen(function* () {
      const server = yield* restartedServer(2);
      yield* Effect.gen(function* () {
        const engine = yield* Orchestrator.OrchestratorV2;
        yield* EffectWorker.runDaemon.pipe(Effect.forkScoped);
        const { childThreadId, childRun } = yield* delegate(server);
        const { requestId } = yield* askForPage(childThreadId, childRun.id);
        yield* server.release;
        yield* server.eventually(
          engine.getThreadProjection(childThreadId),
          (p) => p.runs[0]?.checkpointId != null,
        );
        yield* engine.recoverDelegatedTasks;
        const parent = engine.getThreadProjection(threadId);
        const task = (yield* parent).subagents[0]!;
        assert.isNull(task.result);
        if (action === "ordinary question") {
          // A pending message-mode question without a page does not keep a finished child open.
          yield* makeOrdinaryQuestion(childThreadId, requestId);
          assert.isFalse(yield* engine.delegatedTaskResultPending(childThreadId));
          yield* engine.recoverDelegatedTasks;
        } else {
          const close = { threadId: childThreadId, commandId: CommandId.make(action) };
          yield* engine.dispatch(
            action === "dismiss"
              ? { ...close, type: "thread.user-input.dismiss", requestId }
              : { ...close, type: "thread.archive" },
          );
        }
        const done = yield* server.eventually(
          parent,
          (p) =>
            p.subagents[0]?.completionDelivery?.state === "delivered" &&
            p.runs[1]?.checkpointId != null,
        );
        assert.lengthOf(done.runs, 2);
        assert.lengthOf(done.subagents, 1);
        assert.include(done.subagents[0], { id: task.id, status: "completed", result: "Done" });
        assert.lengthOf((yield* engine.getThreadProjection(childThreadId)).runs, 1);
      }).pipe(Effect.scoped, Effect.provide(server.layer));
    }),
  30_000,
);

it.live.each(["written answer", "Browser return"] as const)(
  "a delegated page request resumes the child once after reopening SQLite (%s)",
  (source) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const directory = yield* fs.makeTempDirectoryScoped({ prefix: "page-restart-" });
      const path = yield* Path.Path;
      const database = SqlitePersistence.layerFromPath(path.join(directory, "state.sqlite")).pipe(
        Layer.provide(NodeServices.layer),
      );
      const before = yield* restartedServer(2, database);
      const { requestId, childThreadId, page, taskId } = yield* Effect.gen(function* () {
        const engine = yield* Orchestrator.OrchestratorV2;
        const reactor = yield* DelegatedTaskQuestionReactor.DelegatedTaskQuestionReactor;
        yield* EffectWorker.runDaemon.pipe(Effect.forkScoped);
        const { childThreadId, childRun } = yield* delegate(before);
        const page = {
          tabId: "tab",
          remoteBrowser: {
            tab: "tab",
            thread: childThreadId,
            browser: "firefox",
            worker: "worker",
            peer: "owner",
          },
          origin: "https://example.test",
          step: "code",
          field: "opaque",
          private: true,
        } as const;
        const ask = (id: string, route: RemoteBrowserDescriptor) =>
          engine.dispatch({
            type: "page_request.record",
            commandId: CommandId.make(id),
            threadId: childThreadId,
            runId: childRun.id,
            instruction: "Enter the code on the page",
            page: { ...page, tabId: route.tab, remoteBrowser: route },
          });
        const first = yield* ask("first-page", page.remoteBrowser);
        const firstRequest = (yield* engine.getThreadProjection(childThreadId)).runtimeRequests[0]!;
        const reopened = { ...page.remoteBrowser, tab: "reopened", worker: "new-worker" };
        const move = {
          type: "page_request.move",
          commandId: CommandId.make("move-page"),
          threadId: childThreadId,
          requestId: firstRequest.id,
          fromTabId: page.tabId,
          remoteBrowser: reopened,
        } as const;
        const wrongThread = yield* engine.dispatch({
          ...move,
          commandId: CommandId.make("wrong-route"),
          remoteBrowser: { ...reopened, thread: threadId },
        });
        assert.isEmpty(wrongThread.storedEvents);
        const moved = yield* engine.dispatch(move);
        assert.lengthOf(moved.storedEvents, 1);
        const event = moved.storedEvents[0]!.event;
        assert(event.type === "turn-item.updated" && event.payload.type === "user_input_request");
        assert.equal(event.payload.requestId, firstRequest.id);
        assert.deepEqual(event.payload.page, {
          ...page,
          tabId: reopened.tab,
          remoteBrowser: reopened,
        });
        const duplicate = yield* engine.dispatch({ ...move, commandId: CommandId.make("refresh") });
        assert.isEmpty(duplicate.storedEvents);
        const replacement = yield* ask("next-page", reopened);
        for (const { event } of [...first.storedEvents, ...replacement.storedEvents])
          yield* reactor.handle(event);
        const projection = yield* engine.getThreadProjection(childThreadId);
        assert.deepEqual(
          projection.runtimeRequests.map((r) => r.status),
          ["resolved", "pending"],
        );
        const requestId = projection.runtimeRequests[1]!.id;
        assert.isUndefined(Orchestrator.delegatedInputInterruptCommand(projection, requestId));
        assert.lengthOf((yield* engine.getThreadProjection(threadId)).messages, 1);
        const item = projection.turnItems.find(
          (item) => item.type === "user_input_request" && item.requestId === requestId,
        );
        assert(item?.type === "user_input_request");
        assert.deepEqual(item.page, { ...page, tabId: reopened.tab, remoteBrowser: reopened });
        assert.equal(item.responseMode, "message");
        const wire = Schema.encodeSync(OrchestrationV2TurnItemJson)(item);
        // The pre-page card schema ignores the extra key and still offers both ways to answer.
        const legacy = Schema.Struct({
          type: Schema.Literal("user_input_request"),
          requestId: RuntimeRequestId,
          questions: Schema.Array(OrchestrationV2UserInputQuestion),
          responseMode: Schema.optional(Schema.Literal("message")),
        });
        const decoded = Schema.decodeUnknownSync(legacy)(wire);
        assert.deepInclude(decoded.questions[0], {
          header: "Takeover",
          question: "Enter the code on the page",
          allowCustomAnswer: true,
        });
        const [answer] = decoded.questions[0]!.options;
        assert.equal(answer!.label, "The page is yours again");
        // Without a button to the page, a code can only be typed in private sign-in.
        assert.include(answer!.description, "choose Private sign-in there");
        assert.notProperty(decoded, "page");
        yield* Effect.flip(
          engine.dispatch({
            type: "runtime-request.respond",
            commandId: CommandId.make("agent-answer"),
            threadId: childThreadId,
            requestId,
            createdBy: "agent",
            creationSource: "mcp",
            answers: { takeover: "I can do it" },
          }),
        );
        yield* before.release;
        yield* before.eventually(engine.getThreadProjection(childThreadId), (p) =>
          p.runs.some((run) => run.status === "completed" && run.checkpointId !== null),
        );
        yield* engine.recoverDelegatedTasks;
        assert.isTrue(yield* engine.delegatedTaskResultPending(childThreadId));
        const parent = yield* engine.getThreadProjection(threadId);
        assert.lengthOf(parent.runs, 1);
        const [task] = parent.subagents;
        assert.isNull(task!.result);
        const child = yield* engine.getThreadProjection(childThreadId);
        assert.isFalse(child.providerSessions.some((session) => session.status === "stopped"));
        const close = engine.dispatch({
          type: "delegated_task.close",
          commandId: CommandId.make("agent-close"),
          parentThreadId: threadId,
          taskId: task!.id,
        });
        const error = yield* close.pipe(
          Effect.provideService(DispatchModeLimit, {
            runtimeMode: "full-access",
            interactionMode: "default",
          }),
          Effect.flip,
        );
        assert.equal(error._tag, "OrchestratorCommandRejectedError");
        return { requestId, childThreadId, page: item.page!, taskId: task!.id };
      }).pipe(
        Effect.scoped,
        Effect.provide(DelegatedTaskQuestionReactor.layer.pipe(Layer.provideMerge(before.layer))),
      );

      const after = yield* restartedServer(0, database);
      yield* Effect.gen(function* () {
        const engine = yield* Orchestrator.OrchestratorV2;
        yield* after.restart;
        const shell = yield* engine.getThreadShell(childThreadId);
        assert(shell);
        assert.deepEqual(subagentUserWait(shell), { id: requestId, waitsForInput: true });
        const pending = yield* engine.getThreadProjection(childThreadId);
        assert.isTrue(
          pending.turnItems.some(
            (item) =>
              item.type === "user_input_request" &&
              item.status === "waiting" &&
              item.page?.field === page.field,
          ),
        );
        const current = { ...page.remoteBrowser, tab: "current-tab" };
        const reopen = {
          type: "page_request.move",
          commandId: CommandId.make("reopen-after-restart"),
          threadId: childThreadId,
          requestId,
          fromTabId: page.tabId,
          remoteBrowser: current,
        } as const;
        yield* engine.dispatch(reopen);
        const answer = {
          type: "runtime-request.respond",
          commandId: CommandId.make("answer-page"),
          threadId: childThreadId,
          requestId,
          createdBy: "user",
          creationSource: "web",
          answers: { takeover: "I could not find the code" },
        } as const;
        const returned = {
          ...browserReturn(requestId),
          threadId: childThreadId,
          tabId: current.tab,
        };
        const response = source === "Browser return" ? returned : answer;
        yield* after.holdNext;
        yield* engine.dispatch(response);
        assert.isTrue((yield* engine.dispatch(response)).replayed);
        assert.isEmpty(
          (yield* engine.dispatch({ ...returned, commandId: CommandId.make("refresh-return") }))
            .storedEvents,
        );
        const afterAnswer = yield* engine.dispatch({
          ...reopen,
          commandId: CommandId.make("reopen-answered"),
          fromTabId: current.tab,
          remoteBrowser: { ...current, tab: "too-late" },
        });
        assert.isEmpty(afterAnswer.storedEvents);
        yield* Effect.flip(
          engine.dispatch({ ...answer, commandId: CommandId.make("other-device") }),
        );
        yield* after.received(
          childThreadId,
          source === "Browser return" ? "The page is yours again" : "I could not find the code",
        );
        yield* engine.recoverDelegatedTasks;
        assert.isNull((yield* engine.getThreadProjection(threadId)).subagents[0]?.result);
        yield* after.releaseNext;
        const resumed = yield* after.eventually(
          engine.getThreadProjection(childThreadId),
          (p) => p.runs[1]?.checkpointId != null,
        );
        assert.lengthOf(
          resumed.messages.filter(
            (message) => message.id === `async-answer:${requestId}` && message.createdBy === "user",
          ),
          1,
        );
        assert.lengthOf(resumed.runs, 2);
        assert.equal(resumed.runs[1]?.pageContinuationOfRunId, resumed.runs[0]?.id);
        const parent = yield* after.eventually(
          engine.getThreadProjection(threadId),
          (p) =>
            p.subagents[0]?.completionDelivery?.state === "delivered" &&
            p.runs[1]?.checkpointId != null,
        );
        assert.lengthOf(parent.runs, 2);
        assert.lengthOf(parent.subagents, 1);
        assert.include(parent.subagents[0], { id: taskId, status: "completed", result: "Done" });
        const prompts = (yield* after.turns).filter((turn) => turn.threadId === childThreadId);
        assert.lengthOf(prompts, 1);
        assert.include(prompts[0]!.text, "Page request for tab current-tab");
        assert.include(prompts[0]!.text, "preview_snapshot");
        assert.notInclude(prompts[0]!.text, "Enter the code on the page");
        assert.isNull((yield* engine.getThreadShell(childThreadId))?.pendingRuntimeRequest);
      }).pipe(Effect.scoped, Effect.provide(after.layer));
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  30_000,
);

// regression: any earlier interrupt of the parent's turn counted as a Stop of the subagent, so a
// subagent that had kept working silently ended at the next restart.
it.live(
  "continues a subagent that kept working after its parent's turn was interrupted",
  () =>
    Effect.gen(function* () {
      const server = yield* restartedServer(2);
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const { childThreadId } = yield* Effect.gen(function* () {
          yield* EffectWorker.runDaemon.pipe(Effect.forkScoped);
          const delegated = yield* delegate(server);
          yield* orchestrator.dispatch({
            type: "run.interrupt",
            commandId: CommandId.make("interrupt-parent"),
            threadId,
            runId: delegated.parentRun.id,
          });
          // Let the parent's Git capture finish before cutting the worker. Otherwise
          // recovery retries it while the temporary repository is being removed.
          yield* server.eventually(orchestrator.getThreadProjection(threadId), (projection) =>
            projection.runs.some(
              (run) => run.status === "interrupted" && run.checkpointId !== null,
            ),
          );
          return delegated;
        }).pipe(Effect.scoped);
        yield* server.restart;
        yield* server.received(childThreadId, "Continue where you left off");
        assert.equal((yield* server.turns).at(-1)?.threadId, childThreadId);
        yield* server.eventually(
          orchestrator.getThreadProjection(childThreadId),
          (p) => p.runs[1]?.checkpointId != null,
        );
      }).pipe(Effect.scoped, Effect.provide(server.layer));
    }),
  30_000,
);

// A Stop of the parent that had not reached its subagent when the server died must still hold.
it.live.each(
  (["had not begun", "waits for a retry", "gave up"] as const).flatMap((state) =>
    (["none", "queued", "starting"] as const).map((handback) => ({ state, handback })),
  ),
)(
  "does not continue a subagent when passing on its parent's Stop $state (hand-back = $handback)",
  ({ state, handback }) =>
    Effect.gen(function* () {
      const server = yield* restartedServer(2);
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const outbox = yield* EffectOutbox.EffectOutboxV2;
        const { childThreadId, childRun } = yield* Effect.gen(function* () {
          yield* EffectWorker.runDaemon.pipe(Effect.forkScoped);
          return yield* delegate(server);
        }).pipe(Effect.scoped);
        if (handback !== "none") {
          const { answer } = yield* askForPage(childThreadId, childRun.id);
          if (handback === "starting") yield* finishAskingTurn(server, childThreadId);
          yield* orchestrator.dispatch(answer);
          assert.equal(
            (yield* orchestrator.getThreadProjection(childThreadId)).runs[1]?.status,
            handback,
          );
        }
        yield* orchestrator.dispatch({
          type: "thread.stop",
          commandId: CommandId.make("stop-parent"),
          threadId,
        });
        if (state !== "had not begun") {
          const attempt = {
            effectId: "effect:stop-parent:delegated-tasks.stop",
            workerId: "lost-worker",
            error: "The subagent did not answer.",
          };
          // The parent's own interrupt comes first; both belong to the control lane.
          yield* outbox.claimNext({ workerId: attempt.workerId, lane: "control" }).pipe(
            Effect.flatMap((claimed) =>
              Option.isSome(claimed) && claimed.value.id !== attempt.effectId
                ? outbox.succeed({ effectId: claimed.value.id, workerId: attempt.workerId })
                : Effect.void,
            ),
            Effect.repeat({
              until: () =>
                outbox
                  .get(attempt.effectId)
                  .pipe(Effect.map(Option.exists((effect) => effect.status === "running"))),
              times: 5,
            }),
          );
          assert.isTrue(
            yield* state === "gave up"
              ? outbox.fail(attempt)
              : outbox.retry({ ...attempt, delayMs: 60_000 }),
          );
        }
        yield* server.restart;
        const delivered = state === "had not begun";
        if (delivered) {
          assert.equal(
            (yield* outbox.awaitSettled("effect:stop-parent:delegated-tasks.stop")).status,
            "succeeded",
          );
        }
        if (handback === "none")
          yield* server.eventually(
            outbox.get(`effect:restart-continuation:${childRun.id}`),
            Option.exists((effect) => effect.status === "succeeded"),
          );
        const { runs } = yield* orchestrator.getThreadProjection(childThreadId);
        assert.equal(runs[0]?.status, handback === "starting" ? "completed" : "cancelled");
        if (handback === "none") assert.lengthOf(runs, 1);
        else {
          // Recovery holds the answer until the parent's durable Stop reaches the child.
          assert.lengthOf(runs, 2);
          assert.equal(runs[1]?.status, delivered ? "cancelled" : "queued");
          if (!delivered) assert.isTrue(runs[1]?.queueHeld);
        }
      }).pipe(Effect.scoped, Effect.provide(server.layer));
    }),
  30_000,
);

it.live(
  "delegated continuation exposes CodexAppServerRequestError in task_status and timeline and retries on the same child",
  () =>
    Effect.gen(function* () {
      const server = yield* restartedServer(1, undefined, undefined, true);
      yield* Effect.gen(function* () {
        const engine = yield* Orchestrator.OrchestratorV2;
        const mcp = yield* OrchestratorMcp.OrchestratorMcpService;
        yield* EffectWorker.runDaemon.pipe(Effect.forkScoped);

        // Finish the parent first so the child result always wakes it in a new turn.
        // A separate user message could race that wake for the second provider turn.
        yield* server.holdNext;
        const { childThreadId } = yield* delegate(server);
        yield* server.releaseNext;
        const parent = engine.getThreadProjection(threadId);
        yield* server.eventually(parent, (projection) => projection.runs[0]?.checkpointId != null);

        // Keep the wake running while the parent retries the same child.
        yield* server.holdNext;
        yield* server.release;
        const child = engine.getThreadProjection(childThreadId);
        const initialChild = yield* server.eventually(
          child,
          (projection) =>
            projection.runs[0]?.status === "completed" && projection.runs[0]?.checkpointId != null,
        );
        const activeParent = yield* server.eventually(
          parent,
          (projection) => projection.providerTurns[1]?.status === "running",
        );
        assert.isTrue(activeParent.thread.background);
        const taskId = activeParent.subagents[0]!.id;
        const initialProviderThreadId = initialChild.runs[0]!.providerThreadId;

        // Fail the next turn start on the child with a CodexAppServerRequestError.
        server.failStartTurn.current = (turnInput) =>
          turnInput.threadId === childThreadId
            ? Effect.fail(
                new ProviderAdapter.ProviderAdapterTurnStartError({
                  driver: ProviderDriverKind.make("codex"),
                  threadId: turnInput.threadId,
                  providerThreadId: turnInput.providerThread.id,
                  runId: turnInput.runId,
                  cause: CodexAppServerRequestError.fromProtocolError(
                    { code: -32600, message: "thread session busy" },
                    "turn/start",
                    "req-retry-1",
                  ),
                }),
              )
            : Effect.void;

        const failedFollowup = yield* mcp.delegateTask(parentScope, {
          taskId,
          task: "retry follow-up 1",
          clientRequestId: "bh77-followup-1",
          mode: "wait",
        });
        const expectedMessage =
          "The provider could not start this turn (Codex `turn/start`, code -32600): thread session busy.";

        assert.equal(failedFollowup.status, "failed");
        assert.equal(failedFollowup.summary, expectedMessage);
        assert.isNull(failedFollowup.latestTerminalSummary);

        const failedStatus = yield* mcp.taskStatus(parentScope, failedFollowup.taskId);
        assert.equal(failedStatus.status, "failed");
        assert.equal(failedStatus.summary, expectedMessage);

        const failedChild = yield* child;
        assert.lengthOf(failedChild.runs, 2);
        const failedRun = failedChild.runs[1]!;
        assert.equal(failedRun.status, "failed");
        const errorItem = failedChild.turnItems.find(
          (item): item is Extract<typeof item, { readonly type: "error" }> =>
            item.runId === failedRun.id && item.type === "error",
        );
        assert.isDefined(errorItem);
        assert.equal(errorItem!.failure.message, expectedMessage);

        // Once the cause is cleared, a normal retry runs on the same child with its saved history and model.
        server.failStartTurn.current = undefined;
        const recoveredFollowup = yield* mcp.delegateTask(parentScope, {
          taskId,
          task: "retry follow-up 2",
          clientRequestId: "bh77-followup-2",
          mode: "wait",
        });

        assert.equal(recoveredFollowup.status, "completed");
        assert.equal(recoveredFollowup.childThreadId, childThreadId);

        const recoveredChild = yield* server.eventually(
          child,
          (projection) =>
            projection.runs.length === 3 &&
            projection.runs[2]?.status === "completed" &&
            projection.runs[2]?.checkpointId != null,
        );
        assert.equal(recoveredChild.runs[0]?.status, "completed");
        assert.equal(recoveredChild.runs[1]?.status, "failed");
        assert.equal(recoveredChild.runs[2]?.status, "completed");
        assert.equal(recoveredChild.runs[2]?.providerThreadId, initialProviderThreadId);
        assert.deepEqual(recoveredChild.runs[2]?.modelSelection, modelSelection);
        assert.deepEqual(recoveredChild.thread.modelSelection, modelSelection);

        yield* server.releaseNext;
        yield* server.eventually(parent, (projection) => projection.runs[1]?.checkpointId != null);
      }).pipe(Effect.scoped, Effect.provide(taskMcp), Effect.provide(server.layer));
    }),
  30_000,
);
