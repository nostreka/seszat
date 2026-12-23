import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderDriverKind,
  RuntimeRequestId,
  ThreadId,
} from "@seszat/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Ref from "effect/Ref";
import * as Schedule from "effect/Schedule";

import {
  type CapturedTurn,
  makeCapturingCodexAdapter,
} from "../../testkit/CapturingCodexAdapter.ts";
import { TEST_MODEL_SELECTION as modelSelection } from "../../testkit/PersistenceFixtures.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderRuntimeRecoveryService from "./ProviderRuntimeRecoveryService.ts";

const threadId = ThreadId.make("thread:cut");
const otherThreadId = ThreadId.make("thread:other");

/** A thread whose first turn is cut by a restart; every later turn ends at once. */
const restartedServer = Effect.gen(function* () {
  const turns = yield* Ref.make<ReadonlyArray<CapturedTurn>>([]);
  let held = false;
  const adapter = makeCapturingCodexAdapter(turns, {
    response: "Done",
    modelSelection,
    holdTurn: Effect.suspend(() => {
      if (held) return Effect.void;
      held = true;
      return Effect.never;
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
  });
  const send = Effect.fn(function* (id: ThreadId, text: string, from: "user" | "agent" | "server") {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    yield* orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(`send:${text}`),
      threadId: id,
      messageId: MessageId.make(`message:${text}`),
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
    yield* send(threadId, "first", "user");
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
  /** The startup phases that matter here, in their production order. */
  const restart = Effect.gen(function* () {
    const recovery = yield* ProviderRuntimeRecoveryService.ProviderRuntimeRecoveryService;
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    yield* recovery.recover;
    yield* orchestrator.recoverDelegatedTasks;
    yield* orchestrator.resumeQueuedRuns;
    yield* EffectWorker.runDaemon.pipe(Effect.forkScoped);
  });
  return { layer, duringRecovery, send, received, openApproval, cutFirstTurn, restart };
});

// regression: recovery cancelled every unsettled start once it was done, including the start of a
// turn sent while it ran, so that turn stayed `starting` for good.
it.live.each([threadId, otherThreadId])(
  "starts a turn that was sent while restart recovery was settling %s",
  (settling) =>
    Effect.gen(function* () {
      const server = yield* restartedServer;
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
      }).pipe(Effect.provide(server.layer));
    }).pipe(Effect.scoped),
  30_000,
);

// regression: a notice that started a turn before the thread's own continuation made that one skip
// itself, so the agent never heard that its turn was cut.
it.live(
  "tells a turn that overtakes the continuation to continue the cut turn",
  () =>
    Effect.gen(function* () {
      const server = yield* restartedServer;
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
      }).pipe(Effect.provide(server.layer));
    }).pipe(Effect.scoped),
  30_000,
);

// regression: a turn cut while it waited for an approval got no continuation, and recovery held the
// queue until a later turn completed, so nothing ever ran in the thread again.
it.live(
  "continues a turn that was waiting for an approval, then its queue",
  () =>
    Effect.gen(function* () {
      const server = yield* restartedServer;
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
      }).pipe(Effect.provide(server.layer));
    }).pipe(Effect.scoped),
  30_000,
);

// regression: a cut turn that gets no continuation never completes, so nothing released what an
// agent had queued behind it. What a person queued still waits for their review.
it.live.each(["cannot be planned", "is given up"] as const)(
  "starts an agent's queued message when a continuation %s",
  (reason) =>
    Effect.gen(function* () {
      const server = yield* restartedServer;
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
      }).pipe(Effect.provide(server.layer));
    }).pipe(Effect.scoped),
  30_000,
);
