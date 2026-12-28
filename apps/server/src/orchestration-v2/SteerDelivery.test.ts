import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  MessageId,
  type OrchestrationV2ThreadProjection,
  ProviderInstanceId,
  ProviderTurnId,
  ThreadId,
  TurnItemId,
} from "@seszat/contracts";
import * as ProviderAdapter from "@seszat/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Schedule from "effect/Schedule";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";

import {
  type CapturedTurn,
  makeCapturingCodexAdapter,
} from "../../testkit/CapturingCodexAdapter.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import { scratchFolders } from "../peer/RemoteDelegation.testkit.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import { buildBoundedThreadProjection } from "./threadHistoryPaging.ts";

const modelSelection = { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" };
const threadId = ThreadId.make("thread:steer-delivery");

/** The first turn runs until the test ends it. Its provider answers a steer only when told to. */
const makeProvider = Effect.fnUntraced(function* (options: {
  readonly reportsSteerReads: boolean;
  readonly answersSteers?: boolean;
}) {
  const turns = yield* Ref.make<ReadonlyArray<CapturedTurn>>([]);
  const steered: Array<string> = [];
  const firstTurn = yield* Deferred.make<{
    readonly turn: ProviderAdapter.ProviderAdapterTurnInput;
    readonly emit: (event: ProviderAdapter.ProviderAdapterEvent) => Effect.Effect<unknown>;
  }>();
  const finished = yield* Deferred.make<void>();
  const base = makeCapturingCodexAdapter(turns, {
    response: "Done",
    modelSelection,
    holdTurn: Ref.get(turns).pipe(
      Effect.flatMap((started) => (started.length === 1 ? Deferred.await(finished) : Effect.void)),
    ),
  });
  const adapter: ProviderAdapter.ProviderAdapter["Service"] = {
    ...base,
    openSession: (input) =>
      Effect.gen(function* () {
        const session = yield* base.openSession(input);
        const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
        yield* session.events.pipe(
          Stream.runForEach((event) => Queue.offer(events, event)),
          Effect.forkScoped({ startImmediately: true }),
        );
        return {
          ...session,
          events: Stream.fromQueue(events),
          providerSession: {
            ...session.providerSession,
            capabilities: {
              ...session.providerSession.capabilities,
              turns: {
                ...session.providerSession.capabilities.turns,
                reportsSteerReads: options.reportsSteerReads,
              },
            },
          },
          startTurn: (turn: ProviderAdapter.ProviderAdapterTurnInput) =>
            Deferred.succeed(firstTurn, {
              turn,
              emit: (event) => Queue.offer(events, event),
            }).pipe(Effect.andThen(session.startTurn(turn))),
          steerTurn: ({ message }: ProviderAdapter.ProviderAdapterSteerInput) =>
            Effect.suspend(() => {
              steered.push(message.text);
              return options.answersSteers === true ? Effect.void : Effect.never;
            }),
        };
      }),
  };
  return {
    turns: Ref.get(turns).pipe(Effect.map((all) => all.map((turn) => turn.text))),
    steered,
    finish: Deferred.succeed(finished, undefined),
    fail: Deferred.await(firstTurn).pipe(
      Effect.flatMap(({ turn, emit }) =>
        emit({
          type: "turn.terminal",
          driver: base.driver,
          providerThreadId: turn.providerThread.id,
          providerTurnId: ProviderTurnId.make(`provider-turn:${turn.threadId}:1`),
          runOrdinal: 1,
          status: "failed",
          failure: {
            class: "provider_error",
            message: "The provider failed.",
            code: null,
            retryable: null,
          },
          failureItemOrdinal: 199,
          threadDisposition: "reusable",
        }),
      ),
    ),
    workOn: Effect.fnUntraced(function* () {
      const { turn, emit } = yield* Deferred.await(firstTurn);
      const now = yield* DateTime.now;
      yield* emit({
        type: "turn_item.updated",
        driver: base.driver,
        turnItem: {
          id: TurnItemId.make("turn-item:before-read"),
          threadId: turn.threadId,
          runId: turn.runId,
          nodeId: turn.rootNodeId,
          providerThreadId: turn.providerThread.id,
          providerTurnId: ProviderTurnId.make(`provider-turn:${turn.threadId}:1`),
          nativeItemRef: null,
          parentItemId: null,
          ordinal: 150,
          status: "completed",
          title: null,
          startedAt: now,
          completedAt: now,
          updatedAt: now,
          type: "assistant_message",
          messageId: MessageId.make("message:before-read"),
          text: "Before reading",
          streaming: false,
        },
      });
    }),
    read: Effect.fnUntraced(function* (text: string) {
      const { turn, emit } = yield* Deferred.await(firstTurn);
      yield* emit({
        type: "steer.updated",
        driver: base.driver,
        threadId: turn.threadId,
        runId: turn.runId,
        messageId: MessageId.make(`message:${text}`),
        status: "completed",
        atPromptStart: true,
      });
    }),
    adapter,
  };
});

const server = (
  adapter: ProviderAdapter.ProviderAdapter["Service"],
  options: ProviderReplayHarness.ProviderReplayLayerOptions = {},
) =>
  ProviderReplayHarness.layerWithRegistry(
    { name: "steer-delivery" },
    ProviderAdapterRegistry.layerFromAdapters([adapter]),
    { managedFolders: scratchFolders, ...options },
  );

const send = Effect.fnUntraced(function* (text: string) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  return yield* orchestrator.dispatch({
    type: "message.dispatch",
    commandId: CommandId.make(`command:${text}`),
    threadId,
    messageId: MessageId.make(`message:${text}`),
    text,
    attachments: [],
    dispatchMode: { type: "start_immediately" },
    deliveryIntent: "auto",
    createdBy: "user",
    creationSource: "web",
  });
});

const until = Effect.fnUntraced(function* (
  matches: (projection: OrchestrationV2ThreadProjection) => boolean,
) {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  return yield* orchestrator.getThreadProjection(threadId).pipe(
    Effect.filterOrFail(matches, () => "waiting" as const),
    Effect.retry({ times: 400, schedule: Schedule.spaced("25 millis") }),
  );
});

const startWork = Effect.fnUntraced(function* () {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  yield* orchestrator.dispatch({
    type: "thread.create",
    createdBy: "user",
    creationSource: "web",
    commandId: CommandId.make("command:create"),
    threadId,
    projectId: null,
    title: "Steer",
    modelSelection,
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    workspaceRoot: null,
    worktreePath: null,
  });
  yield* send("work");
  const { runs } = yield* until((p) => p.providerTurns.some((turn) => turn.status === "running"));
  return runs[0]!.id;
});

/** Leaves "held" with the provider and "queued" behind it, never sent. */
const steerTwice = Effect.fnUntraced(function* (steered: ReadonlyArray<string>) {
  const runId = yield* startWork();
  yield* send("held");
  yield* Effect.suspend(() =>
    steered.length === 1 ? Effect.void : Effect.fail("waiting" as const),
  ).pipe(Effect.retry({ times: 400, schedule: Schedule.spaced("25 millis") }));
  yield* send("queued");
  return runId;
});

const itemOf = (projection: OrchestrationV2ThreadProjection, text: string) =>
  projection.turnItems.find((item) => item.type === "user_message" && item.text === text);

const itemFrom = (result: Orchestrator.OrchestratorV2DispatchResult) =>
  result.storedEvents.flatMap(({ event }) =>
    event.type === "turn-item.updated" && event.payload.type === "user_message"
      ? [[event.payload.status, event.payload.completedAt === null]]
      : [],
  );

// Clients keep an unread steer by the composer, so it must not read as delivered even briefly.
it.live("a steer is unread from acceptance and then stands where the agent read it", () =>
  Effect.gen(function* () {
    const provider = yield* makeProvider({ reportsSteerReads: true, answersSteers: true });
    yield* Effect.gen(function* () {
      yield* startWork();
      assert.deepEqual(itemFrom(yield* send("steer")), [["pending", true]]);
      yield* provider.workOn();
      yield* until((p) => p.turnItems.some((item) => item.type === "assistant_message"));
      // A client that opens the thread late still gets it, however much work followed.
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const { projection } = buildBoundedThreadProjection({
        ...(yield* orchestrator.getThreadSnapshotWindow(threadId, { rowLimit: 1 })),
        policy: { maxRawTurns: 1, maxItems: 1, maxEncodedBytes: 1_048_576 },
      });
      assert.isUndefined(
        projection.visibleTurnItems.find(({ item }) => item.type === "user_message"),
      );
      assert.equal(itemOf(projection, "steer")?.status, "pending");
      yield* provider.read("steer");
      const read = yield* until((p) => itemOf(p, "steer")?.status === "completed");
      assert.deepEqual(
        read.turnItems
          .toSorted((left, right) => left.ordinal - right.ordinal)
          .flatMap((item) => ("text" in item ? [item.text] : [])),
        ["work", "Before reading", "steer"],
      );
    }).pipe(Effect.provide(server(provider.adapter)));
  }).pipe(Effect.scoped),
);

it.live("a steer counts as delivered at once when the provider reports no reads", () =>
  Effect.gen(function* () {
    const provider = yield* makeProvider({ reportsSteerReads: false, answersSteers: true });
    yield* Effect.gen(function* () {
      yield* startWork();
      assert.deepEqual(itemFrom(yield* send("steer")), [["completed", false]]);
    }).pipe(Effect.provide(server(provider.adapter)));
  }).pipe(Effect.scoped),
);

it.live("sends a steer once as the next turn when the turn completes without reading it", () =>
  Effect.gen(function* () {
    const provider = yield* makeProvider({ reportsSteerReads: true, answersSteers: true });
    yield* Effect.gen(function* () {
      yield* startWork();
      yield* send("steer");
      yield* provider.finish;
      yield* until((p) =>
        p.runs.some((run) => run.userMessageId === "message:steer" && run.status === "completed"),
      );
      assert.deepEqual(yield* provider.turns, ["work", "steer"]);
    }).pipe(Effect.provide(server(provider.adapter)));
  }).pipe(Effect.scoped),
);

for (const reportsSteerReads of [false, true]) {
  const provided = reportsSteerReads ? "(reads reported)" : "(no reads reported)";
  it.live(`says that Stop dropped a steer the provider never got ${provided}`, () =>
    Effect.gen(function* () {
      const provider = yield* makeProvider({ reportsSteerReads });
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const runId = yield* steerTwice(provider.steered);
        yield* orchestrator.dispatch({
          type: "run.interrupt",
          commandId: CommandId.make("command:stop"),
          threadId,
          runId,
        });
        const stopped = yield* until((p) => itemOf(p, "queued")?.status === "cancelled");
        assert.isTrue(
          stopped.turnItems.some(
            (item) => item.type === "system_notice" && item.message.includes('"queued"'),
          ),
        );
        assert.deepEqual(provider.steered, ["held"]);
        assert.deepEqual(yield* provider.turns, ["work"]);
      }).pipe(Effect.provide(server(provider.adapter)));
    }).pipe(Effect.scoped),
  );

  it.live(`sends a steer the failed turn never got once, as the next turn ${provided}`, () =>
    Effect.gen(function* () {
      const provider = yield* makeProvider({ reportsSteerReads });
      yield* Effect.gen(function* () {
        yield* steerTwice(provider.steered);
        yield* provider.fail;
        const queued = (p: OrchestrationV2ThreadProjection) =>
          p.runs.filter((run) => run.userMessageId === "message:queued");
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        // A failed turn holds the messages behind it until a person continues.
        yield* until((p) => queued(p)[0]?.queueHeld === true);
        yield* orchestrator.dispatch({
          type: "queue.resume",
          commandId: CommandId.make("command:resume"),
          threadId,
        });
        yield* until((p) => queued(p)[0]?.status === "completed");
        // Its own turn ending must not send it again.
        yield* send("after");
        const done = yield* until((p) =>
          p.runs.some((run) => run.userMessageId === "message:after" && run.status === "completed"),
        );
        assert.lengthOf(queued(done), 1);
        assert.deepEqual(
          yield* provider.turns,
          // A provider that reports reads never said it read "held" either.
          reportsSteerReads ? ["work", "held", "queued", "after"] : ["work", "queued", "after"],
        );
        assert.deepEqual(provider.steered, ["held"]);
      }).pipe(Effect.provide(server(provider.adapter)));
    }).pipe(Effect.scoped),
  );

  it.live(`keeps a steer that a server restart caught before it was sent ${provided}`, () =>
    Effect.gen(function* () {
      const database = Layer.succeedContext(
        yield* Layer.build(SqlitePersistence.layerMemory.pipe(Layer.provide(NodeServices.layer))),
      );
      const before = yield* makeProvider({ reportsSteerReads });
      yield* steerTwice(before.steered).pipe(
        Effect.provide(server(before.adapter, { databaseLayer: database })),
      );
      const after = yield* makeProvider({ reportsSteerReads });
      const restarted = yield* until((p) =>
        p.runs.some((run) => run.userMessageId === "message:queued"),
      ).pipe(
        Effect.provide(server(after.adapter, { databaseLayer: database, recoverOnStartup: true })),
      );
      assert.lengthOf(
        restarted.runs.filter((run) => run.userMessageId === "message:queued"),
        1,
      );
      assert.deepEqual(before.steered, ["held"]);
    }).pipe(Effect.scoped),
  );
}

it.live("does not send an old lost steer into a conversation that moved on", () =>
  Effect.gen(function* () {
    const database = yield* Layer.build(
      SqlitePersistence.layerMemory.pipe(Layer.provide(NodeServices.layer)),
    );
    const databaseLayer = Layer.succeedContext(database);
    const managedFolders = Layer.succeedContext(yield* Layer.build(scratchFolders));
    const markClaimed = (attempts: number) =>
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* sql`UPDATE orchestration_v2_effect_outbox SET attempt_count = ${attempts}
          WHERE json_extract(payload_json, '$.messageId') = 'message:queued'`;
      }).pipe(Effect.provideContext(database));
    const first = yield* makeProvider({ reportsSteerReads: false });
    yield* steerTwice(first.steered).pipe(
      Effect.provide(server(first.adapter, { databaseLayer, managedFolders })),
    );
    // Servers before this recovery left such a steer behind and went on.
    yield* markClaimed(1);
    const second = yield* makeProvider({ reportsSteerReads: false });
    yield* send("after").pipe(
      Effect.andThen(
        // Until the provider has the turn, a restart puts it back in the queue.
        until((p) => {
          const run = p.runs.find((candidate) => candidate.userMessageId === "message:after");
          return p.providerTurns.some(
            (turn) => turn.status === "running" && turn.runAttemptId === run?.activeAttemptId,
          );
        }),
      ),
      Effect.provide(
        server(second.adapter, { databaseLayer, managedFolders, recoverOnStartup: true }),
      ),
    );
    yield* markClaimed(0);
    const third = yield* makeProvider({ reportsSteerReads: false });
    const { runs } = yield* send("last").pipe(
      Effect.andThen(until((p) => p.runs.some((run) => run.userMessageId === "message:last"))),
      Effect.provide(
        server(third.adapter, { databaseLayer, managedFolders, recoverOnStartup: true }),
      ),
    );
    assert.isFalse(runs.some((run) => run.userMessageId === "message:queued"));
  }).pipe(Effect.scoped),
);
