import { assert, it } from "@effect/vitest";
import {
  CommandId,
  MessageId,
  type OrchestrationV2Run,
  ProviderInstanceId,
  ThreadId,
} from "@seszat/contracts";
import * as ProviderAdapter from "@seszat/provider-core/server/ProviderAdapter";
import * as Effect from "effect/Effect";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Schedule from "effect/Schedule";
import * as Stream from "effect/Stream";

import {
  type CapturedTurn,
  makeCapturingCodexAdapter,
} from "../../testkit/CapturingCodexAdapter.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import { scratchFolders } from "../peer/RemoteDelegation.testkit.ts";
import { ClaudeBackgroundWorkBlocksQueryReplacementError } from "./Adapters/ClaudeAdapter.ts";
import { BACKGROUND_WORK_WAIT_REASON } from "./BackgroundWorkWait.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";

const modelSelection = { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" };

// regression: a message sent while a background command ran failed and never reached the agent
it.live("queues a turn refused for background work and starts it once that work ends", () =>
  Effect.gen(function* () {
    const turns = yield* Ref.make<ReadonlyArray<CapturedTurn>>([]);
    let busy = false;
    let refusals = 0;
    const base = makeCapturingCodexAdapter(turns, { response: "Done", modelSelection });
    const adapter: ProviderAdapter.ProviderAdapter["Service"] = {
      ...base,
      openSession: (input) =>
        Effect.gen(function* () {
          const session = yield* base.openSession(input);
          // The fake ends a turn at once, before the server may be listening; keep its events.
          const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterEvent>();
          yield* session.events.pipe(
            Stream.runForEach((event) => Queue.offer(events, event)),
            Effect.forkScoped({ startImmediately: true }),
          );
          return {
            ...session,
            events: Stream.fromQueue(events),
            hasPendingBackgroundWork: Effect.sync(() => busy),
            hasPendingBackgroundWorkForThread: () => Effect.sync(() => busy),
            startTurn: (turn: ProviderAdapter.ProviderAdapterTurnInput) =>
              Effect.suspend(() => {
                // The turn the finished command wakes runs in the process that owned the command.
                if (turn.message.text === "wake") busy = false;
                if (!busy) return session.startTurn(turn);
                refusals += 1;
                return Effect.fail(
                  new ProviderAdapter.ProviderAdapterTurnStartError({
                    driver: session.driver,
                    threadId: turn.threadId,
                    providerThreadId: turn.providerThread.id,
                    runId: turn.runId,
                    cause: new ClaudeBackgroundWorkBlocksQueryReplacementError(),
                  }),
                );
              }),
          };
        }),
    };
    yield* Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const threadId = ThreadId.make("thread:background-wait");
      const send = (text: string) =>
        orchestrator.dispatch({
          type: "message.dispatch",
          commandId: CommandId.make(`command:${text}`),
          threadId,
          messageId: MessageId.make(`message:${text}`),
          text,
          attachments: [],
          dispatchMode: { type: "start_immediately" },
          createdBy: "user",
          creationSource: "web",
        });
      const awaitRun = (text: string, matches: (run: OrchestrationV2Run) => boolean) =>
        orchestrator.getThreadProjection(threadId).pipe(
          Effect.map(({ runs }) =>
            runs.find((run) => run.userMessageId === `message:${text}` && matches(run)),
          ),
          Effect.flatMap((run) =>
            run === undefined ? Effect.fail("waiting") : Effect.succeed(run),
          ),
          Effect.retry({ times: 400, schedule: Schedule.spaced("25 millis") }),
        );
      yield* orchestrator.dispatch({
        type: "thread.create",
        createdBy: "user",
        creationSource: "web",
        commandId: CommandId.make("command:create"),
        threadId,
        projectId: null,
        title: "Release",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        workspaceRoot: null,
        worktreePath: null,
      });
      yield* send("first");
      yield* awaitRun("first", (run) => run.status === "completed");

      busy = true;
      yield* send("wait for the fix");
      const waiting = yield* awaitRun(
        "wait for the fix",
        (run) => run.status === "queued" && run.resourceWaitReason === BACKGROUND_WORK_WAIT_REASON,
      );
      assert.equal(waiting.startedAt, null);
      yield* Effect.sleep("300 millis");
      assert.equal(refusals, 1);

      yield* send("wake");
      const delivered = yield* awaitRun("wait for the fix", (run) => run.status === "completed");
      assert.equal(delivered.resourceWaitReason, null);
      const projection = yield* orchestrator.getThreadProjection(threadId);
      assert.isFalse(projection.turnItems.some((item) => item.type === "error"));
      assert.deepEqual(
        (yield* Ref.get(turns)).map((turn) => turn.text),
        ["first", "wake", "wait for the fix"],
      );
    }).pipe(
      Effect.provide(
        ProviderReplayHarness.layerWithRegistry(
          { name: "background-wait" },
          ProviderAdapterRegistry.layerFromAdapters([adapter]),
          { managedFolders: scratchFolders },
        ),
      ),
    );
  }).pipe(Effect.scoped),
);
