import { execFileSync } from "node:child_process";
import {
  cpSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  realpathSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { NodeServices } from "@effect/platform-node";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import {
  ANTIGRAVITY_DEFAULT_MODEL,
  CommandId,
  EnvironmentId,
  MessageId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ThreadId,
} from "@seszat/contracts";
import * as IdAllocator from "@seszat/provider-core/server/IdAllocator";
import { ContextHandoffBackgroundWorkError } from "@seszat/provider-core/server/failure";
import * as ProviderContinuationRequests from "@seszat/provider-core/server/ProviderContinuationRequests";
import * as ProviderHost from "@seszat/provider-core/server/ProviderHost";
import { PULL_REQUEST_LINKING_INSTRUCTIONS } from "@seszat/provider-core/server/runtimeInstructions";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";
import { TestClock } from "effect/testing";

import * as ServerConfig from "../config.ts";
import { ServerEnvironmentIdentity } from "../environment/ServerEnvironment.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { SourceRecordingLive } from "../sourceRecording/runtimeLayer.ts";
import { withCheckpointRestoreReservation } from "../workspace/workspaceLease.ts";
import { makeAntigravityAdapter } from "./Adapters/AntigravityAdapter.ts";
import * as ProjectService from "../project/ProjectService.ts";
import { makeFakeAgy } from "./Adapters/AntigravityAdapter.testkit.ts";
import * as ApplicationAgents from "./ApplicationAgents.ts";
import * as LocalGuidance from "./LocalGuidance.ts";
import * as Orchestrator from "./Orchestrator.ts";
import { OwnerInstructionsReadError } from "./OwnerInstructions.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";

const instanceId = ProviderInstanceId.make("antigravity");
const threadId = ThreadId.make("thread:antigravity-owner-rules");
const rulesA = "## Rules\nAlways answer in Polish.";
const rulesB = "## Rules\nAlways answer in English.";

/**
 * An Antigravity thread on the full orchestrator over a stubbed `agy acp`, whose owner
 * instructions the test sets before each turn.
 */
const antigravityThread = (
  name: string,
  options: Pick<
    ProviderReplayHarness.ProviderReplayLayerOptions,
    "conversationContext" | "projectService" | "settings" | "sourceRecording"
  > = {},
) => {
  const fakeAgy = makeFakeAgy({ appendsSystemPrompt: true });
  const missingRead = Deferred.makeUnsafe<void>();
  const rules: { current: string | undefined | OwnerInstructionsReadError } = {
    current: undefined,
  };
  const registry = ProviderAdapterRegistry.layerFromAdaptersEffect(
    Effect.gen(function* () {
      const adapter = yield* makeAntigravityAdapter({
        instanceId,
        selfInvocation: { command: process.execPath, args: [] } as never,
        makeRuntime: fakeAgy.makeRuntime,
        withProcess: (_stop, task) => task,
        defaultModel: Effect.succeed(undefined),
        continuationRequests: yield* ProviderContinuationRequests.ProviderContinuationRequests,
      });
      return [adapter];
    }),
  ).pipe(
    Layer.provide(
      Layer.mergeAll(
        IdAllocator.layer.pipe(Layer.provide(NodeCrypto.layerSecureRandom)),
        NodeCrypto.layerSecureRandom,
        Layer.succeed(ProviderHost.ProviderHost, {
          paths: { attachmentsDir: "/tmp/seszat-antigravity-rules/attachments" },
          resolveAttachmentPath: () => null,
        } as unknown as ProviderHost.ProviderHost["Service"]),
        NodeServices.layer,
      ),
    ),
  );
  const layer = Layer.mergeAll(
    ApplicationAgents.layer,
    ProviderReplayHarness.layerWithRegistry({ name }, registry, {
      ...options,
      databaseLayer: SqlitePersistence.layerMemory,
      runContinuationWorker: true,
      settings: {
        ...options.settings,
        // Continuation runs only start on an enabled instance.
        ...ProviderReplayHarness.enabledInstanceSettings({
          driver: ProviderDriverKind.make("antigravity"),
          modelSelection: { instanceId },
        }),
      },
      ownerInstructions: {
        forOwner: () =>
          rules.current instanceof OwnerInstructionsReadError
            ? Deferred.succeed(missingRead, undefined).pipe(
                Effect.andThen(Effect.fail(rules.current)),
              )
            : Effect.succeed(rules.current),
      },
    }),
    SqlitePersistence.layerMemory,
  );

  const start = Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const sql = yield* SqlClient.SqlClient;
    yield* orchestrator.dispatch({
      type: "thread.create",
      commandId: CommandId.make("create"),
      threadId,
      projectId: ProjectId.make("project:antigravity-owner-rules"),
      workspaceRoot: null,
      title: "Owner rules",
      modelSelection: { instanceId, model: ANTIGRAVITY_DEFAULT_MODEL },
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });

    // Waits until the thread's `count`th run has ended and returns it.
    // Use both an iteration floor and a wall-clock deadline so idle event-loop turns during
    // async I/O on loaded CI runners cannot exhaust the wait before a run finishes.
    const ended = Effect.fn(function* (count: number) {
      const deadlineAt = performance.now() + 30_000;
      for (let tick = 0; tick <= 600 || performance.now() < deadlineAt; tick++) {
        const projection = yield* orchestrator.getThreadProjection(threadId);
        const run = projection.runs[count - 1];
        if (
          (run?.status === "completed" && run.checkpointId !== null) ||
          (run !== undefined && ["failed", "cancelled", "interrupted"].includes(run.status))
        ) {
          const providerThread = projection.providerThreads.find(
            (candidate) => candidate.id === run.providerThreadId,
          );
          const message = projection.messages.find(
            (candidate) => candidate.id === run.userMessageId,
          );
          return { projection, run, message, nativeId: providerThread?.nativeThreadRef?.nativeId };
        }
        if (run?.status === "running" || tick % 5 === 0) {
          yield* TestClock.adjust("100 millis");
        }
        yield* Effect.promise(() => new Promise<void>((resolve) => setTimeout(resolve, 10)));
      }
      const projection = yield* orchestrator.getThreadProjection(threadId);
      const run = projection.runs[count - 1];
      return assert.fail(
        `Run ${count} did not end (status=${run?.status ?? "missing"}, checkpointId=${run?.checkpointId ?? "null"}, runs=${projection.runs.length})`,
      );
    });

    let sent = 0;
    // Sends the next message under `next` owner instructions and waits for the run to end.
    const dispatch = Effect.fn(function* (next: typeof rules.current) {
      rules.current = next;
      sent += 1;
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(`send:${sent}`),
        threadId,
        messageId: MessageId.make(`message:${sent}`),
        text: `Question ${sent}`,
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
      });
      return yield* ended((yield* orchestrator.getThreadProjection(threadId)).runs.length);
    });
    const send = Effect.fn(function* (next: string | undefined) {
      const turn = yield* dispatch(next);
      assert.equal(turn.run.status, "completed", `Turn ${sent}`);
      return turn;
    });

    // agy replies after its turn settled, which wakes the thread under `next` owner instructions.
    const wake = Effect.fn(function* (
      next: string | undefined,
      nativeId: string,
      agy?: (typeof fakeAgy.agys)[number],
    ) {
      rules.current = next;
      const runs = (yield* orchestrator.getThreadProjection(threadId)).runs.length;
      yield* (agy ?? fakeAgy.agys.at(-1)!).reply!(nativeId, "Done in the background.");
      return yield* ended(runs + 1);
    });

    const revisionOf = (nativeId: string | null | undefined) =>
      LocalGuidance.nativeRevision(sql, nativeId ?? "");
    const waitingTurn = Effect.gen(function* () {
      const turn = yield* dispatch(missingProfile).pipe(Effect.forkScoped);
      yield* Deferred.await(missingRead);
      yield* TestClock.adjust("60 seconds");
      assert.equal((yield* orchestrator.getThreadProjection(threadId)).runs[0]?.status, "starting");
      assert.isEmpty(fakeAgy.agys);
      return turn;
    });
    return { send, wake, revisionOf, dispatch, rules, orchestrator, waitingTurn, sql };
  });
  return { fakeAgy, layer, start };
};

// agy 1.5.28 stacks a different append onto a resumed session's system prompt, so an Antigravity
// native session must carry one set of owner instructions for its whole life: unchanged ones
// keep it, and changed or withdrawn ones move the thread to a fresh session with its history.
it.effect(
  "moves an Antigravity thread to a fresh native session when its owner instructions change",
  () => {
    const { fakeAgy, layer, start } = antigravityThread("antigravity-owner-rules");
    return Effect.gen(function* () {
      const { send, revisionOf } = yield* start;

      // The first turn opens a session carrying the rules and keys it by their digest.
      const first = yield* send(rulesA);
      assert.equal(first.nativeId, "agy-session-1");
      assert.equal(
        yield* revisionOf(first.nativeId),
        LocalGuidance.ownerInstructionsRevision(rulesA),
      );

      // Unchanged rules keep the session and its agy process.
      const second = yield* send(rulesA);
      assert.equal(second.nativeId, "agy-session-1");
      assert.equal(fakeAgy.agys.length, 1);

      // Edited rules move the thread to a fresh session from a new agy, never a resume of the old
      // one, and carry the conversation over in a recovery handoff.
      const edited = yield* send(rulesB);
      assert.equal(edited.nativeId, "agy-session-2");
      assert.equal(
        yield* revisionOf(edited.nativeId),
        LocalGuidance.ownerInstructionsRevision(rulesB),
      );
      const editedAgy = fakeAgy.agys.at(-1)!;
      assert.equal(editedAgy.append, `${rulesB}\n\n${PULL_REQUEST_LINKING_INSTRUCTIONS}`);
      assert.deepEqual(editedAgy.created, ["agy-session-2"]);
      assert.notInclude(editedAgy.resumed, "agy-session-1");
      assert.include(editedAgy.prompts[0]!, "Question 1");
      assert.isTrue(
        edited.projection.contextHandoffs.some(
          (handoff) => handoff.delivery?.nativeThreadId === "agy-session-2",
        ),
      );

      // Withdrawn rules (a guest's turn, revoked access) do the same, without any rules.
      const withdrawn = yield* send(undefined);
      assert.equal(withdrawn.nativeId, "agy-session-3");
      assert.isUndefined(yield* revisionOf(withdrawn.nativeId));
      const withdrawnAgy = fakeAgy.agys.at(-1)!;
      assert.equal(withdrawnAgy.append, PULL_REQUEST_LINKING_INSTRUCTIONS);
      assert.deepEqual(withdrawnAgy.created, ["agy-session-3"]);
      assert.deepEqual(withdrawnAgy.resumed, []);
    }).pipe(Effect.provide(layer));
  },
);

// A wake agy still owes must drain in the session that owes it even after an owner edit, or it
// stays buffered and every later turn fails on pending work; the next turn then moves on.
it.effect("drains a wake in its session after an owner edit, then moves to a fresh one", () => {
  const { fakeAgy, layer, start } = antigravityThread("antigravity-owner-rules-wake");
  return Effect.gen(function* () {
    const { send, wake } = yield* start;
    yield* send(rulesA);

    const drained = yield* wake(rulesB, "agy-session-1");
    assert.equal(drained.run.status, "completed");
    assert.include(drained.message, { createdBy: "agent", creationSource: "provider" });
    assert.equal(drained.nativeId, "agy-session-1");
    assert.equal(fakeAgy.agys.length, 1);

    const next = yield* send(rulesB);
    assert.equal(next.nativeId, "agy-session-2");
    assert.equal(fakeAgy.agys.at(-1)?.append, `${rulesB}\n\n${PULL_REQUEST_LINKING_INSTRUCTIONS}`);
  }).pipe(Effect.provide(layer));
});

// Withdrawn owner instructions (a guest's or revoked turn) never continue in a session that
// carries them, not even to drain a wake.
it.effect("never drains a wake in an owner-instructed session once the rules are withdrawn", () => {
  const { fakeAgy, layer, start } = antigravityThread("antigravity-owner-rules-withdrawn-wake");
  return Effect.gen(function* () {
    const { send, wake } = yield* start;
    yield* send(rulesA);

    const refused = yield* wake(undefined, "agy-session-1");
    assert.notEqual(refused.run.status, "completed");
    assert.equal(fakeAgy.agys.length, 1);
    assert.equal(fakeAgy.agys[0]?.prompts.length, 1);
  }).pipe(Effect.provide(layer));
});

// regression: a wake run refused at turn start ended unstarted and left the adapter's wake latch
// set, so no later reply agy sent after its turn ever woke the thread again.
it.effect("wakes the thread again after a refused wake run", () => {
  const { layer, start } = antigravityThread("antigravity-owner-rules-wake-after-refusal");
  return Effect.gen(function* () {
    const { send, wake } = yield* start;
    yield* send(rulesA);

    const refused = yield* wake(undefined, "agy-session-1");
    assert.notEqual(refused.run.status, "completed");

    const drained = yield* wake(rulesA, "agy-session-1");
    assert.equal(drained.run.status, "completed");
    assert.equal(drained.nativeId, "agy-session-1");
  }).pipe(Effect.provide(layer));
});

// regression: a wake owed by an uninstructed session (or one whose guidance binding is absent)
// must drain in that session instead of failing with ContextHandoffBackgroundWorkError when owner
// instructions are active; the next user turn then moves to a fresh session.
it.effect(
  "drains a wake in an uninstructed session after owner instructions are added, then moves to a fresh one",
  () => {
    const { fakeAgy, layer, start } = antigravityThread("antigravity-uninstructed-wake");
    return Effect.gen(function* () {
      const { send, wake, revisionOf } = yield* start;
      const first = yield* send(undefined);
      assert.equal(first.nativeId, "agy-session-1");
      assert.isUndefined(yield* revisionOf(first.nativeId));

      const drained = yield* wake(rulesA, "agy-session-1");
      assert.equal(drained.run.status, "completed");
      assert.include(drained.message, { createdBy: "agent", creationSource: "provider" });
      assert.equal(drained.nativeId, "agy-session-1");
      assert.equal(fakeAgy.agys.length, 1);

      const next = yield* send(rulesA);
      assert.equal(next.nativeId, "agy-session-2");
      assert.equal(
        fakeAgy.agys.at(-1)?.append,
        `${rulesA}\n\n${PULL_REQUEST_LINKING_INSTRUCTIONS}`,
      );
    }).pipe(Effect.provide(layer));
  },
);

// regression: a real fresh-session handoff while background work is still pending remains rejected
// with ContextHandoffBackgroundWorkError, while the owed wake itself can still drain and unblock it.
it.effect(
  "still rejects a fresh-session handoff while background work is pending, then unblocks after the wake drains",
  () => {
    const { fakeAgy, layer, start } = antigravityThread("antigravity-handoff-background-work");
    return Effect.gen(function* () {
      const { send, dispatch, wake, sql } = yield* start;
      yield* send(rulesA);

      // A withdrawn wake leaves the reply buffered on agy-session-1.
      const refusedWake = yield* wake(undefined, "agy-session-1");
      assert.notEqual(refusedWake.run.status, "completed");

      // A user turn that requires a fresh session is still rejected with ContextHandoffBackgroundWorkError.
      const refusedHandoff = yield* dispatch(rulesB);
      assert.equal(refusedHandoff.run.status, "failed");
      assert.equal(
        refusedHandoff.projection.turnItems.findLast((item) => item.type === "error")?.failure
          .message,
        new ContextHandoffBackgroundWorkError().message,
      );
      assert.equal(fakeAgy.agys.length, 1);

      // Clear the guidance binding to also exercise a session whose native binding was absent.
      yield* sql`DELETE FROM guidance_sessions WHERE native_id = 'agy-session-1'`;

      // The owed wake drains in agy-session-1 even without a stored guidance binding.
      const drained = yield* wake(rulesB, "agy-session-1");
      assert.equal(drained.run.status, "completed");
      assert.equal(drained.nativeId, "agy-session-1");
      assert.equal(fakeAgy.agys.length, 1);

      // Once drained, the next user turn moves cleanly to a fresh session.
      const next = yield* send(rulesB);
      assert.equal(next.nativeId, "agy-session-2");
    }).pipe(Effect.provide(layer));
  },
);

// regression: a wake run sends no prompt, so a pending merge-back handoff on the resumed session
// must neither rotate/fail the wake nor be dropped before the next user prompt receives it.
it.effect(
  "defers a pending merge-back handoff across a wake and delivers it to the next user prompt",
  () => {
    const { fakeAgy, layer, start } = antigravityThread("antigravity-wake-defers-merge-back");
    return Effect.gen(function* () {
      const { send, wake, orchestrator } = yield* start;
      const first = yield* send(rulesA);
      const parentAgy = fakeAgy.agys[0]!;
      const forkThreadId = ThreadId.make("thread:antigravity-wake-fork");
      yield* orchestrator.dispatch({
        type: "thread.fork",
        commandId: CommandId.make("fork:1"),
        sourceThreadId: threadId,
        targetThreadId: forkThreadId,
        sourcePoint: { type: "run", runId: first.run.id },
        title: "Fork",
        createdBy: "user",
        creationSource: "web",
      });
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("fork-send:1"),
        threadId: forkThreadId,
        messageId: MessageId.make("fork-message:1"),
        text: "Fork discovery: remember-this-detail",
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
      });
      let forkRunId = "";
      for (let tick = 0; tick < 300; tick++) {
        const forkProjection = yield* orchestrator.getThreadProjection(forkThreadId);
        const forkRun = forkProjection.runs[0];
        if (forkRun?.status === "completed" && forkRun.checkpointId !== null) {
          forkRunId = forkRun.id;
          break;
        }
        yield* TestClock.adjust("100 millis");
        yield* Effect.promise(() => new Promise<void>((resolve) => setTimeout(resolve, 10)));
      }
      assert.isNotEmpty(forkRunId, "Fork run did not complete");

      yield* orchestrator.dispatch({
        type: "thread.merge_back",
        commandId: CommandId.make("merge-back:1"),
        sourceThreadId: forkThreadId,
        targetThreadId: threadId,
        sourcePoint: { type: "run", runId: forkRunId as never },
        createdBy: "user",
        creationSource: "web",
      });

      // Wake drains on the parent session without prompting or dropping the merge-back handoff.
      const promptsBeforeWake = parentAgy.prompts.length;
      const drained = yield* wake(rulesA, "agy-session-1", parentAgy);
      assert.equal(drained.run.status, "completed");
      assert.equal(drained.nativeId, "agy-session-1");
      assert.equal(parentAgy.prompts.length, promptsBeforeWake);

      // The next user prompt on the parent session receives the deferred merge-back context.
      const next = yield* send(rulesA);
      assert.equal(next.run.status, "completed");
      assert.equal(next.nativeId, "agy-session-1");
      assert.include(parentAgy.prompts.at(-1) ?? "", "Fork discovery: remember-this-detail");
    }).pipe(Effect.provide(layer));
  },
);

const missingProfile = new OwnerInstructionsReadError({
  path: "/home/owner/.agents/people/owner.md",
  cause: new Error("ENOENT"),
});

// A late registration must start the accepted message with its own rules, never another owner's.
it.effect("waits for the matching library when the owner profile is missing", () => {
  const { fakeAgy, layer, start } = antigravityThread("late-owner-library");
  return Effect.gen(function* () {
    const { waitingTurn } = yield* start;
    const apps = yield* ApplicationAgents.ApplicationAgents;
    const register = Effect.fn(function* (person: string | null, rules: string) {
      const ready = yield* Deferred.make<void>();
      const connection = apps.connection(
        person ?? "local",
        person,
        () => Effect.die("unexpected dispatch"),
        person,
      );
      yield* connection
        .register({ agentId: "library", instructions: "", turnContext: "owner", tools: [] })
        .pipe(
          Stream.runForEach((event) =>
            event.type === "call"
              ? connection.command({
                  type: "result",
                  agentId: "library",
                  callId: event.callId,
                  result: { ok: true, value: { revision: "1", rules, skills: [] } },
                })
              : event.type === "ready"
                ? Deferred.succeed(ready, undefined).pipe(Effect.asVoid)
                : Effect.void,
          ),
          Effect.forkScoped,
        );
      yield* Deferred.await(ready);
    });
    yield* register("other", rulesB);
    const turn = yield* waitingTurn;
    yield* register(null, rulesA);
    yield* TestClock.adjust("1 second");
    assert.equal((yield* Fiber.join(turn)).run.status, "completed");
    assert.include(fakeAgy.agys[0]?.append ?? "", rulesA);
    assert.notInclude(fakeAgy.agys[0]?.append ?? "", rulesB);
  }).pipe(Effect.provide(layer));
});

// A permanently missing profile must still fail with the original error after the bounded wait.
it.effect("fails a missing profile after two minutes without a library", () => {
  const { layer, start } = antigravityThread("missing-profile-dispatch");
  return Effect.gen(function* () {
    const { waitingTurn } = yield* start;
    const turn = yield* waitingTurn;
    yield* TestClock.adjust("61 seconds");
    const { run, message, projection } = yield* Fiber.join(turn);
    assert.equal(message?.text, "Question 1");
    assert.equal(run.status, "failed");
    assert.equal(
      projection.turnItems.find((item) => item.type === "error")?.failure.message,
      missingProfile.message,
    );
  }).pipe(Effect.provide(layer));
});

// Retiring the owner profile after a turn must not prevent rewinding its conversation.
it.effect("rewinds a completed turn after the owner profile disappears", () => {
  const { layer, start } = antigravityThread("missing-profile-rollback");
  return Effect.gen(function* () {
    const { send, rules, orchestrator } = yield* start;
    const { projection } = yield* send(rulesA);
    rules.current = missingProfile;
    const baseline = projection.checkpoints.find(
      (c) => (c.appRunOrdinal ?? c.ordinalWithinScope) === 0,
    )!;
    yield* orchestrator.dispatch({
      type: "checkpoint.rollback",
      commandId: CommandId.make("rewind"),
      threadId,
      checkpointId: baseline.id,
      scopeId: baseline.scopeId,
      restoreFiles: false,
    });
    for (let tick = 0; tick < 300; tick++) {
      const current = yield* orchestrator.getThreadProjection(threadId);
      assert.isNotOk(current.thread.rollbackFailure);
      if (current.runs[0]?.status === "rolled_back") return;
      yield* TestClock.adjust("100 millis");
      yield* Effect.promise(() => new Promise<void>((resolve) => setTimeout(resolve, 10)));
    }
    assert.fail("Rollback did not finish");
  }).pipe(Effect.provide(layer));
});

// Catches a turn starting in an attached worktree while maintenance removes it.
it.effect("waits for work that rewrites or removes an attached working folder", () => {
  const { fakeAgy, layer, start } = antigravityThread("antigravity-attached-reservation");
  return Effect.gen(function* () {
    const { dispatch, orchestrator, sql } = yield* start;
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const attached = yield* fs.makeTempDirectoryScoped();
    yield* sql`INSERT INTO source_locations (location_id, environment_id, cwd, payload_json, health_json)
      VALUES ('attached', 'local', ${attached}, '{}', '{}')`;
    yield* sql`INSERT INTO conversation_location_attachments (attachment_id, thread_id, location_id, payload_json)
      VALUES ('attached', ${threadId}, 'attached', ${JSON.stringify({ role: "working" })})`;
    const held = yield* Deferred.make<void>();
    const release = yield* Deferred.make<void>();
    const removal = yield* withCheckpointRestoreReservation(
      fs,
      path,
      attached,
      Deferred.succeed(held, undefined).pipe(Effect.andThen(Deferred.await(release))),
    ).pipe(Effect.forkScoped);
    yield* Deferred.await(held);
    const turn = yield* dispatch(undefined).pipe(Effect.forkScoped);
    yield* Effect.promise(() => new Promise((resolve) => setTimeout(resolve, 1500)));
    assert.equal((yield* orchestrator.getThreadProjection(threadId)).runs[0]?.status, "starting");
    assert.isEmpty(fakeAgy.agys);
    yield* Deferred.succeed(release, undefined);
    yield* Fiber.join(removal);
    assert.equal((yield* Fiber.join(turn)).run.status, "completed");
  }).pipe(Effect.scoped, Effect.provide(Layer.merge(layer, NodeServices.layer)));
});

// Catches a conversation with attached locations that runs in its own worktree starting without
// it after maintenance removed it.
it.effect("restores a removed worktree for a conversation with working locations", () => {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "turn-start-restore-")));
  const repository = join(root, "repo");
  const worktree = join(root, "worktrees", "prepared", "topic");
  const git = (...args: Array<string>) =>
    execFileSync("git", [
      ...["-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false"],
      ...args,
    ]);
  git("init", "-q", "-b", "main", repository);
  git("-C", repository, "commit", "-q", "--allow-empty", "-m", "init");
  git("-C", repository, "branch", "topic");
  const createdAt = "2026-12-25T00:00:00.000Z";
  const { layer, start } = antigravityThread("antigravity-restored-worktree", {
    settings: { worktreesDirectory: join(root, "worktrees") },
    projectService: Layer.mock(ProjectService.ProjectService)({
      getById: (id) => Effect.succeed(Option.some({ id, workspaceRoot: repository } as never)),
    }),
    conversationContext: {
      threadId,
      revision: 1,
      createdAt,
      executionCwd: worktree,
      locations: [],
    },
  });
  return Effect.gen(function* () {
    const { send, orchestrator } = yield* start;
    yield* orchestrator.dispatch({
      type: "thread.metadata.update",
      commandId: CommandId.make("own-worktree"),
      threadId,
      workspaceRoot: worktree,
      worktreePath: worktree,
      branch: "topic",
    });
    yield* send(undefined);
    assert.isTrue(existsSync(join(worktree, ".git")));
  }).pipe(
    Effect.ensuring(Effect.sync(() => rmSync(root, { recursive: true, force: true }))),
    Effect.provide(layer),
  );
});

// Catches a moved thread folder reported as "Provider turn failed." when Seszat refused the copied
// marker before the provider saw the turn, and a real provider failure blamed on the folder.
it.effect("explains why it refused a moved thread folder", () => {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "turn-start-moved-")));
  const folder = join(root, "scratch");
  const moved = join(root, "other-disk");
  mkdirSync(folder);
  writeFileSync(join(folder, "notes.txt"), "keep me");
  const { fakeAgy, layer, start } = antigravityThread("antigravity-moved-folder", {
    sourceRecording: SourceRecordingLive.pipe(
      Layer.provide(
        Layer.succeed(ServerEnvironmentIdentity, {
          getEnvironmentId: Effect.succeed(EnvironmentId.make("moved-folder-test")),
        }),
      ),
      Layer.provide(ServerConfig.layerTest(root, { prefix: "moved-folder-" })),
      Layer.provide(SqlitePersistence.layerMemory),
      Layer.provide(NodeCrypto.layer),
      Layer.provide(NodeServices.layer),
      Layer.orDie,
    ),
  });
  return Effect.gen(function* () {
    const { send, dispatch, orchestrator } = yield* start;
    yield* orchestrator.dispatch({
      type: "thread.metadata.update",
      commandId: CommandId.make("own-folder"),
      threadId,
      workspaceRoot: folder,
    });
    yield* send(undefined);
    const errorOf = (turn: Effect.Success<ReturnType<typeof dispatch>>) =>
      turn.projection.turnItems.find((item) => item.type === "error" && item.runId === turn.run.id);

    cpSync(folder, moved, { recursive: true });
    rmSync(folder, { recursive: true });
    symlinkSync(moved, folder);
    const marker = join(moved, ".seszat-source-recording", "location-moved-folder-test.json");
    const recorded = readFileSync(marker, "utf8");

    const refused = yield* dispatch(undefined);
    assert.equal(refused.run.status, "failed");
    const refusal = errorOf(refused);
    assert.equal(refusal?.title, "Working location unavailable");
    assert.equal(refusal?.type === "error" && refusal.failure.class, "unknown");
    const message = refusal?.type === "error" ? refusal.failure.message : "";
    assert.include(message, `could not prepare the working folder ${folder}`);
    assert.include(message, `${marker} identifies ${folder}`);
    assert.include(message, "Check this location");
    assert.equal(fakeAgy.agys.flatMap((agy) => agy.prompts).length, 1);
    assert.equal(readFileSync(marker, "utf8"), recorded);
    assert.equal(readFileSync(join(moved, "notes.txt"), "utf8"), "keep me");
    assert.equal(refused.projection.runs[0]?.status, "completed");

    // Following the advice registers the folder again.
    rmSync(marker);
    yield* send(undefined);

    fakeAgy.control.failNextPrompt = true;
    const failed = yield* dispatch(undefined);
    assert.equal(failed.run.status, "failed");
    const failure = errorOf(failed);
    assert.equal(failure?.title, "Provider error");
    assert.equal(failure?.type === "error" && failure.failure.class, "provider_error");
    assert.include(
      failure?.type === "error" ? failure.failure.message : "",
      "Model quota exhausted",
    );
  }).pipe(
    Effect.ensuring(Effect.sync(() => rmSync(root, { recursive: true, force: true }))),
    Effect.provide(layer),
  );
});

// Rejects checkpoint.rollback when another run arrived since the user confirmed, leaving history
// and workspace files intact, while matching and omitted expectedLatestRunId still roll back.
it.effect("guards checkpoint.rollback against a newer run with expectedLatestRunId", () => {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "rollback-expected-run-")));
  const repository = join(root, "repo");
  const worktree = join(root, "worktrees", "prepared", "topic");
  const note = join(worktree, "note.txt");
  const git = (...args: Array<string>) =>
    execFileSync("git", [
      ...["-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false"],
      ...args,
    ]);
  git("init", "-q", "-b", "main", repository);
  writeFileSync(join(repository, "note.txt"), "v1");
  git("-C", repository, "add", "note.txt");
  git("-C", repository, "commit", "-q", "-m", "init");
  git("-C", repository, "worktree", "add", "-q", "-b", "topic", worktree);

  const { layer, start } = antigravityThread("rollback-expected-latest-run-id", {
    settings: { worktreesDirectory: join(root, "worktrees") },
    projectService: Layer.mock(ProjectService.ProjectService)({
      getById: (id) => Effect.succeed(Option.some({ id, workspaceRoot: repository } as never)),
    }),
  });

  return Effect.gen(function* () {
    const { send, orchestrator } = yield* start;
    yield* orchestrator.dispatch({
      type: "thread.metadata.update",
      commandId: CommandId.make("own-worktree"),
      threadId,
      workspaceRoot: worktree,
      worktreePath: worktree,
      branch: "topic",
    });

    const waitRolledBack = Effect.fn(function* (runId: string) {
      for (let tick = 0; tick < 300; tick++) {
        const current = yield* orchestrator.getThreadProjection(threadId);
        assert.isNotOk(current.thread.rollbackFailure);
        if (current.runs.some((run) => run.id === runId && run.status === "rolled_back")) {
          return current;
        }
        yield* TestClock.adjust("100 millis");
        yield* Effect.promise(() => new Promise<void>((resolve) => setTimeout(resolve, 10)));
      }
      return assert.fail(`Rollback of ${runId} did not finish`);
    });

    const turn1 = yield* send(undefined);
    const turn2 = yield* send(undefined);
    writeFileSync(note, "v3");

    const baseline = turn2.projection.checkpoints.find(
      (c) => (c.appRunOrdinal ?? c.ordinalWithinScope) === 0,
    )!;
    const afterTurn1 = turn2.projection.checkpoints.find(
      (c) => c.appRunOrdinal === turn1.run.ordinal,
    )!;

    // A stale expectedLatestRunId (turn 1) is rejected after turn 2 arrives, with no changes.
    const rejected = yield* Effect.flip(
      orchestrator.dispatch({
        type: "checkpoint.rollback",
        commandId: CommandId.make("rewind-stale"),
        threadId,
        checkpointId: baseline.id,
        scopeId: baseline.scopeId,
        restoreFiles: true,
        expectedLatestRunId: turn1.run.id,
      }),
    );
    assert.equal(rejected._tag, "OrchestratorDispatchError");
    assert.include(String(rejected.cause), "another run before rollback");

    const unchanged = yield* orchestrator.getThreadProjection(threadId);
    assert.equal(unchanged.thread.rollbackRequestId, null);
    assert.deepEqual(
      unchanged.runs.map((run) => [run.id, run.status]),
      [
        [turn1.run.id, "completed"],
        [turn2.run.id, "completed"],
      ],
    );
    assert.equal(readFileSync(note, "utf8"), "v3");

    // Matching expectedLatestRunId rolls back turn 2 and restores the file to after turn 1.
    yield* orchestrator.dispatch({
      type: "checkpoint.rollback",
      commandId: CommandId.make("rewind-matching-turn2"),
      threadId,
      checkpointId: afterTurn1.id,
      scopeId: afterTurn1.scopeId,
      restoreFiles: true,
      expectedLatestRunId: turn2.run.id,
    });
    const afterRewindTurn2 = yield* waitRolledBack(turn2.run.id);
    assert.equal(afterRewindTurn2.runs.find((run) => run.id === turn1.run.id)?.status, "completed");
    assert.equal(readFileSync(note, "utf8"), "v1");

    // Rolled-back runs are ignored when checking expectedLatestRunId: turn 1 is now latest.
    yield* orchestrator.dispatch({
      type: "checkpoint.rollback",
      commandId: CommandId.make("rewind-matching-turn1"),
      threadId,
      checkpointId: baseline.id,
      scopeId: baseline.scopeId,
      restoreFiles: true,
      expectedLatestRunId: turn1.run.id,
    });
    yield* waitRolledBack(turn1.run.id);
    assert.equal(readFileSync(note, "utf8"), "v1");

    // Omitting expectedLatestRunId still rolls back (backwards compatibility for older clients).
    const turn3 = yield* send(undefined);
    const baselineAfterTurn3 = turn3.projection.checkpoints.find(
      (c) => (c.appRunOrdinal ?? c.ordinalWithinScope) === 0,
    )!;
    yield* orchestrator.dispatch({
      type: "checkpoint.rollback",
      commandId: CommandId.make("rewind-omitted"),
      threadId,
      checkpointId: baselineAfterTurn3.id,
      scopeId: baselineAfterTurn3.scopeId,
      restoreFiles: false,
    });
    yield* waitRolledBack(turn3.run.id);
  }).pipe(
    Effect.ensuring(Effect.sync(() => rmSync(root, { recursive: true, force: true }))),
    Effect.provide(layer),
  );
});
