import type {
  OrchestrationV2AppThread,
  OrchestrationV2ThreadShell,
  ThreadId,
} from "@seszat/contracts";
import * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FiberSet from "effect/FiberSet";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import type * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";

import * as ProjectSetupScriptRunner from "../project/ProjectSetupScriptRunner.ts";
import { forkParked } from "../serverActivation.ts";
import * as TerminalManager from "../terminal/Manager.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as PendingSettleScripts from "./PendingSettleScripts.ts";
import * as ProjectionStore from "./ProjectionStore.ts";

const SETTLE_SCRIPT_SLOT_TIMEOUT = "5 minutes";
const QUEUED_TURN_START_GRACE_MS = 2 * 60 * 1_000;

function toMillis(value: DateTime.Utc | null | undefined): number | null {
  return value == null ? null : DateTime.toEpochMillis(value);
}

/** Absolute age bounds clock skew in both directions and expires stale pre-adoption data. */
export function threadHasQueuedTurnStart(
  thread: Pick<
    OrchestrationV2ThreadShell,
    | "latestUserMessageAt"
    | "latestRunRequestedAt"
    | "latestRunStartedAt"
    | "latestRunCompletedAt"
    | "latestRunId"
    | "status"
  >,
  nowMs: number,
): boolean {
  const messageAtMs = toMillis(thread.latestUserMessageAt);
  if (messageAtMs === null || thread.status === "failed") return false;
  const age = nowMs - messageAtMs;
  if (Number.isNaN(age) || Math.abs(age) > QUEUED_TURN_START_GRACE_MS) return false;
  if (thread.latestRunId === null) return true;
  return [
    toMillis(thread.latestRunRequestedAt),
    toMillis(thread.latestRunStartedAt),
    toMillis(thread.latestRunCompletedAt),
  ].every((value) => value === null || value < messageAtMs);
}

/** Match client effectiveSnoozed so agents and sidebar agree. */
export function isSnoozed(
  thread: Pick<
    OrchestrationV2ThreadShell,
    | "snoozedUntil"
    | "snoozedAt"
    | "latestRunCompletedAt"
    | "status"
    | "pendingRuntimeRequest"
    | "pendingGuestMessageCount"
  >,
  nowMs: number,
): boolean {
  const snoozedUntilMs = toMillis(thread.snoozedUntil);
  if (snoozedUntilMs === null || snoozedUntilMs <= nowMs) return false;
  if (thread.pendingRuntimeRequest !== null) return false;
  // Same as the client: a waiting guest message wakes the thread, and the snooze stays stored.
  if ((thread.pendingGuestMessageCount ?? 0) > 0) return false;
  const snoozedAtMs = toMillis(thread.snoozedAt);
  const completedAtMs = toMillis(thread.latestRunCompletedAt);
  const wokeOnError =
    thread.status === "failed" &&
    (snoozedAtMs === null || (completedAtMs !== null && completedAtMs > snoozedAtMs));
  return !wokeOnError;
}

export class ThreadSettlementServiceV2 extends Context.Service<
  ThreadSettlementServiceV2,
  { readonly start: () => Effect.Effect<void, never, Scope.Scope> }
>()("@seszat/server/orchestration-v2/ThreadSettlementService/ThreadSettlementServiceV2") {}

export const make = Effect.gen(function* () {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const fileSystem = yield* FileSystem.FileSystem;
  const terminals = yield* TerminalManager.TerminalManager;
  const projectScripts = yield* ProjectSetupScriptRunner.ProjectSetupScriptRunner;
  const pending = yield* PendingSettleScripts.PendingSettleScripts;
  const scriptRuns = yield* FiberSet.make<void>();
  const scriptSlot = yield* Semaphore.make(1);
  const attempts = new Map<ThreadId, { timestamp: number; commandWritten: boolean }>();

  const runSettleScript = Effect.fn("ThreadSettlementServiceV2.runSettleScript")(
    function* (threadId: ThreadId, settledAt: DateTime.Utc, expectedPath?: string) {
      const timestamp = DateTime.toEpochMillis(settledAt);
      const dequeue = pending.settle(threadId, settledAt);
      const previous = attempts.get(threadId);
      if (previous?.timestamp === timestamp) {
        if (previous.commandWritten) yield* dequeue;
        return;
      }

      const queued = yield* projections.getThread(threadId);
      const worktreePath = queued.worktreePath;
      if (worktreePath === null || (expectedPath !== undefined && expectedPath !== worktreePath)) {
        return yield* dequeue;
      }
      const isCurrent = (thread: OrchestrationV2AppThread) =>
        thread.deletedAt === null &&
        thread.settledOverride === "settled" &&
        toMillis(thread.settledAt) === timestamp &&
        thread.worktreePath === worktreePath;
      if (!isCurrent(queued) || !(yield* fileSystem.exists(worktreePath))) return yield* dequeue;

      const thread = yield* projections.getThread(threadId);
      if (!isCurrent(thread) || thread.projectId === null) return yield* dequeue;
      if (thread.lineage.parentThreadId !== null) {
        const parent = yield* projections.getThread(thread.lineage.parentThreadId).pipe(
          Effect.catchTags({
            ProjectionStoreThreadNotFoundError: () => Effect.succeed(null),
          }),
        );
        if (parent?.worktreePath === worktreePath) return yield* dequeue;
      }

      const canWriteCommand = projections.getThread(threadId).pipe(
        Effect.map((current) => isCurrent(current) && current.projectId === thread.projectId),
        Effect.orElseSucceed(() => false),
      );
      const run = yield* projectScripts.runForThread({
        threadId,
        projectId: thread.projectId,
        worktreePath,
        trigger: "settle",
        observeCompletion: {},
        canWriteCommand,
      });
      const attempt = { timestamp, commandWritten: run.status !== "started" };
      attempts.set(threadId, attempt);
      if (run.status !== "started") return yield* dequeue;

      // Once the shell receives the command, restarting must not launch it again.
      yield* (run.commandWritten ?? Effect.succeed(true)).pipe(
        Effect.flatMap((written) =>
          Effect.gen(function* () {
            if (written) {
              attempt.commandWritten = true;
              return yield* dequeue;
            }
            if (attempts.get(threadId) === attempt) attempts.delete(threadId);
            if (!(yield* canWriteCommand)) yield* dequeue;
          }),
        ),
        FiberSet.run(scriptRuns),
      );
      if (run.completion) {
        // A timeout releases the slot without interrupting the script's terminal.
        const completion = yield* run.completion.pipe(pending.track(threadId), Effect.forkDetach);
        const finished = yield* Fiber.await(completion).pipe(
          Effect.timeoutOption(SETTLE_SCRIPT_SLOT_TIMEOUT),
        );
        if (Option.isNone(finished)) {
          yield* Effect.logWarning("settle script still running; starting the next one", {
            threadId,
            worktreePath,
            terminalId: run.terminalId,
          });
        }
      }
    },
    (effect, threadId, settledAt, _expectedPath?: string) =>
      effect.pipe(
        Effect.catchCauseIf(
          (cause) => !Cause.hasInterruptsOnly(cause),
          (cause) =>
            Effect.logWarning("running a settle script failed", {
              threadId,
              cause: Cause.pretty(cause),
            }).pipe(Effect.andThen(pending.settle(threadId, settledAt))),
        ),
        scriptSlot.withPermits(1),
        pending.track(threadId),
      ),
  );

  const cleanUpSettledThread = Effect.fn("ThreadSettlementServiceV2.cleanUpSettledThread")(
    function* (threadId: ThreadId) {
      const thread = yield* projections.getThread(threadId);
      if (thread.deletedAt !== null || thread.settledOverride !== "settled") return;
      const { settledAt, worktreePath } = thread;
      if (
        settledAt === null ||
        worktreePath === null ||
        attempts.get(threadId)?.timestamp === DateTime.toEpochMillis(settledAt)
      ) {
        return yield* terminals.closeOnSettle({ threadId });
      }
      // Protect the worktree from storage cleanup while its terminals close.
      yield* pending.enqueue(threadId, settledAt);
      yield* terminals.closeOnSettle({ threadId });
      yield* runSettleScript(threadId, settledAt, worktreePath).pipe(FiberSet.run(scriptRuns));
    },
    (effect, threadId) =>
      effect.pipe(
        Effect.catchCauseIf(
          (cause) => !Cause.hasInterruptsOnly(cause),
          (cause) =>
            Effect.logWarning("cleaning up a settled thread failed", {
              threadId,
              cause: Cause.pretty(cause),
            }),
        ),
      ),
  );

  const start = Effect.fn("ThreadSettlementServiceV2.start")(function* () {
    yield* forkParked(
      Stream.runForEach(orchestrator.streamDomainEvents, (event) =>
        event.type === "thread.settled" ? cleanUpSettledThread(event.threadId) : Effect.void,
      ).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("Thread settlement event stream failed", { cause }),
        ),
      ),
    );
    yield* forkParked(
      Effect.forEach(
        pending.unstarted,
        ({ threadId, settledAt }) =>
          runSettleScript(threadId, settledAt).pipe(FiberSet.run(scriptRuns)),
        { discard: true },
      ),
    );
  });

  return { start } satisfies ThreadSettlementServiceV2["Service"];
});

export const layer = Layer.effect(ThreadSettlementServiceV2, make);
