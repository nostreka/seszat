import type {
  OrchestrationV2AppThread,
  OrchestrationV2ThreadShell,
  OrchestrationV2ThreadShellSnapshot,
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
import * as Queue from "effect/Queue";
import type * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";

import { WorkspaceMaintenanceService } from "../maintenance/WorkspaceMaintenanceService.ts";
import * as ProjectSetupScriptRunner from "../project/ProjectSetupScriptRunner.ts";
import { forkParked } from "../serverActivation.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import * as TerminalManager from "../terminal/Manager.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as PendingSettleScripts from "./PendingSettleScripts.ts";
import * as ProjectionStore from "./ProjectionStore.ts";

const SETTLE_SCRIPT_SLOT_TIMEOUT = "5 minutes";
/** Lets the provider session of a settled thread exit, and a burst of settles share one cleanup. */
const DISCARD_FILES_DELAY = "30 seconds";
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

/**
 * Another open thread in the worktree may still need what a settle script tears down, so only the
 * last one to leave runs it. Children that leave cleanup to a parent there, archived or not, don't
 * hold it back.
 */
export function worktreeUsedByOtherThread(
  threadId: ThreadId,
  worktree: {
    readonly threads: ReadonlyArray<
      Pick<OrchestrationV2ThreadShell, "id" | "settledOverride" | "lineage">
    >;
    readonly archivedThreads: ReadonlyArray<Pick<OrchestrationV2ThreadShell, "id">>;
  },
): boolean {
  const ids = new Set([...worktree.threads, ...worktree.archivedThreads].map(({ id }) => id));
  return worktree.threads.some(
    (other) =>
      other.id !== threadId &&
      other.settledOverride !== "settled" &&
      (other.lineage.parentThreadId === null || !ids.has(other.lineage.parentThreadId)),
  );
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
  const maintenance = yield* WorkspaceMaintenanceService;
  const settings = yield* ServerSettingsService;
  // One waiting request covers every thread settled until its cleanup starts.
  const discardRequests = yield* Queue.sliding<void>(1);
  const requestDiscard = Queue.offer(discardRequests, undefined).pipe(Effect.asVoid);
  const scriptRuns = yield* FiberSet.make<void>();
  const scriptSlot = yield* Semaphore.make(1);
  const attempts = new Map<ThreadId, { timestamp: number; commandWritten: boolean }>();
  // Scripts waiting for the last open thread in their worktree, bound to that worktree.
  const heldSettleScripts = new Map<
    ThreadId,
    { readonly worktreePath: string; readonly settledAt: DateTime.Utc }
  >();

  // The script that ran covers the other settled threads queued in the same worktree.
  const settleCoveredScripts = (
    threadId: ThreadId,
    worktree: Pick<OrchestrationV2ThreadShellSnapshot, "threads" | "archivedThreads">,
  ) =>
    Effect.forEach(
      [...worktree.threads, ...worktree.archivedThreads],
      (other) => {
        if (
          other.id === threadId ||
          other.settledAt === null ||
          !pending.isQueued(other.id, other.settledAt)
        ) {
          return Effect.void;
        }
        // Covered like its own run: a repeated settle event must not queue it again.
        attempts.set(other.id, {
          timestamp: DateTime.toEpochMillis(other.settledAt),
          commandWritten: true,
        });
        heldSettleScripts.delete(other.id);
        return pending.settle(other.id, other.settledAt);
      },
      { discard: true },
    );

  const runSettleScript = Effect.fn("ThreadSettlementServiceV2.runSettleScript")(
    function* (threadId: ThreadId, settledAt: DateTime.Utc, expectedPath?: string) {
      const timestamp = DateTime.toEpochMillis(settledAt);
      const dequeue = pending.settle(threadId, settledAt);
      const previous = attempts.get(threadId);
      if (previous?.timestamp === timestamp) {
        if (previous.commandWritten) yield* dequeue;
        return;
      }
      const held = heldSettleScripts.get(threadId);
      const heldIn =
        held !== undefined && DateTime.Equivalence(held.settledAt, settledAt)
          ? held.worktreePath
          : undefined;
      // Cleared before the queue check: a newer settlement leaves this one unqueued but still held.
      if (heldIn !== undefined) heldSettleScripts.delete(threadId);
      // Another thread's script in the same worktree already covered this one.
      if (!pending.isQueued(threadId, settledAt)) return;

      const queued = yield* projections.getThread(threadId);
      const worktreePath = queued.worktreePath;
      if (worktreePath === null || (expectedPath !== undefined && expectedPath !== worktreePath)) {
        return yield* dequeue;
      }
      // A held script tears down the worktree that held it, never the one its thread moved to.
      if (heldIn !== undefined && heldIn !== worktreePath) return yield* dequeue;
      // A move drops the queued row in its own write; a waiting run still finds it in memory.
      if (!(yield* pending.isPersisted(threadId))) return yield* dequeue;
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
      const worktree = yield* projections.getShellSnapshot({ worktreePath });
      // Stays queued: the last thread to leave the worktree retries it.
      if (worktreeUsedByOtherThread(threadId, worktree)) {
        heldSettleScripts.set(threadId, { worktreePath, settledAt });
        return;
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
      if (run.status !== "started") {
        yield* dequeue;
        return yield* settleCoveredScripts(threadId, worktree);
      }

      // Once the shell receives the command, restarting must not launch it again.
      yield* (run.commandWritten ?? Effect.succeed(true)).pipe(
        Effect.flatMap((written) =>
          Effect.gen(function* () {
            if (written) {
              attempt.commandWritten = true;
              yield* dequeue;
              return yield* settleCoveredScripts(threadId, worktree);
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

  // Whatever is still in the way keeps its folder until the regular sweep.
  const discardFiles = Effect.gen(function* () {
    const { managedRetention } = (yield* settings.getSettings).storageCleanup;
    const report = yield* maintenance.run({
      apply: true,
      managedOnly: true,
      discardedOnly: true,
      ...(managedRetention && { retention: managedRetention }),
    });
    if (report.status === "failed")
      yield* Effect.logWarning("removing the files of settled threads failed; retrying later");
  }).pipe(
    Effect.catchCauseIf(
      (cause) => !Cause.hasInterruptsOnly(cause),
      (cause) =>
        Effect.logWarning("removing the files of settled threads failed; retrying later", {
          cause: Cause.pretty(cause),
        }),
    ),
  );

  const cleanUpSettledThread = Effect.fn("ThreadSettlementServiceV2.cleanUpSettledThread")(
    function* (threadId: ThreadId) {
      const thread = yield* projections.getThread(threadId);
      if (thread.deletedAt !== null || thread.settledOverride !== "settled") return;
      const { settledAt, worktreePath } = thread;
      const thenDiscard =
        settledAt !== null &&
        thread.discardFilesAt !== undefined &&
        DateTime.Equivalence(thread.discardFilesAt, settledAt)
          ? requestDiscard
          : Effect.void;
      if (
        settledAt === null ||
        worktreePath === null ||
        attempts.get(threadId)?.timestamp === DateTime.toEpochMillis(settledAt)
      ) {
        yield* terminals.closeOnSettle({ threadId });
        return yield* thenDiscard;
      }
      // Marking it here keeps storage cleanup off the worktree while its terminals close. The
      // settlement's own write queued it; a move since then dropped it.
      const queued = yield* pending.enqueue(threadId, settledAt);
      yield* terminals.closeOnSettle({ threadId });
      if (!queued) return yield* thenDiscard;
      yield* runSettleScript(threadId, settledAt, worktreePath).pipe(
        Effect.andThen(thenDiscard),
        FiberSet.run(scriptRuns),
      );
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

  // A thread that settles, archives, is deleted or moves may be the last one a held script waited
  // for. The event names only that thread's new state, so every held script re-checks its own worktree.
  const retryHeldSettleScripts = Effect.suspend(() =>
    Effect.forEach(
      [...heldSettleScripts],
      ([threadId, { settledAt }]) =>
        runSettleScript(threadId, settledAt).pipe(
          Effect.andThen(requestDiscard),
          FiberSet.run(scriptRuns),
        ),
      { discard: true },
    ),
  );

  const start = Effect.fn("ThreadSettlementServiceV2.start")(function* () {
    yield* forkParked(
      Stream.runForEach(orchestrator.streamDomainEvents, (event) => {
        switch (event.type) {
          case "thread.settled":
            return cleanUpSettledThread(event.threadId).pipe(
              Effect.andThen(retryHeldSettleScripts),
            );
          case "thread.archived":
          case "thread.deleted":
          case "thread.metadata-updated":
            return retryHeldSettleScripts;
          default:
            return Effect.void;
        }
      }).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("Thread settlement event stream failed", { cause }),
        ),
      ),
    );
    yield* forkParked(
      Effect.forEach(
        pending.unstarted,
        ({ threadId, settledAt }) =>
          runSettleScript(threadId, settledAt).pipe(
            Effect.andThen(requestDiscard),
            FiberSet.run(scriptRuns),
          ),
        { discard: true },
      ),
    );
    yield* forkParked(
      Queue.take(discardRequests).pipe(
        Effect.andThen(Effect.sleep(DISCARD_FILES_DELAY)),
        Effect.andThen(Queue.clear(discardRequests)),
        Effect.andThen(discardFiles),
        Effect.forever,
      ),
    );
  });

  return { start } satisfies ThreadSettlementServiceV2["Service"];
});

export const layer = Layer.effect(ThreadSettlementServiceV2, make);
