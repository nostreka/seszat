import {
  type OrchestrationV2Run,
  RUN_STOPPED_BY_PROVIDER_REASON,
  type RunId,
  type ThreadId,
} from "@seszat/contracts";
import { runRanAfter } from "@seszat/shared/orchestrationV2ThreadError";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";

import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import { cancelledBeforeStart } from "../orchestration-v2/RestartBackgroundNote.ts";
import { restartContinuationBlockReason } from "../orchestration-v2/RestartContinuation.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import { LIMIT_ARM_PREFIX, limitRecoveryCommand } from "../orchestration-v2/usageLimitRecovery.ts";
import * as ServerSettings from "../serverSettings.ts";

const WAIT_MS = 24 * 60 * 60 * 1_000;

/**
 * Follows a run that ended through its automatic resumes. True once its work failed for good; false
 * if a resume finished it, or a person stopped it, closed its thread or has it in their hands.
 */
export const makeAwaitRunFailure = Effect.gen(function* () {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const settings = yield* ServerSettings.ServerSettingsService;

  const resumesAfterLimit = Effect.fnUntraced(function* (threadId: ThreadId, runId: RunId) {
    const now = yield* DateTime.now;
    const { autoResumeLimitedThreads } = yield* settings.getSettings;
    const [candidate] = yield* projections.getLimitRecoveryCandidates({
      threadId,
      includePendingResumes: true,
      now,
      autoResume: autoResumeLimitedThreads,
      snooze: false,
    });
    if (candidate?.latestRunId !== runId) return false;
    return (
      (candidate.limitRecovery?.runId === runId && candidate.limitRecovery.autoResume) ||
      // The worker arms it on its next tick.
      limitRecoveryCommand(candidate, autoResumeLimitedThreads, DateTime.toEpochMillis(now)) !==
        null
    );
  });

  return Effect.fn("ScheduledTaskService.awaitRunFailure")(function* (
    thread: {
      readonly scope: ThreadManagementService.ThreadAccessScope;
      readonly threadId: ThreadId;
    },
    ended: OrchestrationV2Run,
  ) {
    const { threadId } = thread;
    let run = ended;
    while (true) {
      const afterSequence = yield* threads.getThreadEventSequence(threadId);
      // Bounded, as a resume can also stop being possible without an event.
      const threadChanged = threads.streamStoredEventsFrom({ threadId, afterSequence }).pipe(
        Stream.filter(
          ({ event }) => event.type.startsWith("thread.") || event.type.startsWith("run."),
        ),
        Stream.runHead,
        Effect.timeoutOption(WAIT_MS),
      );
      const { thread: current, runs } = yield* threads.getThreadRecords(threadId, ["runs"]);
      run = runs.find((candidate) => candidate.id === run.id) ?? run;
      if (run.status === "completed") return false;
      if (!ThreadManagementService.isTerminalRunStatus(run.status)) {
        if (run.status === "queued" && run.queueHeld === true) yield* threadChanged;
        else {
          const waited = yield* threads.waitForThread({
            ...thread,
            runId: run.id,
            timeoutMs: WAIT_MS,
          });
          run = waited.run ?? run;
        }
        continue;
      }
      const continuation = runs.findLast(
        (candidate) =>
          (candidate.restartContinuationOfRunId === run.id ||
            candidate.usageLimitContinuationOfRunId === run.id ||
            candidate.manualContinuationOfRunId === run.id) &&
          !cancelledBeforeStart(candidate),
      );
      if (continuation !== undefined) {
        run = continuation;
        continue;
      }
      if (run.status === "rolled_back") return false;
      if (yield* projections.hasRunInterruptRequest(threadId, run.id)) return false;
      const recovery = current.limitRecovery;
      // Settings can arm a recovery that only snoozes. Any other one that is off was turned off.
      if (
        recovery?.runId === run.id &&
        !recovery.autoResume &&
        !recovery.requestId?.startsWith(LIMIT_ARM_PREFIX)
      )
        return false;
      const records = yield* threads.getThreadRecords(
        threadId,
        ["turnItems", "runtimeRequests", "providerTurns"],
        {
          turnItemRunIds: [run.id],
          turnItemTypes: [
            "run_interrupt_result",
            "system_notice",
            "user_input_request",
            "secret_request",
          ],
        },
      );
      if (
        run.status === "interrupted" &&
        !records.turnItems.some(
          (item) =>
            item.type === "run_interrupt_result" && item.message === RUN_STOPPED_BY_PROVIDER_REASON,
        )
      )
        return false;
      // Removing a queued message cancels its run without a trace; a restart leaves a notice.
      if (
        cancelledBeforeStart(run) &&
        !records.turnItems.some((item) => item.type === "system_notice")
      )
        return false;
      // The thread was closed, or a question in it still waits for the person.
      const blocked = restartContinuationBlockReason(
        { ...records, runs, thread: { ...current, snoozedUntil: null } },
        run,
        yield* DateTime.now,
        true,
      );
      if (blocked !== undefined && blocked !== "application-event") return false;
      if (yield* resumesAfterLimit(threadId, run.id)) {
        yield* threadChanged;
        continue;
      }
      const cut = run;
      const later = runs.find(
        (candidate) =>
          candidate.status !== "queued" &&
          !cancelledBeforeStart(candidate) &&
          runRanAfter(candidate, cut),
      );
      if (later !== undefined) {
        const { messages } = yield* threads.getThreadRecords(threadId, ["messages"], {
          messageIds: [later.userMessageId],
        });
        const message = messages.find((candidate) => candidate.id === later.userMessageId);
        // The person went on with the thread themselves.
        if (message?.createdBy === "user" && message.scheduledTaskId === undefined) return false;
        // A turn that overtakes the restart continuation is told to finish the cut run's work.
        if (run.status === "cancelled") {
          run = later;
          continue;
        }
      }
      return true;
    }
  });
});
