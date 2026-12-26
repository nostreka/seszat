import type { OrchestrationV2Run } from "@seszat/contracts";
import * as Predicate from "effect/Predicate";

/** Clients show this as the reason a queued run has not started. */
export const BACKGROUND_WORK_WAIT_REASON = "Waiting for background work to finish";

/** The run's start would have ended background work, so it went back to the queue. */
export const waitsForBackgroundWork = (
  run: Pick<OrchestrationV2Run, "status" | "resourceWaitReason">,
): boolean => run.status === "queued" && run.resourceWaitReason === BACKGROUND_WORK_WAIT_REASON;

/** The provider refused the turn before reading it, because starting it would end background work. */
export const refusedForBackgroundWork = (error: unknown): boolean =>
  Predicate.isTagged(error, "ClaudeBackgroundWorkBlocksQueryReplacementError") ||
  (Predicate.hasProperty(error, "cause") && refusedForBackgroundWork(error.cause));
