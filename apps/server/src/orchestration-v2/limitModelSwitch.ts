import {
  CommandId,
  MessageId,
  type ModelSelection,
  type OrchestrationV2Run,
  type OrchestrationV2ThreadProjection,
  type OrchestrationV2TurnItem,
  type RunId,
} from "@seszat/contracts";
import { latestRootProviderFailure } from "@seszat/shared/orchestrationV2ThreadError";
import * as DateTime from "effect/DateTime";

import type { PendingOrchestrationEffectV2 } from "./EffectOutbox.ts";
import { CONTINUE_PROMPT } from "./RestartBackgroundNote.ts";

/** A refusal without a reset time keeps its model out for this long. */
const UNKNOWN_RESET_MS = 60 * 60_000;

/** Shares the restart continuation's id, so waits, Stop and delegated results treat both alike. */
export const modelSwitchEffect = (
  run: Pick<OrchestrationV2Run, "id" | "threadId">,
): PendingOrchestrationEffectV2 => ({
  id: `effect:restart-continuation:${run.id}`,
  commandId: CommandId.make(`command:model-switch:${run.id}`),
  threadId: run.threadId,
  request: { type: "model-routing.switch", sourceRunId: run.id },
});

const MESSAGE_PREFIX = "message:model-switch:";
export const isModelSwitchMessage = (id: MessageId) => id.startsWith(MESSAGE_PREFIX);

export function modelSwitchMessage(sourceRunId: RunId, model: string) {
  return {
    type: "message.dispatch",
    commandId: CommandId.make(`command:model-switch:${sourceRunId}`),
    messageId: MessageId.make(`${MESSAGE_PREFIX}${sourceRunId}`),
    text: CONTINUE_PROMPT,
    notification: {
      source: { kind: "system" },
      outcome: "updated",
      summary: `Usage limit reached. Auto continued with ${model}`,
      detail: CONTINUE_PROMPT,
    },
    attachments: [],
    dispatchMode: { type: "start_immediately" },
    createdBy: "agent",
    creationSource: "server",
    restartContinuationOfRunId: sourceRunId,
    modelSwitch: true,
  } as const;
}

/** Whether something other than the limit decides what the thread does next. */
export function modelSwitchBlocked(
  projection: Pick<OrchestrationV2ThreadProjection, "thread" | "runtimeRequests">,
  source: OrchestrationV2Run,
  now: DateTime.Utc,
): boolean {
  const { thread } = projection;
  return (
    // An application chooses its own model, and its event turns run once.
    thread.applicationAgent !== undefined ||
    source.applicationEvent !== undefined ||
    (thread.autoModelTier === undefined &&
      thread.lineage.relationshipToParent !== "subagent" &&
      thread.delegatedFrom === undefined) ||
    thread.archivedAt !== null ||
    thread.deletedAt !== null ||
    thread.settledOverride === "settled" ||
    (thread.snoozedUntil != null && DateTime.isGreaterThan(thread.snoozedUntil, now)) ||
    // A Stop, or the person turned the automatic resume off.
    (thread.limitRecovery?.runId === source.id && !thread.limitRecovery.autoResume) ||
    projection.runtimeRequests.some((request) => request.status === "pending")
  );
}

/** The models this thread already found at their limit, with when each limit ends if known. */
export function limitedModels(
  runs: ReadonlyArray<OrchestrationV2Run>,
  turnItems: ReadonlyArray<OrchestrationV2TurnItem>,
  nowMs: number,
): ReadonlyArray<{ readonly selection: ModelSelection; readonly resetAtMs: number | null }> {
  return runs.flatMap((run) => {
    if (run.status !== "failed") return [];
    const failure = latestRootProviderFailure(run, turnItems);
    if (failure?.class !== "usage_limit") return [];
    const reset = failure.resetAt == null ? NaN : Date.parse(failure.resetAt);
    const resetAtMs = Number.isFinite(reset) ? reset : null;
    const endedAtMs = DateTime.toEpochMillis(run.completedAt ?? run.requestedAt);
    return (resetAtMs ?? endedAtMs + UNKNOWN_RESET_MS) > nowMs
      ? [{ selection: run.modelSelection, resetAtMs }]
      : [];
  });
}
