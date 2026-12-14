import type {
  OrchestrationV2ContextHandoff,
  OrchestrationV2ProviderThread,
  OrchestrationV2ProviderTurn,
  OrchestrationV2Run,
  OrchestrationV2ThreadProjection,
  OrchestrationV2TurnItem,
} from "@seszat/contracts";
import * as DateTime from "effect/DateTime";

/**
 * Pure reads over a thread projection that decide which runs a context handoff
 * carries: the delivered sources in order and the turn items they cover.
 */

export function providerTurnForRun(
  projection: Pick<OrchestrationV2ThreadProjection, "providerTurns" | "attempts">,
  run: OrchestrationV2Run,
): OrchestrationV2ProviderTurn | undefined {
  if (run.activeAttemptId === null) {
    return undefined;
  }

  return (
    projection.providerTurns.find(
      (turn) => turn.inputAccepted !== false && turn.runAttemptId === run.activeAttemptId,
    ) ??
    projection.providerTurns.find((turn) => {
      const attempt = projection.attempts.find((candidate) => candidate.id === run.activeAttemptId);
      return turn.inputAccepted !== false && attempt?.providerTurnId === turn.id;
    })
  );
}

function isHandoffSourceRun(run: OrchestrationV2Run): boolean {
  return (
    run.status === "completed" ||
    run.status === "failed" ||
    run.status === "interrupted" ||
    (run.status === "cancelled" && run.startedAt !== null)
  );
}

/**
 * Every handoff source in delivery order (`startedAt`, else `requestedAt`).
 * Queue reordering makes creation `ordinal` differ from delivery order; a run
 * that failed before startup keeps its place through `requestedAt`.
 */
export function handoffSourceRunsInDeliveryOrder(
  projection: Pick<OrchestrationV2ThreadProjection, "runs">,
): ReadonlyArray<OrchestrationV2Run> {
  return projection.runs
    .filter(isHandoffSourceRun)
    .toSorted(
      (left, right) =>
        DateTime.toEpochMillis(left.startedAt ?? left.requestedAt) -
          DateTime.toEpochMillis(right.startedAt ?? right.requestedAt) ||
        left.ordinal - right.ordinal,
    );
}

/** Only a run that started was delivered, so only these may bound a handoff. */
function deliveredHandoffSourceRuns(
  projection: Pick<OrchestrationV2ThreadProjection, "runs">,
): ReadonlyArray<OrchestrationV2Run> {
  return handoffSourceRunsInDeliveryOrder(projection).filter((run) => run.startedAt !== null);
}

/** The newest run any provider actually received: a handoff's source point. */
export function latestHandoffSourceRun(
  projection: Pick<OrchestrationV2ThreadProjection, "runs">,
): OrchestrationV2Run | undefined {
  return deliveredHandoffSourceRuns(projection).at(-1);
}

export function lastDeliveredRunForProviderThread(
  projection: Pick<OrchestrationV2ThreadProjection, "runs" | "providerTurns">,
  providerThreadId: OrchestrationV2ProviderThread["id"],
): OrchestrationV2Run | undefined {
  return deliveredHandoffSourceRuns(projection).findLast(
    (run) =>
      run.providerThreadId === providerThreadId &&
      (run.status === "completed" ||
        projection.providerTurns.some(
          (turn) => turn.inputAccepted !== false && turn.runAttemptId === run.activeAttemptId,
        )),
  );
}

/**
 * The runs the target provider thread has not seen yet, up to and including the
 * handoff source, in delivery order. Pass `targetLastDeliveredRun: undefined`
 * to cover the whole conversation. Both bounds are delivered runs; a failed
 * startup in between rides along with its history.
 */
export function handoffCoveredRuns(input: {
  readonly projection: Pick<OrchestrationV2ThreadProjection, "runs">;
  readonly latestHandoffRun: OrchestrationV2Run;
  readonly targetLastDeliveredRun: OrchestrationV2Run | undefined;
}): ReadonlyArray<OrchestrationV2Run> {
  const ordered = handoffSourceRunsInDeliveryOrder(input.projection);
  const end = ordered.findIndex((run) => run.id === input.latestHandoffRun.id);
  if (end === -1) return [];
  const targetLastDeliveredRun = input.targetLastDeliveredRun;
  const start =
    targetLastDeliveredRun === undefined
      ? 0
      : ordered.findIndex((run) => run.id === targetLastDeliveredRun.id) + 1;
  return ordered.slice(start, end + 1);
}

/**
 * The covered runs' items: runs in delivery order, each run's items in their
 * own recorded order. Reading `turnItems` directly would re-sort them by
 * creation ordinal and hide the actual latest exchange from the budget.
 */
export function handoffItemsForCoveredRuns(
  projection: Pick<OrchestrationV2ThreadProjection, "turnItems">,
  coveredRuns: ReadonlyArray<OrchestrationV2Run>,
): ReadonlyArray<OrchestrationV2TurnItem> {
  const byRun = new Map<string, Array<OrchestrationV2TurnItem>>();
  for (const item of projection.turnItems) {
    if (item.runId === null) continue;
    const bucket = byRun.get(item.runId);
    if (bucket === undefined) byRun.set(item.runId, [item]);
    else bucket.push(item);
  }
  return coveredRuns.flatMap((run) => byRun.get(run.id) ?? []);
}

/**
 * The persisted range stays an ascending ordinal bound. Delivery order can
 * differ from ordinal order after a reorder, so bound the covered set instead
 * of reading its first and last entries, which could invert the range.
 */
export function coveredRunOrdinalBounds(
  runs: ReadonlyArray<OrchestrationV2Run>,
): OrchestrationV2ContextHandoff["coveredRunOrdinals"] {
  const first = runs[0]!.ordinal;
  return runs.reduce(
    (bounds, run) => ({
      from: Math.min(bounds.from, run.ordinal),
      to: Math.max(bounds.to, run.ordinal),
    }),
    { from: first, to: first },
  ) as OrchestrationV2ContextHandoff["coveredRunOrdinals"];
}
