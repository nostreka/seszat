import type {
  OrchestrationV2DomainEvent,
  OrchestrationV2TurnItem,
  RunId,
  ThreadId,
} from "@seszat/contracts";
import type * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import type { ProjectionStoreV2Shape } from "./ProjectionStore.ts";

export const isWaitingPage = (item: OrchestrationV2TurnItem) =>
  item.type === "user_input_request" && item.page !== undefined && item.status === "waiting";

export const pageReturned = "The page is yours again";
export const isPageReturn = (answer: unknown) =>
  answer === pageReturned ||
  (Array.isArray(answer) && answer.length === 1 && answer[0] === pageReturned);

// Called under the thread lock. A question, its node and its card end in the same commit
// as the operation that removed the turn or left its Browser behind.
export const cancelMessageQuestions = Effect.fn("cancelMessageQuestions")(function* (
  store: ProjectionStoreV2Shape,
  threadId: ThreadId,
  now: DateTime.Utc,
  removed:
    | { readonly runs: ReadonlySet<RunId> }
    | { readonly departed: true }
    | { readonly taskStopped: true },
) {
  const { runtimeRequests } = yield* store.getThreadRecords(threadId, ["runtimeRequests"], {
    runtimeRequestStatuses: ["pending"],
  });
  const events: Array<Omit<OrchestrationV2DomainEvent, "id">> = [];
  for (const request of runtimeRequests) {
    if (request.kind !== "user_input" || request.responseCapability.type !== "message") continue;
    const { node, item } = yield* store.getRuntimeResponseContext(threadId, request.id);
    if (!node || item?.type !== "user_input_request") continue;
    if ("runs" in removed ? item.runId === null || !removed.runs.has(item.runId) : !item.page)
      continue;
    const reason =
      "runs" in removed
        ? "The turn was rolled back."
        : "taskStopped" in removed
          ? "The delegated task was cancelled."
          : "The thread moved to another host.";
    const scope = {
      threadId,
      nodeId: request.nodeId,
      ...(item.runId !== null && { runId: item.runId }),
      occurredAt: now,
    };
    events.push(
      {
        ...scope,
        type: "runtime-request.updated",
        payload: {
          ...request,
          status: "cancelled",
          responseCapability: { type: "not_resumable", reason },
          resolvedAt: now,
        },
      },
      {
        ...scope,
        type: "node.updated",
        payload: { ...node, status: "cancelled", completedAt: now },
      },
      {
        ...scope,
        type: "turn-item.updated",
        payload: { ...item, status: "cancelled", completedAt: now, updatedAt: now },
      },
    );
  }
  return events;
});
