import {
  MessageId,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2Run,
  type ThreadId,
} from "@seszat/contracts";
import * as Effect from "effect/Effect";
import type * as SqlClient from "effect/sql/SqlClient";

// Only an application's registration dispatches messages under these IDs.
const TURN_PREFIX = "message:application-turn:";
const EVENT_PREFIX = "message:application-event:";

const eventMessageId = (
  prefix: string,
  input: { readonly threadId: ThreadId; readonly agentId: string; readonly eventId: string },
) =>
  MessageId.make(
    prefix + [input.threadId, input.agentId, input.eventId].map(encodeURIComponent).join(":"),
  );

/** The `userMessageId` of an event run. No message is ever stored under it. */
export const eventTurnMessageId = (input: Parameters<typeof eventMessageId>[1]) =>
  eventMessageId(TURN_PREFIX, input);

/** The message an event posts: a notification, or the agent's own `say`. */
export const applicationEventMessageId = (input: Parameters<typeof eventMessageId>[1]) =>
  eventMessageId(EVENT_PREFIX, input);

export const isApplicationMessageId = (id: string) =>
  id.startsWith(TURN_PREFIX) || id.startsWith(EVENT_PREFIX);

export const isEventTurnMessageId = (id: string) => id.startsWith(TURN_PREFIX);

/**
 * Keeps an event turn's text where no projection, stream, search or history reads it: "new" when
 * stored now, "kept" when a retry stored the same text, "conflict" when it holds other text.
 */
export const saveEventInput = Effect.fn("applicationEventTurn.saveEventInput")(function* (
  sql: SqlClient.SqlClient,
  input: { readonly threadId: ThreadId; readonly messageId: MessageId; readonly text: string },
) {
  const inserted = yield* sql`INSERT INTO application_event_inputs (thread_id, message_id, text)
    VALUES (${input.threadId}, ${input.messageId}, ${input.text})
    ON CONFLICT (thread_id, message_id) DO NOTHING
    RETURNING 1 AS stored`;
  if (inserted.length > 0) return "new" as const;
  return (yield* readEventInput(sql, input.threadId, input.messageId)) === input.text
    ? ("kept" as const)
    : ("conflict" as const);
});

export const discardEventInput = (
  sql: SqlClient.SqlClient,
  threadId: ThreadId,
  messageId: MessageId,
) =>
  sql`DELETE FROM application_event_inputs
    WHERE thread_id = ${threadId} AND message_id = ${messageId}`.pipe(Effect.asVoid);

/** Stands in for an event run's missing message where starting a run reads one. Never stored. */
export const eventTurnStandIn = (
  run: OrchestrationV2Run,
  text = "",
): OrchestrationV2ConversationMessage | undefined =>
  run.applicationEvent === undefined
    ? undefined
    : {
        id: run.userMessageId,
        threadId: run.threadId,
        runId: run.id,
        nodeId: run.rootNodeId,
        role: "user",
        text,
        attachments: [],
        streaming: false,
        createdBy: "system",
        creationSource: "sdk",
        createdAt: run.requestedAt,
        updatedAt: run.requestedAt,
      };

/** Read only when the event's provider turn starts. */
export const readEventInput = Effect.fn("applicationEventTurn.readEventInput")(function* (
  sql: SqlClient.SqlClient,
  threadId: ThreadId,
  messageId: MessageId,
) {
  const [row] = yield* sql<{ readonly text: string }>`SELECT text FROM application_event_inputs
    WHERE thread_id = ${threadId} AND message_id = ${messageId}`;
  return row?.text;
});
