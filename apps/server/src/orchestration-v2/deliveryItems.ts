import type {
  FileDelivery,
  OrchestrationV2StoredEvent,
  OrchestrationV2TurnItem,
} from "@seszat/contracts";
import { htmlRenderFromToolItem, publishedFileFromToolItem } from "@seszat/shared/toolOutput";
import * as Effect from "effect/Effect";
import type * as SqlClient from "effect/sql/SqlClient";

// A publication may reach the transcript while the host is still unreachable.
export const pendingPublication = (item: OrchestrationV2TurnItem) =>
  publicationWith(item, (delivery) => !delivery || delivery.state === "pending");

export function publicationWith(
  item: OrchestrationV2TurnItem,
  matches: (delivery: FileDelivery | undefined, id: string) => boolean,
) {
  if (item.type !== "dynamic_tool" || item.status !== "completed") return;
  const file = publishedFileFromToolItem(item);
  if (file && matches(file.delivery, file.id)) return { publishedFile: file };
  const page = htmlRenderFromToolItem(item);
  if (page && matches(page.delivery, page.attachmentId)) return { htmlRender: page };
}

// Commit the work with the accepted send. Uploads, drafts, rejected commands, replayed
// receipts and historical imports never get here. A queued send may have no turn item yet.
export const trackDeliveries = Effect.fnUntraced(function* (
  sql: SqlClient.SqlClient,
  stored: readonly OrchestrationV2StoredEvent[],
  command?: string,
  retry = false,
) {
  for (const { event, sequence } of stored) {
    const { threadId } = event;
    if (event.type === "message.updated") {
      const message = event.payload;
      if (
        message.role !== "user" ||
        message.createdBy !== "user" ||
        !message.attachments.length ||
        !(
          retry ||
          command === "thread.create" ||
          command === "message.dispatch" ||
          command === "queued-run.edit"
        )
      )
        continue;
      yield* sql`INSERT OR REPLACE INTO file_delivery_items VALUES (${threadId}, ${message.id}, ${message.id}, ${sequence})`;
    } else if (event.type === "turn-item.updated") {
      const item = event.payload;
      if (
        ((retry || !event.cleanup) && pendingPublication(item)) ||
        ((retry || command === "runtime-request.respond") &&
          item.type === "user_input_request" &&
          item.questionAnswer &&
          Object.values(item.questionAnswer.attachmentsByQuestionId).some((files) => files.length))
      ) {
        yield* sql`INSERT OR REPLACE INTO file_delivery_items VALUES (${threadId}, ${item.id}, NULL, ${sequence})`;
      }
    }
  }
});
