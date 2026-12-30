import {
  AttachmentRetryDeliveryError,
  type AttachmentRetryDeliveryInput,
  canRetryDelivery,
  type ChatAttachment,
  type FileDelivery,
  type MessageId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2TurnItem,
  type ThreadId,
  type TurnItemId,
} from "@seszat/contracts";
import { IdAllocatorV2 } from "@seszat/provider-core/server/IdAllocator";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";
import { ServerConfig } from "../config.ts";
import {
  deliverFile,
  operationFor,
  retryOnHost,
  type DeliveryFile,
  type DeliveryResult,
} from "../fileDelivery.ts";
import { htmlDeliveryFile } from "../htmlRender/HtmlRender.ts";
import { publications } from "../mcp/toolkits/attachment/publications.ts";
import { forkParked } from "../serverActivation.ts";
import { importHistory } from "./FileHistory.ts";
import { pendingPublication, publicationWith } from "./deliveryItems.ts";
import { EventSinkV2 } from "./EventSink.ts";
import { ProjectionStoreV2 } from "./ProjectionStore.ts";

interface Row {
  thread_id: ThreadId;
  item_id: TurnItemId;
  message_id: MessageId | null;
  sequence: number;
}

type Publication = NonNullable<ReturnType<typeof pendingPublication>>;

// A provider can echo arbitrary output. Only an authorized publication index supplies
// the source, name and revision. Never upload anything named by a tool result alone.
const publicationSource = Effect.fnUntraced(function* (
  threadId: ThreadId,
  { publishedFile: file, htmlRender: page }: Publication,
) {
  if (!file) return yield* htmlDeliveryFile(threadId, page.attachmentId);
  const index = yield* publications(threadId);
  const entry = index.entries.find((e) => e.file.id === file.id);
  return entry && index.deliveryFile(entry);
});

// Keep the original MCP response available in item detail, including text blocks.
const withPublication = (
  item: Extract<OrchestrationV2TurnItem, { type: "dynamic_tool" }>,
  { publishedFile: file, htmlRender: page }: Publication,
  result: DeliveryResult | undefined,
): OrchestrationV2TurnItem => {
  const { delivery: _state, sourcePath: _source, fileRef: _ref, ...publication } = file ?? page;
  const structuredContent = {
    [file ? "publishedFile" : "htmlRender"]: { ...publication, ...result },
  };
  const raw = item.output;
  const output =
    raw && typeof raw === "object" && !Array.isArray(raw)
      ? { ...raw, ...structuredContent, structuredContent }
      : { content: raw, structuredContent };
  return { ...item, output };
};

export const updateDeliveries = Effect.fn("fileDelivery.update")(function* () {
  const sql = yield* SqlClient.SqlClient;
  const sink = yield* EventSinkV2;
  const store = yield* ProjectionStoreV2;
  const ids = yield* IdAllocatorV2;
  const { attachmentsDir } = yield* ServerConfig;
  const rows = yield* sql<Row>`SELECT * FROM file_delivery_items ORDER BY sequence`;
  yield* Effect.forEach(
    rows,
    Effect.fn("fileDelivery.item")(
      function* (row) {
        const { thread_id: threadId, item_id: id, message_id: messageId } = row;
        const finish = sql`DELETE FROM file_delivery_items WHERE thread_id=${threadId} AND item_id=${id} AND sequence=${row.sequence}`;
        const thread = yield* store.findThread(threadId);
        if (!thread || thread.deletedAt !== null) return yield* finish;
        const caller = {
          threadId,
          parentThreadId: thread.lineage.parentThreadId,
          messageId: messageId ?? undefined,
        };
        const itemId = messageId ? ids.derive.userTurnItem({ messageId }) : id;
        const read = Effect.gen(function* () {
          const item = yield* store.getTurnItem({ threadId, itemId });
          const message = messageId
            ? (yield* store.getMessagesById(threadId, [messageId])).get(messageId)
            : undefined;
          return { item, message };
        });
        const { item, message } = yield* read;
        const delivered = new Map<string, DeliveryResult | undefined>();
        let retry = false;
        const transfer = (file: DeliveryFile) =>
          deliverFile(caller, attachmentsDir, file).pipe(
            Effect.tap((result) =>
              Effect.sync(() => {
                delivered.set(file.id, result);
              }),
            ),
            Effect.catch(() => {
              retry = true;
              return Effect.succeed(undefined);
            }),
          );
        const send = (files: readonly ChatAttachment[]) =>
          Effect.forEach(
            files,
            (file) => {
              if (file.delivery && file.delivery.state !== "pending") return Effect.void;
              if ("forwarded" in file && file.forwarded && !file.reuse && !file.delivery)
                return Effect.void;
              return transfer({
                id: file.id,
                name: file.name,
                mimeType: file.mimeType,
                messageId:
                  item?.type === "user_input_request" && item.questionAnswer
                    ? `async-answer:${item.questionAnswer.requestId}`
                    : undefined,
                forwarded: "forwarded" in file && file.forwarded,
                reuse: "reuse" in file ? file.reuse : undefined,
              }).pipe(Effect.asVoid);
            },
            { concurrency: 3, discard: true },
          );
        const updated = <A extends ChatAttachment>(file: A): A => {
          const result = delivered.get(file.id);
          if (!result) {
            if (!delivered.has(file.id) || file.delivery?.state !== "pending") return file;
            const { delivery: _pending, ...rest } = file;
            return rest as A;
          }
          const next = { ...file, ...result };
          // A retry still has to bind the version the person selected.
          if (result.delivery.state === "confirmed" && "reuse" in next) {
            const { reuse: _selection, ...rest } = next;
            return rest as A;
          }
          return next;
        };
        let nextItem: OrchestrationV2TurnItem | null = item;
        if (message) {
          yield* send(message.attachments);
          if (item?.type === "user_message")
            nextItem = { ...item, attachments: item.attachments.map(updated) };
        } else if (item?.type === "user_input_request" && item.questionAnswer) {
          const groups = Object.entries(item.questionAnswer.attachmentsByQuestionId);
          yield* send(groups.flatMap(([, files]) => files));
          nextItem = {
            ...item,
            questionAnswer: {
              ...item.questionAnswer,
              attachmentsByQuestionId: Object.fromEntries(
                groups.map(([key, files]) => [key, files.map(updated)]),
              ),
            },
          };
        } else if (item?.type === "dynamic_tool") {
          const pending = pendingPublication(item);
          if (!pending) return yield* finish;
          const source = yield* publicationSource(threadId, pending);
          if (!source) return yield* finish;
          const result = yield* transfer(source);
          if (retry) return;
          if (!result && !(pending.publishedFile ?? pending.htmlRender).delivery)
            return yield* finish;
          nextItem = withPublication(item, pending, result);
        }
        const events: OrchestrationV2DomainEvent[] = [];
        const common = { threadId, occurredAt: yield* DateTime.now, cleanup: true as const };
        if (message) {
          const attachments = message.attachments.map(updated);
          if (JSON.stringify(attachments) !== JSON.stringify(message.attachments))
            events.push({
              ...common,
              id: yield* ids.allocate.event({ threadId }),
              type: "message.updated",
              payload: { ...message, attachments },
            });
        }
        if (nextItem && JSON.stringify(nextItem) !== JSON.stringify(item))
          events.push({
            ...common,
            id: yield* ids.allocate.event({ threadId }),
            type: "turn-item.updated",
            payload: nextItem,
          });
        if (events.length) {
          // The upload can outlast an edit, reaction or queue promotion. Never overwrite one.
          const written = yield* sink.write({
            events,
            onlyIf: read.pipe(
              Effect.map(
                (current) => JSON.stringify(current) === JSON.stringify({ item, message }),
              ),
              Effect.orElseSucceed(() => false),
            ),
          });
          if (!written.length) return;
        }
        if (
          !retry &&
          ![...delivered.values()].some((result) => result?.delivery.state === "pending")
        )
          yield* finish;
      },
      Effect.catch(() => Effect.logWarning("Could not update a file delivery. Will retry.")),
    ),
    { discard: true, concurrency: 3 },
  );
});

const retryError = (reason: AttachmentRetryDeliveryError["reason"], message: string) =>
  new AttachmentRetryDeliveryError({ reason, message });

/** Queues one failed delivery again, on every record of this thread that shows it. */
export const retryDelivery = Effect.fn("fileDelivery.requeue")(
  function* ({ threadId, operationId }: AttachmentRetryDeliveryInput) {
    const sql = yield* SqlClient.SqlClient;
    const sink = yield* EventSinkV2;
    const store = yield* ProjectionStoreV2;
    const ids = yield* IdAllocatorV2;
    const thread = yield* store.findThread(threadId);
    if (!thread || thread.deletedAt !== null)
      return yield* retryError("not_found", "This conversation is unavailable.");

    // Records can hold any operation ID. It counts only where it belongs to the record's own file.
    const found: FileDelivery[] = [];
    const failed = (delivery: FileDelivery | undefined, id: string) => {
      if (delivery?.operationId !== operationId || operationFor(threadId, id) !== operationId)
        return false;
      found.push(delivery);
      return delivery.state === "failed";
    };
    const pending = { operationId, state: "pending" as const };

    const read = Effect.gen(function* () {
      const messageIds = yield* sql<{ id: MessageId }>`
        SELECT message_id id FROM orchestration_v2_projection_messages
        WHERE thread_id=${threadId} AND instr(payload_json, ${operationId})`;
      const itemIds = yield* sql<{ id: TurnItemId }>`
        SELECT turn_item_id id FROM orchestration_v2_projection_turn_items
        WHERE thread_id=${threadId} AND type IN ('user_message','user_input_request','dynamic_tool')
          AND instr(payload_json, ${operationId})`;
      const messages = yield* store.getMessagesById(
        threadId,
        messageIds.map(({ id }) => id),
      );
      const items = yield* Effect.forEach(itemIds, ({ id }) =>
        store.getTurnItem({ threadId, itemId: id }),
      );
      return { messages: [...messages.values()], items: items.filter((item) => item !== null) };
    });

    // Another update of the same records can win the write. Start over from what it left.
    for (let attempt = 0; attempt < 3; attempt++) {
      found.length = 0;
      let needsHostRecord = false;
      const requeue = <A extends ChatAttachment>(file: A): A => {
        if (!failed(file.delivery, file.id)) return file;
        if ("forwarded" in file && file.forwarded && !file.reuse) needsHostRecord = true;
        return { ...file, delivery: pending };
      };
      const records = yield* read;
      const common = { threadId, occurredAt: yield* DateTime.now, cleanup: true as const };
      const events: OrchestrationV2DomainEvent[] = [];
      for (const message of records.messages) {
        const attachments = message.attachments.map(requeue);
        if (attachments.some((file, i) => file !== message.attachments[i]))
          events.push({
            ...common,
            id: yield* ids.allocate.event({ threadId }),
            type: "message.updated",
            payload: { ...message, attachments },
          });
      }
      for (const item of records.items) {
        let next: OrchestrationV2TurnItem = item;
        if (item.type === "user_message")
          next = { ...item, attachments: item.attachments.map(requeue) };
        else if (item.type === "user_input_request" && item.questionAnswer)
          next = {
            ...item,
            questionAnswer: {
              ...item.questionAnswer,
              attachmentsByQuestionId: Object.fromEntries(
                Object.entries(item.questionAnswer.attachmentsByQuestionId).map(([key, files]) => [
                  key,
                  files.map(requeue),
                ]),
              ),
            },
          };
        else if (item.type === "dynamic_tool") {
          const publication = publicationWith(item, failed);
          if (publication && (yield* publicationSource(threadId, publication)))
            next = withPublication(item, publication, { delivery: pending });
        }
        if (JSON.stringify(next) !== JSON.stringify(item))
          events.push({
            ...common,
            id: yield* ids.allocate.event({ threadId }),
            type: "turn-item.updated",
            payload: next,
          });
      }
      const refused = found.find(({ state }) => state === "failed");
      // A repeated request finds the delivery already on its way or saved.
      if (found.length && !refused) return { ok: true as const };
      if (!refused || !events.length)
        return yield* retryError("not_found", "This conversation has no such failed file.");
      if (!canRetryDelivery(refused))
        return yield* retryError("not_retryable", "Sending this file again cannot help.");
      // Reset the host first. If this server stops before the write, the file still shows as failed.
      const known = yield* retryOnHost(
        { threadId, parentThreadId: thread.lineage.parentThreadId },
        operationId,
      );
      if (!known && needsHostRecord)
        return yield* retryError("not_retryable", "Select the original file version again.");
      const written = yield* sink.write({
        events,
        retryDeliveries: true,
        onlyIf: read.pipe(
          Effect.map((current) => JSON.stringify(current) === JSON.stringify(records)),
          Effect.orElseSucceed(() => false),
        ),
      });
      if (written.length) return { ok: true as const };
    }
    return yield* Effect.fail("busy");
  },
  Effect.mapError((error) =>
    error instanceof AttachmentRetryDeliveryError
      ? error
      : retryError("unavailable", "Files cannot be saved right now. Try again later."),
  ),
);

export const startFileDelivery = Effect.all(
  [
    forkParked(
      Effect.forever(
        importHistory().pipe(
          Effect.catch(() => Effect.succeed(false)),
          Effect.flatMap((more) => Effect.sleep(more ? "1 second" : "1 minute")),
        ),
      ),
    ),
    forkParked(
      Effect.forever(
        updateDeliveries().pipe(
          Effect.catch(() => Effect.logWarning("Could not read file deliveries. Will retry.")),
          Effect.andThen(Effect.sleep("1 second")),
        ),
      ),
    ),
  ],
  { discard: true },
);
