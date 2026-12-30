import type {
  ChatAttachment,
  MessageId,
  OrchestrationV2DomainEvent,
  OrchestrationV2TurnItem,
  ThreadId,
  TurnItemId,
} from "@seszat/contracts";
import { IdAllocatorV2 } from "@seszat/provider-core/server/IdAllocator";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";
import { ServerConfig } from "../config.ts";
import { deliverFile, type DeliveryFile, type DeliveryResult } from "../fileDelivery.ts";
import { htmlDeliveryFile } from "../htmlRender/HtmlRender.ts";
import { publications } from "../mcp/toolkits/attachment/publications.ts";
import { forkParked } from "../serverActivation.ts";
import { importHistory } from "./FileHistory.ts";
import { pendingPublication } from "./deliveryItems.ts";
import { EventSinkV2 } from "./EventSink.ts";
import { ProjectionStoreV2 } from "./ProjectionStore.ts";

interface Row {
  thread_id: ThreadId;
  item_id: TurnItemId;
  message_id: MessageId | null;
  sequence: number;
}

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
              if ("forwarded" in file && file.forwarded && !file.reuse) return Effect.void;
              return transfer({
                id: file.id,
                name: file.name,
                mimeType: file.mimeType,
                messageId:
                  item?.type === "user_input_request" && item.questionAnswer
                    ? `async-answer:${item.questionAnswer.requestId}`
                    : undefined,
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
          if (result.delivery.state !== "pending" && "reuse" in next) {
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
          // A provider can echo arbitrary output. Only an authorized publication index supplies
          // the source, name and revision. Never upload anything named by a tool result alone.
          const file = pending.publishedFile;
          const index = file && (yield* publications(threadId));
          const entry = index?.entries.find((e) => e.file.id === file?.id);
          const source =
            index && entry
              ? index.deliveryFile(entry)
              : pending.htmlRender
                ? yield* htmlDeliveryFile(threadId, pending.htmlRender.attachmentId)
                : undefined;
          if (!source) return yield* finish;
          const result = yield* transfer(source);
          if (retry) return;
          const {
            delivery,
            sourcePath: _source,
            fileRef: _ref,
            ...publication
          } = file ?? pending.htmlRender!;
          if (!result && !delivery) return yield* finish;
          const structuredContent = file
            ? { publishedFile: { ...publication, ...result } }
            : { htmlRender: { ...publication, ...result } };
          const raw = item.output;
          // Keep the original MCP response available in item detail, including text blocks.
          const output =
            raw && typeof raw === "object" && !Array.isArray(raw)
              ? { ...raw, ...structuredContent, structuredContent }
              : { content: raw, structuredContent };
          nextItem = { ...item, output };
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
