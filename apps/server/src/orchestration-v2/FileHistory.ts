import { ChatAttachment, type ThreadId } from "@seszat/contracts";
import { htmlRenderFileName } from "@seszat/shared/htmlRender";
import { htmlRenderFromToolItem, publishedFileFromToolItem } from "@seszat/shared/toolOutput";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import { loadPeople } from "../auth/OidcAuth.ts";
import { ServerConfig } from "../config.ts";
import { deliverFile, historySupport, UNTITLED_PAGE, type DeliveryFile } from "../fileDelivery.ts";
import { htmlHistory } from "../htmlRender/HtmlRender.ts";
import { publications } from "../mcp/toolkits/attachment/publications.ts";
import {
  parseThreadSegmentFromAttachmentId,
  toSafeThreadAttachmentSegment,
} from "../attachmentStore.ts";
import { ProjectionStoreV2 } from "./ProjectionStore.ts";

const decode = Schema.decodeUnknownOption(Schema.fromJsonString(ChatAttachment));
const decodeTool = Schema.decodeUnknownOption(
  Schema.fromJsonString(
    Schema.Struct({
      toolName: Schema.NullOr(Schema.String),
      output: Schema.optionalKey(Schema.Unknown),
    }),
  ),
);
const batchSize = 32;

// The publication indexes know neither the time nor, before they kept it, the title of a page.
// The tool result in the conversation has both. Results from before the indexes name no document.
// Each of those is a separate file that only the conversation still records.
const published = Effect.fnUntraced(function* (threadId: ThreadId) {
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* sql<{ item: string; at: string; message_id: string | null }>`
    SELECT i.payload_json item, coalesce(i.payload_json->>'completedAt', i.updated_at) at,
      r.payload_json->>'userMessageId' message_id
    FROM orchestration_v2_projection_turn_items i
    LEFT JOIN orchestration_v2_projection_runs r ON r.run_id=i.run_id
    WHERE i.thread_id=${threadId} AND i.type='dynamic_tool' AND i.status='completed'
      AND (i.payload_json LIKE '%htmlRender%' OR i.payload_json LIKE '%publishedFile%')
    ORDER BY i.ordinal DESC`;
  const known = new Map<string, { createdAt: string; title?: string; unindexed?: DeliveryFile }>();
  for (const { item, at, message_id } of rows) {
    const source = { createdAt: at, messageId: message_id ?? undefined };
    const tool = decodeTool(item);
    if (tool._tag === "None") continue;
    const page = htmlRenderFromToolItem(tool.value);
    if (page)
      known.set(page.attachmentId, {
        createdAt: at,
        title: page.title,
        ...(!page.fileId && {
          unindexed: {
            ...source,
            id: page.attachmentId,
            name: htmlRenderFileName(page.title),
            mimeType: "text/html",
          },
        }),
      });
    const file = publishedFileFromToolItem(tool.value);
    if (file)
      known.set(file.id, {
        createdAt: at,
        ...(!file.fileId && {
          unindexed: { ...source, id: file.id, name: file.name, mimeType: file.mimeType },
        }),
      });
  }
  return known;
});

// Read only committed sends and replies. Neither text nor the directory of pending uploads is
// evidence of a publication. The two publication indexes are authoritative. A tool result counts
// only without a document identity, which every indexed publication has, and never for a file
// that came with a message, since those have their own rules above.
const collect = Effect.fnUntraced(function* (threadId: ThreadId) {
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* sql<{ file: string; message_id: string | null; at: string }>`
    SELECT a.value file, m.message_id, m.created_at at FROM orchestration_v2_projection_messages m,
      json_each(m.payload_json, '$.attachments') a
    WHERE m.thread_id=${threadId} AND m.payload_json->>'senderSubject' IS NULL
      AND ((m.role='user' AND m.payload_json->>'createdBy'='user') OR m.role='assistant')
    UNION ALL
    SELECT a.value, 'async-answer:' || json_extract(i.payload_json, '$.questionAnswer.requestId'),
      coalesce(i.payload_json->>'completedAt', i.updated_at)
    FROM orchestration_v2_projection_turn_items i,
      json_each(i.payload_json, '$.questionAnswer.attachmentsByQuestionId') q,
      json_each(q.value) a
    WHERE i.thread_id=${threadId} AND i.type='user_input_request'`;
  const files = new Map<string, DeliveryFile>();
  let unavailable = 0;
  for (const row of rows) {
    const decoded = decode(row.file);
    if (decoded._tag === "None") {
      unavailable++;
      continue;
    }
    const file = decoded.value;
    if (
      file.fileRef?.delivery === "confirmed" ||
      file.delivery ||
      ("forwarded" in file && file.forwarded)
    )
      continue;
    files.set(file.id, {
      ...file,
      messageId: row.message_id ?? undefined,
      createdAt: row.at,
    });
  }
  const known = yield* published(threadId);
  const index = yield* publications(threadId).pipe(Effect.option);
  if (index._tag === "Some") {
    for (const entry of index.value.entries)
      files.set(entry.file.id, {
        ...index.value.deliveryFile(entry),
        createdAt: known.get(entry.file.id)?.createdAt ?? files.get(entry.file.id)?.createdAt,
      });
  } else unavailable++;
  const pages = yield* htmlHistory(threadId).pipe(Effect.option);
  if (pages._tag === "Some") {
    for (const page of pages.value) {
      const { createdAt, title } = known.get(page.id) ?? {};
      files.set(page.id, {
        ...page,
        createdAt,
        ...(page.name === UNTITLED_PAGE && title && { name: htmlRenderFileName(title) }),
      });
    }
  } else unavailable++;
  const sent = yield* sql<{ id: string }>`
    SELECT a.value->>'id' id FROM orchestration_v2_projection_messages m,
      json_each(m.payload_json, '$.attachments') a WHERE m.thread_id=${threadId}`;
  const attached = new Set(sent.map(({ id }) => id));
  const segment = toSafeThreadAttachmentSegment(threadId);
  for (const [id, { unindexed }] of known)
    // A fork repeats the results of its source. The source delivers those files.
    if (
      unindexed &&
      !files.has(id) &&
      !attached.has(id) &&
      parseThreadSegmentFromAttachmentId(id) === segment
    )
      files.set(id, unindexed);
  return { files, unavailable };
});

const importThread = Effect.fnUntraced(function* (threadId: ThreadId, owner: string | null) {
  const store = yield* ProjectionStoreV2;
  const { attachmentsDir } = yield* ServerConfig;
  const { files, unavailable } = yield* collect(threadId);
  const counts = { imported: 0, pending: 0, unavailable, excluded: 0 };
  for (const file of files.values()) {
    const thread = yield* store.findThread(threadId);
    if (!thread || thread.deletedAt !== null || (thread.ownerSubject ?? owner) !== owner) break;
    const caller = { threadId, parentThreadId: thread.lineage.parentThreadId, history: true };
    const result = yield* deliverFile(caller, attachmentsDir, file).pipe(
      Effect.orElseSucceed(() => undefined),
    );
    const delivery = result?.delivery;
    if (!delivery || delivery.state === "pending") counts.pending++;
    else if (delivery.state === "confirmed") counts.imported++;
    else if (["missing", "invalid"].includes(delivery.reason ?? "")) counts.unavailable++;
    else counts.excluded++;
  }
  return counts;
});

// Progress is disposable. The durable per-file checkpoints are the host's operation IDs,
// shared with normal delivery, including a crash between capture and this local write.
export const importHistory = Effect.fn("fileHistory.batch")(function* (now = Date.now()) {
  const sql = yield* SqlClient.SqlClient;
  const owner = (yield* loadPeople())?.environmentOwnerSubject ?? null;
  const eligible = sql`t.deleted_at IS NULL AND (t.payload_json->>'ownerSubject' IS NULL OR t.payload_json->>'ownerSubject'=${owner})`;
  const [first] = yield* sql<{
    thread_id: ThreadId;
  }>`SELECT thread_id FROM orchestration_v2_projection_threads t WHERE ${eligible} LIMIT 1`;
  if (!first) return false;
  const { enabled, describes } = yield* historySupport({ threadId: first.thread_id });
  if (!enabled) return false;
  // A new name reads every conversation once more: when the import covers more files, and once
  // the home can correct dates and titles.
  const progress = sql(describes ? "file_history_2_described" : "file_history_2");
  yield* sql`CREATE TABLE IF NOT EXISTS ${progress} (
    thread_id TEXT PRIMARY KEY, updated_at TEXT, checked INTEGER, retry INTEGER,
    imported INTEGER, pending INTEGER, unavailable INTEGER, excluded INTEGER)`;
  const batch = yield* sql<{ thread_id: ThreadId; updated_at: string }>`
    SELECT t.thread_id,t.updated_at FROM orchestration_v2_projection_threads t
    LEFT JOIN ${progress} h USING(thread_id)
    WHERE ${eligible} AND (h.thread_id IS NULL OR h.retry <= ${now}
      OR (h.updated_at <> t.updated_at AND h.checked <= ${now - 60000}))
    ORDER BY h.checked, t.thread_id LIMIT ${batchSize}`;
  for (const row of batch) {
    const { imported, pending, unavailable, excluded } = yield* importThread(
      row.thread_id,
      owner,
    ).pipe(Effect.orElseSucceed(() => ({ imported: 0, pending: 0, unavailable: 1, excluded: 0 })));
    const retry = pending ? now + 60000 : unavailable ? now + 3600000 : null;
    yield* sql`INSERT OR REPLACE INTO ${progress} VALUES
      (${row.thread_id},${row.updated_at},${now},${retry},${imported},${pending},${unavailable},${excluded})`;
  }
  if (batch.length) {
    const [coverage] = yield* sql`SELECT count(*) threads, count(*)-count(h.thread_id) unchecked,
      sum(imported) imported, sum(pending) pending, sum(unavailable) unavailable, sum(excluded) excluded
      FROM orchestration_v2_projection_threads t LEFT JOIN ${progress} h USING(thread_id)
      WHERE ${eligible}`;
    yield* Effect.logInfo("File history coverage", coverage);
  }
  return batch.length === batchSize;
});
