import { FileDelivery, FileRef, type ThreadId } from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { FetchHttpClient, HttpClient, HttpClientRequest, HttpClientResponse } from "effect/http";
import { openMediaFile, streamMediaFile } from "./assets/MediaFile.ts";
import { HostFileService } from "./HostExtension.ts";
import {
  createDeterministicAttachmentId,
  parseThreadSegmentFromAttachmentId,
  attachmentPathsById,
  toSafeThreadAttachmentSegment,
} from "./attachmentStore.ts";

export interface DeliveryCaller {
  readonly threadId: ThreadId;
  readonly history?: boolean;
  readonly messageId?: string | undefined;
  readonly parentThreadId?: string | null | undefined;
}
export interface DeliveryFile {
  readonly id: string;
  readonly name: string;
  readonly mimeType: string;
  readonly messageId?: string | undefined;
  /** When the conversation got the file. Only a history import knows it. */
  readonly createdAt?: string | undefined;
  readonly previous?: () => DeliveryFile | undefined;
  readonly revisionOf?: string | undefined;
  readonly sourcePath?: string | undefined;
  readonly forwarded?: boolean | undefined;
  readonly reuse?: { readonly itemId: string; readonly revisionId: string } | undefined;
}
export interface DeliveryResult {
  readonly delivery: FileDelivery;
  readonly fileRef?: FileRef;
  readonly sourcePath?: string;
}

const Answer = Schema.Struct({
  ...FileDelivery.fields,
  fileRef: Schema.optionalKey(FileRef),
  name: Schema.optionalKey(Schema.String),
  createdAt: Schema.optionalKey(Schema.String),
});
const Support = Schema.Struct({
  enabled: Schema.Boolean,
  history: Schema.optionalKey(Schema.Boolean),
  describes: Schema.optionalKey(Schema.Boolean),
});

/** What a page is called while no title is known. The home replaces only this name. */
export const UNTITLED_PAGE = "HTML.html";
const deliveryName = (name: string) => name.replace(/[\\/\p{Cc}]+/gu, " ").trim() || "File";

// The bridge restarts independently. Never carry its credentials across requests or redirects.
const request = Effect.fn("fileDelivery.request")(
  function* (
    caller: DeliveryCaller,
    suffix: string,
    upload?: { path: string; query: Record<string, string> },
    method: "GET" | "POST" | "PATCH" = "GET",
  ) {
    const endpoint = (yield* HostFileService)?.();
    if (!endpoint || !/^http:\/\/127\.0\.0\.1:\d+$/.test(endpoint.url) || !endpoint.token)
      return yield* Effect.fail("offline");
    const url = `${endpoint.url}/files/deliveries${suffix}`;
    const http = yield* HttpClient.HttpClient;
    let req = HttpClientRequest.make(method)(url);
    if (upload) {
      const file = yield* openMediaFile(upload.path).pipe(Effect.mapError(() => "invalid"));
      if (!file) return yield* Effect.fail("invalid");
      const body = file.info.size === 0n ? Stream.empty : streamMediaFile(file, 0n, file.info.size);
      if (!body) return yield* Effect.fail("invalid");
      req = HttpClientRequest.put(url).pipe(
        HttpClientRequest.setUrlParams(upload.query),
        HttpClientRequest.bodyStream(body, { contentLength: Number(file.info.size) }),
      );
    }
    return yield* http
      .execute(
        req.pipe(
          HttpClientRequest.bearerToken(endpoint.token),
          HttpClientRequest.setHeaders({
            "x-seszat-thread-id": caller.threadId,
            ...(caller.parentThreadId && { "x-seszat-parent-thread-id": caller.parentThreadId }),
          }),
        ),
      )
      .pipe(Effect.timeout(upload ? "5 minutes" : "10 seconds"));
  },
  Effect.scoped,
  Effect.provide(FetchHttpClient.layer),
  Effect.provideService(FetchHttpClient.RequestInit, { redirect: "error" }),
);

const support = Effect.fn("fileDelivery.support")(function* (caller: DeliveryCaller, query = "") {
  if (!(yield* HostFileService)) return { enabled: false };
  const response = yield* request(caller, query);
  if (response.status === 404) return { enabled: false };
  if (response.status !== 200) return yield* Effect.fail("offline");
  return yield* HttpClientResponse.schemaBodyJson(Support)(response);
});
export const deliveryEnabled = (caller: DeliveryCaller) =>
  support(caller).pipe(Effect.map(({ enabled }) => enabled));
/** `describes` tells that the home also corrects the date and title of files it already has. */
export const historySupport = (caller: DeliveryCaller) =>
  support(caller, "?history=1").pipe(
    Effect.map(({ enabled, history, describes }) => ({
      enabled: enabled && history === true,
      describes: describes === true,
    })),
  );

/** Only an existing operation can recover a selection discarded by an older server. */
export const retryOnHost = Effect.fn("fileDelivery.retry")(function* (
  caller: DeliveryCaller,
  operationId: string,
) {
  if (!(yield* deliveryEnabled(caller))) return yield* Effect.fail("offline");
  const { status } = yield* request(caller, `/${operationId}/retry`, undefined, "POST");
  if (status !== 200 && status !== 404) return yield* Effect.fail("offline");
  return status === 200;
});

export const operationFor = (threadId: ThreadId, id: string) =>
  createDeterministicAttachmentId(threadId, id)!;

// Distinguish an absent copy from an inaccessible one. Never follow a link to a replacement.
const retainedPath = Effect.fnUntraced(function* (attachmentsDir: string, attachmentId: string) {
  const fs = yield* FileSystem.FileSystem;
  for (const path of attachmentPathsById({ attachmentsDir, attachmentId })) {
    const info = yield* fs
      .lstat(path)
      .pipe(
        Effect.catch((error) =>
          error.reason._tag === "NotFound"
            ? Effect.succeed(undefined)
            : Effect.fail(error.reason._tag === "PermissionDenied" ? "invalid" : error),
        ),
      );
    if (info) return info.type === "File" ? path : null;
  }
  return undefined;
});

// A failed support probe leaves the work queued without claiming that the library is enabled.
// Only pass the immutable thread copy. The path the agent originally named is display metadata.
export const deliverFile = Effect.fn("fileDelivery.deliver")(function* (
  caller: DeliveryCaller,
  attachmentsDir: string,
  file: DeliveryFile,
  wait = false,
) {
  const { enabled } = caller.history
    ? yield* historySupport(caller)
    : { enabled: yield* deliveryEnabled(caller) };
  if (!enabled) return undefined;
  const { threadId } = caller;
  const operationId = operationFor(threadId, file.id);
  const failed = (reason: string): DeliveryResult => ({
    delivery: { operationId, state: "failed", reason },
  });
  const segment = toSafeThreadAttachmentSegment(threadId);
  const belongs = (id: string) =>
    segment && /^[a-z0-9_-]+$/i.test(id) && parseThreadSegmentFromAttachmentId(id) === segment;
  if (!operationId || !belongs(file.id)) return failed("missing");

  const status = (id: string, upload?: { path: string; query: Record<string, string> }) =>
    Effect.gen(function* () {
      const response = yield* request(caller, `/${id}`, upload);
      if (!upload && response.status === 404) return undefined;
      if ([400, 403, 409, 410, 413].includes(response.status))
        return { operationId: id, state: "failed" as const, reason: "refused" };
      if (response.status !== 200) return yield* Effect.fail("offline");
      const answer = yield* HttpClientResponse.schemaBodyJson(Answer)(response);
      if (answer.operationId !== id) return yield* Effect.fail("invalid");
      return answer;
    });
  // An import, also one from before this existed, files the version under its day and a page
  // without a title. An earlier home leaves the date out of its answer and is not asked.
  const describe = (id: string, known: typeof Answer.Type) =>
    Effect.gen(function* () {
      if (!known.createdAt) return;
      const earlier =
        file.createdAt && Date.parse(file.createdAt) < Date.parse(known.createdAt)
          ? { createdAt: file.createdAt }
          : undefined;
      const name = deliveryName(file.name);
      const named = known.name === UNTITLED_PAGE && name !== UNTITLED_PAGE ? { name } : undefined;
      if (!earlier && !named) return;
      const query = new URLSearchParams({ ...earlier, ...named });
      const { status } = yield* request(caller, `/${id}?${query}`, undefined, "PATCH");
      // The bridge on this computer can be older than the home.
      if (status !== 200 && status !== 405) return yield* Effect.fail("offline");
    });
  return yield* Effect.gen(function* (): Effect.fn.Return<
    DeliveryResult,
    unknown,
    FileSystem.FileSystem
  > {
    // Walk only the requested publication's own history. An existing operation is authoritative,
    // including a refusal or deletion. Only a live publication may start fresh after a gap.
    const missing: Array<{ source: DeliveryFile; path: string }> = [];
    const seen = new Set<string>();
    let source = file;
    let answer = yield* status(operationId);
    // A forwarded copy is never a new document, even if the operation vanished after retry.
    if (!answer && file.forwarded && !file.reuse) return failed("unsupported");
    while (!answer) {
      const path = yield* retainedPath(attachmentsDir, source.id);
      if (path === undefined && missing.length) {
        if (caller.history)
          return { delivery: { operationId, state: "pending", reason: "waiting_for_base" } };
        break;
      }
      if (!path) return failed(missing.length ? "missing_base" : "missing");
      missing.push({ source, path });
      if (!source.revisionOf) break;
      seen.add(source.id);
      if (!belongs(source.revisionOf) || seen.has(source.revisionOf)) return failed("missing_base");
      answer = yield* status(operationFor(threadId, source.revisionOf));
      if (answer) break;
      const previous = source.previous?.();
      if (!previous || previous.id !== source.revisionOf) return failed("missing_base");
      source = previous;
    }
    for (const { source, path } of missing.reverse()) {
      const query: Record<string, string> = {
        name: deliveryName(source.name),
        mime: source.mimeType,
        attachmentId: source.id,
      };
      const messageId = source.messageId ?? (source === file ? caller.messageId : undefined);
      if (caller.history) query.history = "1";
      if (messageId) query.messageId = messageId;
      if (source.reuse) {
        query.reuseItemId = source.reuse.itemId;
        query.reuseRevisionId = source.reuse.revisionId;
      }
      if (answer) {
        if (answer.state === "pending")
          return { delivery: { operationId, state: "pending", reason: "waiting_for_base" } };
        if (answer.state !== "confirmed" || answer.fileRef?.delivery !== "confirmed")
          return failed("missing_base");
        query.itemId = answer.fileRef.itemId;
        query.baseRevisionId = answer.fileRef.revisionId;
      }
      answer = yield* status(operationFor(threadId, source.id), { path, query });
      if (!answer) return failed("invalid");
    }
    if (!answer) return failed("invalid");
    // A quick confirmation goes straight into the tool result. Long transfers are followed by the worker.
    if (wait)
      for (const delay of [40, 100, 250, 500]) {
        if (answer.state !== "pending") break;
        yield* Effect.sleep(delay);
        answer = (yield* status(operationId)) ?? answer;
      }
    if (caller.history && answer.state === "confirmed") yield* describe(operationId, answer);
    const { fileRef, name: _name, createdAt: _createdAt, ...delivery } = answer;
    if (delivery.state !== "confirmed") return { delivery };
    // Splitting or merging documents can move the selected revision to another item.
    if (
      fileRef?.delivery !== "confirmed" ||
      (file.reuse && fileRef.revisionId !== file.reuse.revisionId)
    )
      return failed("invalid");
    return { delivery, fileRef };
  }).pipe(
    Effect.orElseSucceed((error): DeliveryResult =>
      error === "invalid"
        ? failed("invalid")
        : {
            delivery: { operationId, state: "pending", reason: "unavailable" },
          },
    ),
    // Correlate the local link with this explicit publication even if another device
    // sees the confirmation first. A failed transfer must leave the link alone.
    Effect.map((result) =>
      file.sourcePath && result.delivery.state !== "failed"
        ? { ...result, sourcePath: file.sourcePath }
        : result,
    ),
  );
});
