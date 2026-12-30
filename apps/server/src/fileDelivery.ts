import { FileDelivery, FileRef, type ThreadId } from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Schema from "effect/Schema";
import { FetchHttpClient, HttpClient, HttpClientRequest, HttpClientResponse } from "effect/http";
import { HostFileService } from "./HostExtension.ts";
import {
  createDeterministicAttachmentId,
  parseThreadSegmentFromAttachmentId,
  resolveAttachmentPathById,
  toSafeThreadAttachmentSegment,
} from "./attachmentStore.ts";

export interface DeliveryCaller {
  readonly threadId: ThreadId;
  readonly messageId?: string | undefined;
  readonly parentThreadId?: string | null | undefined;
}
export interface DeliveryFile {
  readonly id: string;
  readonly name: string;
  readonly mimeType: string;
  readonly revisionOf?: string | undefined;
  readonly sourcePath?: string | undefined;
  readonly reuse?: { readonly itemId: string; readonly revisionId: string } | undefined;
}
export interface DeliveryResult {
  readonly delivery: FileDelivery;
  readonly fileRef?: FileRef;
  readonly sourcePath?: string;
}

const Answer = Schema.Struct({ ...FileDelivery.fields, fileRef: Schema.optionalKey(FileRef) });
const Support = Schema.Struct({ enabled: Schema.Boolean });

// The bridge restarts independently. Never carry its credentials across requests or redirects.
const request = Effect.fn("fileDelivery.request")(
  function* (
    caller: DeliveryCaller,
    suffix: string,
    upload?: { path: string; query: Record<string, string> },
  ) {
    const endpoint = (yield* HostFileService)?.();
    if (!endpoint || !/^http:\/\/127\.0\.0\.1:\d+$/.test(endpoint.url) || !endpoint.token)
      return yield* Effect.fail("offline");
    const url = `${endpoint.url}/files/deliveries${suffix}`;
    const http = yield* HttpClient.HttpClient;
    let req = HttpClientRequest.get(url);
    if (upload) {
      const fs = yield* FileSystem.FileSystem;
      const info = yield* fs.stat(upload.path);
      req = HttpClientRequest.put(url).pipe(
        HttpClientRequest.setUrlParams(upload.query),
        HttpClientRequest.bodyStream(fs.stream(upload.path), { contentLength: Number(info.size) }),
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
  Effect.provide(FetchHttpClient.layer),
  Effect.provideService(FetchHttpClient.RequestInit, { redirect: "error" }),
);

export const deliveryEnabled = Effect.fn("fileDelivery.support")(function* (
  caller: DeliveryCaller,
) {
  if (!(yield* HostFileService)) return false;
  const response = yield* request(caller, "");
  if (response.status === 404) return false;
  if (response.status !== 200) return yield* Effect.fail("offline");
  return (yield* HttpClientResponse.schemaBodyJson(Support)(response)).enabled;
});

export const operationFor = (threadId: ThreadId, id: string) =>
  createDeterministicAttachmentId(threadId, id)!;

// Only pass the immutable thread copy. The path the agent originally named is display metadata.
export const deliverFile = Effect.fn("fileDelivery.deliver")(function* (
  caller: DeliveryCaller,
  attachmentsDir: string,
  file: DeliveryFile,
  wait = false,
) {
  if (!(yield* HostFileService)) return undefined;
  const { threadId } = caller;
  const operationId = operationFor(threadId, file.id);
  const failed = (reason: string): DeliveryResult => ({
    delivery: { operationId, state: "failed", reason },
  });
  if (
    !operationId ||
    parseThreadSegmentFromAttachmentId(file.id) !== toSafeThreadAttachmentSegment(threadId)
  )
    return failed("missing");
  const status = (id: string) =>
    Effect.gen(function* () {
      const response = yield* request(caller, `/${id}`);
      if (response.status === 404) return undefined;
      if (response.status !== 200) return yield* Effect.fail("offline");
      const answer = yield* HttpClientResponse.schemaBodyJson(Answer)(response);
      if (answer.operationId !== id) return yield* Effect.fail("invalid");
      return answer;
    });
  return yield* Effect.gen(function* (): Effect.fn.Return<
    DeliveryResult | undefined,
    unknown,
    FileSystem.FileSystem
  > {
    let answer = yield* status(operationId);
    if (!answer) {
      if (!(yield* deliveryEnabled(caller))) return undefined;
      const path = resolveAttachmentPathById({ attachmentsDir, attachmentId: file.id });
      if (!path) return failed("missing");
      const query: Record<string, string> = { name: file.name, mime: file.mimeType };
      if (caller.messageId) query.messageId = caller.messageId;
      if (file.reuse) {
        query.reuseItemId = file.reuse.itemId;
        query.reuseRevisionId = file.reuse.revisionId;
      }
      if (file.revisionOf) {
        const base = yield* status(operationFor(threadId, file.revisionOf));
        if (base?.state === "pending")
          return { delivery: { operationId, state: "pending", reason: "waiting_for_base" } };
        if (base?.state !== "confirmed" || base.fileRef?.delivery !== "confirmed")
          return failed("missing_base");
        query.itemId = base.fileRef.itemId;
        query.baseRevisionId = base.fileRef.revisionId;
      }
      const response = yield* request(caller, `/${operationId}`, { path, query });
      if ([400, 403, 409, 413].includes(response.status)) return failed("refused");
      if (response.status !== 200) return yield* Effect.fail("offline");
      answer = yield* HttpClientResponse.schemaBodyJson(Answer)(response);
      if (answer.operationId !== operationId) return failed("invalid");
    }
    // A quick confirmation goes straight into the tool result. Long transfers are followed by the worker.
    if (wait)
      for (const delay of [40, 100, 250, 500]) {
        if (answer.state !== "pending") break;
        yield* Effect.sleep(delay);
        answer = (yield* status(operationId)) ?? answer;
      }
    const { fileRef, ...delivery } = answer;
    if (delivery.state !== "confirmed") return { delivery };
    if (
      fileRef?.delivery !== "confirmed" ||
      (file.reuse &&
        (fileRef.itemId !== file.reuse.itemId || fileRef.revisionId !== file.reuse.revisionId))
    )
      return failed("invalid");
    return { delivery, fileRef, ...(file.sourcePath && { sourcePath: file.sourcePath }) };
  }).pipe(
    Effect.orElseSucceed((): DeliveryResult => ({
      delivery: { operationId, state: "pending", reason: "unavailable" },
    })),
  );
});
