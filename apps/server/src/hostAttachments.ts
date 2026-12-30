import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import { HttpClient, HttpClientRequest, HttpClientResponse } from "effect/http";

import { removeAttachmentFiles, resolveAttachmentPathById } from "./attachmentStore.ts";
import * as ServerConfig from "./config.ts";
import { HostAttachmentKeeperReader } from "./HostExtension.ts";

export interface KeptAttachment {
  readonly id: string;
  readonly name: string;
  readonly mimeType: string;
}

export interface KeptConversation {
  readonly threadId: string;
  readonly parentThreadId?: string | undefined;
}

export class HostAttachmentError extends Schema.TaggedError<HostAttachmentError>()(
  "HostAttachmentError",
  { message: Schema.String, cause: Schema.optional(Schema.Defect()) },
) {}

const Removed = Schema.Struct({ removed: Schema.Array(Schema.String) });

/** Files of deleted threads, for an embedding application that keeps them. */
export class HostAttachments extends Context.Reference<{
  /** Succeeds once the application has the file, or at once when none keeps files. */
  readonly keep: (input: {
    readonly conversation: KeptConversation;
    readonly file: KeptAttachment;
    readonly path: string;
  }) => Effect.Effect<void, HostAttachmentError>;
  /** Removes attachments whose document was deleted in the application. */
  readonly removeDeleted: Effect.Effect<void, HostAttachmentError>;
}>("seszat/HostAttachments", {
  defaultValue: () => ({ keep: () => Effect.void, removeDeleted: Effect.void }),
}) {}

const make = Effect.gen(function* () {
  const http = yield* HttpClient.HttpClient;
  const fileSystem = yield* FileSystem.FileSystem;
  const { attachmentsDir } = yield* ServerConfig.ServerConfig;
  const keeper = yield* HostAttachmentKeeperReader;
  const failed = (cause: unknown) =>
    new HostAttachmentError({ message: "The host could not take over attachments.", cause });

  return {
    keep: Effect.fn("HostAttachments.keep")(function* ({ conversation, file, path }) {
      const current = keeper();
      // A repeated cleanup finds the files it already handed over gone.
      if (current === undefined || !(yield* fileSystem.exists(path))) return;
      if (current.service === undefined) return yield* failed("The host is not available.");
      // The host refuses a name that could be a path, and any client can send one.
      const name = file.name.replace(/[\\/\p{Cc}]+/gu, " ").trim() || "File";
      const query = new URLSearchParams({ name, mime: file.mimeType });
      const request = yield* HttpClientRequest.put(
        `${current.service.url}/v1/attachments/${encodeURIComponent(file.id)}?${query}`,
      ).pipe(
        HttpClientRequest.bearerToken(current.service.token),
        HttpClientRequest.setHeaders({
          "x-seszat-thread-id": conversation.threadId,
          ...(conversation.parentThreadId === undefined
            ? {}
            : { "x-seszat-parent-thread-id": conversation.parentThreadId }),
        }),
        HttpClientRequest.bodyFile(path, { contentType: "application/octet-stream" }),
        Effect.provideService(FileSystem.FileSystem, fileSystem),
      );
      const response = yield* http.execute(request);
      if (response.status !== 200) return yield* failed(`HTTP ${response.status}`);
    }, Effect.mapError(failed)),
    removeDeleted: Effect.gen(function* () {
      const service = keeper()?.service;
      if (service === undefined) return;
      const response = yield* http.execute(
        HttpClientRequest.get(`${service.url}/v1/attachments`).pipe(
          HttpClientRequest.bearerToken(service.token),
        ),
      );
      if (response.status !== 200) return yield* failed(`HTTP ${response.status}`);
      const { removed } = yield* HttpClientResponse.schemaBodyJson(Removed)(response);
      for (const attachmentId of removed) {
        const path = resolveAttachmentPathById({ attachmentsDir, attachmentId });
        if (path !== null) yield* removeAttachmentFiles(fileSystem, path);
      }
    }).pipe(Effect.mapError(failed), Effect.withSpan("HostAttachments.removeDeleted")),
  };
});

export const layer = Layer.effect(HostAttachments, make);

/** Deletion in the application reaches this server within minutes. */
export const layerWorker = Layer.effectDiscard(
  Effect.gen(function* () {
    const attachments = yield* HostAttachments;
    yield* attachments.removeDeleted.pipe(
      Effect.catch((cause) => Effect.logDebug("Deleted attachments were not checked", { cause })),
      Effect.repeat(Schedule.spaced("5 minutes")),
      Effect.forkScoped,
    );
  }),
);
