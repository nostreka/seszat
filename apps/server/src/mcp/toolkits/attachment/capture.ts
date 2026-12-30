// oxlint-disable effecttsgo/node-builtin-import -- synchronous path parsing only
import * as NodePath from "node:path";

import {
  AttachmentCreateUploadUrlInput,
  PROVIDER_SEND_TURN_MAX_DIRECT_FILE_BYTES,
  ATTACHMENT_UPLOAD_URL_TTL_MS,
  type ChatAttachment,
  ChatAttachmentId,
  isProviderSendTurnSupportedImageMimeType,
  OrchestratorMcpFailure,
  PROVIDER_SEND_TURN_MAX_FILE_BYTES,
  PROVIDER_SEND_TURN_MAX_IMAGE_BYTES,
} from "@seszat/contracts";
import { isSvgAttachment } from "@seszat/shared/image";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import type * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Mime from "effect/http/Mime";

import * as Upload from "../../../assets/AttachmentUpload.ts";
import {
  mediaFileRevision,
  openMediaFile,
  readFileRevision,
  streamMediaFile,
} from "../../../assets/MediaFile.ts";
import { attachmentFileExtension, createPendingAttachmentId } from "../../../attachmentStore.ts";

const invalid = (message: string) =>
  new OrchestratorMcpFailure({ code: "invalid_request", message });
const unreadable = () => invalid("The file does not exist or cannot be read.");
const decodeUpload = Schema.decodeUnknownEffect(AttachmentCreateUploadUrlInput);

function describeFile(path: string, sizeBytes: number) {
  const name = NodePath.basename(path).trim();
  const extension = NodePath.extname(name).toLowerCase();
  const known =
    extension === "" ? undefined : Option.getOrUndefined(Mime.getType(name))?.toLowerCase();
  // A gzipped .svgz is not SVG text, and a claim would rename it to .svg.
  const mimeType =
    known === undefined || (isSvgAttachment({ name, mimeType: known }) && extension !== ".svg")
      ? "application/octet-stream"
      : known;
  // An image past the image limit can still travel as a file.
  const type =
    isProviderSendTurnSupportedImageMimeType(mimeType) &&
    sizeBytes <= PROVIDER_SEND_TURN_MAX_IMAGE_BYTES
      ? ("image" as const)
      : ("file" as const);
  return { type, name, mimeType, sizeBytes };
}

/**
 * Copies a regular file on this host into a new pending upload. The caller must first check that
 * the agent may read any host path, and afterwards record the owner of the returned id.
 */
export const capture = Effect.fn("mcp.attachment.capture")(function* (
  path: string,
  large: Effect.Effect<boolean, never, FileSystem.FileSystem> = Effect.succeed(false),
) {
  if (!NodePath.isAbsolute(path) || path.includes("\0")) {
    return yield* invalid("Give the absolute path of a file.");
  }
  const file = yield* openMediaFile(path).pipe(Effect.mapError(unreadable));
  if (file === null) {
    return yield* invalid("The path must name a regular file and contain no symbolic links.");
  }
  if (file.info.size === 0n) return yield* invalid("The file is empty.");
  const limit =
    file.info.size > BigInt(PROVIDER_SEND_TURN_MAX_FILE_BYTES) && (yield* large)
      ? PROVIDER_SEND_TURN_MAX_DIRECT_FILE_BYTES
      : PROVIDER_SEND_TURN_MAX_FILE_BYTES;
  if (file.info.size > BigInt(limit)) {
    return yield* invalid(`The file is larger than ${limit / 1024 / 1024} MB.`);
  }
  const described = describeFile(path, Number(file.info.size));
  yield* decodeUpload(described).pipe(
    Effect.mapError(() => invalid("The file name cannot be used for an attachment.")),
  );
  const body = streamMediaFile(file, 0n, file.info.size);
  if (body === null) return yield* unreadable();

  const id = ChatAttachmentId.make(
    createPendingAttachmentId(
      described.type === "file" ? attachmentFileExtension(described.name) : undefined,
    ),
  );
  const expiresAt = (yield* Clock.currentTimeMillis) + ATTACHMENT_UPLOAD_URL_TTL_MS;
  return yield* Effect.gen(function* () {
    const stored = yield* Upload.storeAttachmentUpload(
      { version: 1, kind: "attachment-upload", attachmentId: id, expiresAt, ...described },
      body,
    );
    // Checked before the store result, because a file that shrank also fails to store.
    // By path, because reading the stream closes the handle.
    if ((yield* readFileRevision(path)) !== mediaFileRevision(file.info)) {
      return yield* invalid("The file changed while it was being read. Try again.");
    }
    if (!stored.ok) {
      return yield* new OrchestratorMcpFailure({
        code: "orchestration_error",
        message: stored.detail,
      });
    }
    return { id, ...described } satisfies ChatAttachment as ChatAttachment;
  }).pipe(Effect.onError(() => Upload.deletePendingAttachment(id)));
}, Effect.scoped);
