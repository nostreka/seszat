import {
  FILE_REF_VERSION,
  type ChatAttachment,
  type FileRef,
  type FileRefOrigin,
} from "@seszat/contracts";

import type { HtmlRenderReference } from "./htmlRender.ts";

/**
 * Stable key for an attachment or HTML page that predates `fileRef`. Only the exact id counts: files with the same
 * name or content stay separate, and so does the same id in another Space.
 */
export const legacyFileKey = (spaceId: string, origin: "attachment" | "html", legacyId: string) =>
  `legacy:${JSON.stringify([spaceId, origin, legacyId])}`;

/**
 * Saved and catalog files already have an item id, which stays as it is so reads by it still work.
 * Nothing recorded whether a legacy file was delivered, so its delivery stays unknown.
 */
export function legacyFileRef(input: {
  readonly spaceId: string;
  readonly origin: FileRefOrigin;
  readonly legacyId: string;
  readonly revisionId?: string;
  readonly currentRevisionId?: string;
}): FileRef {
  const { origin } = input;
  const revisionId = input.revisionId ?? input.legacyId;
  return {
    version: FILE_REF_VERSION,
    spaceId: input.spaceId,
    itemId:
      origin === "attachment" || origin === "html"
        ? legacyFileKey(input.spaceId, origin, input.legacyId)
        : input.legacyId,
    revisionId,
    currentRevisionId: input.currentRevisionId ?? revisionId,
    origin,
    delivery: "unknown",
  };
}

type PublishedAttachment = Pick<ChatAttachment, "id" | "fileRef"> & {
  readonly fileId?: string;
  readonly version?: number;
};

export function attachmentFileRef(
  spaceId: string,
  attachment: PublishedAttachment,
  known: ReadonlyArray<PublishedAttachment> = [],
): FileRef {
  if (attachment.fileRef) return attachment.fileRef;
  const fileId = attachment.fileId ?? attachment.id;
  const current = known.reduce(
    (latest, candidate) =>
      candidate.fileId === fileId && (candidate.version ?? 0) > (latest.version ?? 0)
        ? candidate
        : latest,
    attachment,
  );
  return legacyFileRef({
    spaceId,
    origin: "attachment",
    legacyId: fileId,
    revisionId: attachment.id,
    currentRevisionId: current.id,
  });
}

/**
 * Pages are versions of one file only when `html_render` chained them, which gives them one
 * `fileId`. `known` holds the references read so far; the newest of the chain is the current one.
 */
export function htmlFileRef(
  spaceId: string,
  reference: HtmlRenderReference,
  known: ReadonlyArray<HtmlRenderReference> = [],
): FileRef {
  if (reference.fileRef) return reference.fileRef;
  const { fileId } = reference;
  const current =
    fileId === undefined
      ? reference
      : known.reduce(
          (newest, candidate) =>
            candidate.fileId === fileId && (candidate.version ?? 0) > (newest.version ?? 0)
              ? candidate
              : newest,
          reference,
        );
  return legacyFileRef({
    spaceId,
    origin: "html",
    legacyId: fileId ?? reference.attachmentId,
    revisionId: reference.attachmentId,
    currentRevisionId: current.attachmentId,
  });
}
