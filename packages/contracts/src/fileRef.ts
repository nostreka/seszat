import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

/** The `fileRef` version this server reads, sent as the `fileRefVersion` capability. */
export const FILE_REF_VERSION = 1;

export const FileRefOrigin = Schema.Literals(["attachment", "html", "saved", "file"]);
export type FileRefOrigin = typeof FileRefOrigin.Type;

export const FileRefDelivery = Schema.Literals(["unknown", "pending", "confirmed", "failed"]);
export type FileRefDelivery = typeof FileRefDelivery.Type;

/**
 * Names one file across versions. It grants no access: whoever resolves it checks the reader's
 * access to `spaceId` before showing anything, the title included.
 */
export const FileRef = Schema.Struct({
  version: Schema.Literal(FILE_REF_VERSION),
  spaceId: Schema.NonEmptyString,
  itemId: Schema.NonEmptyString,
  /** The version this message or record shows; it never moves. */
  revisionId: Schema.NonEmptyString,
  /** The file's newest version when the reference was made. */
  currentRevisionId: Schema.NonEmptyString,
  origin: FileRefOrigin,
  delivery: FileRefDelivery,
  projectId: Schema.optionalKey(Schema.NonEmptyString),
});
export type FileRef = typeof FileRef.Type;

const decodeFileRef = Schema.decodeUnknownOption(FileRef);

/** Undefined for a malformed reference or another version; read the legacy id instead. */
export const readFileRef = (value: unknown): FileRef | undefined =>
  Option.getOrUndefined(decodeFileRef(value));

/** A local handoff can be pending without an assigned document or version. */
export const FileDelivery = Schema.Struct({
  operationId: Schema.NonEmptyString.check(Schema.isMaxLength(128)),
  state: Schema.Literals(["pending", "confirmed", "failed"]),
  reason: Schema.optionalKey(Schema.String.check(Schema.isMaxLength(128))),
  message: Schema.optionalKey(Schema.String.check(Schema.isMaxLength(1024))),
  sent: Schema.optionalKey(Schema.Int.check(Schema.isGreaterThanOrEqualTo(0))),
});
export type FileDelivery = typeof FileDelivery.Type;

/** Sending the same file again cannot change these answers. */
const FINAL_DELIVERY_REASONS: ReadonlySet<string> = new Set([
  "conflict",
  "deleted",
  "cancelled",
  "reused",
  "damaged",
  "unsupported",
  "missing",
]);
export const canRetryDelivery = ({ state, reason }: FileDelivery) =>
  state === "failed" && !FINAL_DELIVERY_REASONS.has(reason ?? "");
const decodeDelivery = Schema.decodeUnknownOption(FileDelivery);

export function publicationMetadata(value: {
  delivery?: unknown;
  sourcePath?: unknown;
  fileRef?: unknown;
}) {
  const delivery = Option.getOrUndefined(decodeDelivery(value.delivery));
  const fileRef = readFileRef(value.fileRef);
  return {
    ...(delivery && { delivery }),
    ...(fileRef && { fileRef }),
    ...((delivery?.state === "pending" ||
      (delivery?.state === "confirmed" && fileRef?.delivery === "confirmed")) &&
      typeof value.sourcePath === "string" &&
      value.sourcePath.length <= 4096 && { sourcePath: value.sourcePath }),
  };
}
