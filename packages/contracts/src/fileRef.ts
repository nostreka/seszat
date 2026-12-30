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
