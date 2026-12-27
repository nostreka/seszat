import * as Schema from "effect/Schema";

import {
  CommandId,
  IsoDateTime,
  LocationId,
  NonNegativeInt,
  ProjectId,
  RunId,
  ThreadId,
  TrimmedNonEmptyString,
} from "./baseSchemas.ts";
import { SourceLocation } from "./sourceLocations.ts";
import { RepositoryIdentity } from "./environment.ts";
import type { ProviderDriverKind } from "./providerInstance.ts";

export function supportsConversationLocations(driver: ProviderDriverKind): boolean {
  return driver === "codex" || driver === "claudeAgent" || driver === "antigravity";
}

export const ConversationLocationRole = Schema.Literals(["reference", "working"]);

/** Exact instruction evidence. Scope and import provenance travel with the text. */
export const ConversationLocationInstruction = Schema.Struct({
  sourcePath: TrimmedNonEmptyString,
  scopePath: TrimmedNonEmptyString,
  content: Schema.String,
  kind: Schema.Literals(["agents", "claude", "claude-rule"]),
  paths: Schema.Array(TrimmedNonEmptyString),
  importedFrom: Schema.NullOr(TrimmedNonEmptyString),
});
export type ConversationLocationInstruction = typeof ConversationLocationInstruction.Type;

/** A read pinned at the last successful remote check. Never a working baseline. */
export const ManagedReference = Schema.Struct({
  commitSha: TrimmedNonEmptyString,
  branch: TrimmedNonEmptyString,
  checkedAt: IsoDateTime,
  offline: Schema.Boolean,
  extraFiles: Schema.optionalKey(Schema.Boolean),
  incomplete: Schema.optionalKey(Schema.Boolean),
  expired: Schema.optionalKey(Schema.Boolean),
});
export type ManagedReference = typeof ManagedReference.Type;

/** The accepting command identifies this attachment, independently of the directory instance. */
export const ConversationLocationAttachment = Schema.Struct({
  id: CommandId,
  threadId: ThreadId,
  locationId: LocationId,
  role: ConversationLocationRole,
  projectId: Schema.NullOr(ProjectId),
  baselineId: Schema.NullOr(TrimmedNonEmptyString),
  worktreePath: Schema.NullOr(TrimmedNonEmptyString),
  /** Reference locations have no baseline from which to read the repository. */
  referenceRepository: Schema.optionalKey(Schema.NullOr(RepositoryIdentity)),
  managedReference: Schema.optionalKey(ManagedReference),
  attachedAt: IsoDateTime,
  detachedAt: Schema.NullOr(IsoDateTime),
});
export type ConversationLocationAttachment = typeof ConversationLocationAttachment.Type;

export const ConversationContextLocation = Schema.Struct({
  managedReference: Schema.optionalKey(ManagedReference),
  managedRepositoryKey: Schema.optionalKey(TrimmedNonEmptyString),
  attachmentId: CommandId,
  location: SourceLocation,
  role: ConversationLocationRole,
  baselineId: Schema.NullOr(TrimmedNonEmptyString),
  instructions: Schema.Array(ConversationLocationInstruction),
  /** Why the instructions could not be read. Any `instructions` are then from an earlier read. */
  instructionsError: Schema.optionalKey(TrimmedNonEmptyString),
});
export type ConversationContextLocation = typeof ConversationContextLocation.Type;

/** Immutable, lazily read evidence; never included in the hot conversation shell. */
export const ConversationContextSnapshot = Schema.Struct({
  threadId: ThreadId,
  revision: NonNegativeInt,
  createdAt: IsoDateTime,
  executionCwd: TrimmedNonEmptyString,
  locations: Schema.Array(ConversationContextLocation),
  /** Reference folders missing when this revision was captured, outside the active scope. */
  detachedMissingReferences: Schema.optionalKey(Schema.Array(TrimmedNonEmptyString)),
  invalidatedReferences: Schema.optionalKey(Schema.Array(TrimmedNonEmptyString)),
});
export type ConversationContextSnapshot = typeof ConversationContextSnapshot.Type;

const attachLocation = Schema.Struct({
  type: Schema.Literal("attach"),
  source: Schema.Union([
    Schema.Struct({ type: Schema.Literal("path"), cwd: TrimmedNonEmptyString }),
    Schema.Struct({ type: Schema.Literal("location"), locationId: LocationId }),
  ]),
  role: ConversationLocationRole,
  projectId: Schema.optional(ProjectId),
});

const prepareOptions = {
  sourceOnly: Schema.optional(Schema.Boolean),
  baseRef: Schema.optional(TrimmedNonEmptyString),
  branch: Schema.optional(TrimmedNonEmptyString),
};
const prepareLocation = Schema.Union([
  Schema.Struct({
    type: Schema.Literal("prepare"),
    sourceLocationId: LocationId,
    ...prepareOptions,
  }),
  Schema.Struct({
    type: Schema.Literal("prepare"),
    source: Schema.Struct({ type: Schema.Literal("path"), cwd: TrimmedNonEmptyString }),
    ...prepareOptions,
  }),
]);

const otherLocationChanges = [
  Schema.Struct({ type: Schema.Literal("detach"), attachmentId: CommandId }),
  Schema.Struct({ type: Schema.Literal("refresh") }),
] as const;

export const ConversationLocationChange = Schema.Union([
  attachLocation,
  prepareLocation,
  ...otherLocationChanges,
]);
export type ConversationLocationChange = typeof ConversationLocationChange.Type;

const locationRequestChange = Schema.Union([
  Schema.Struct({
    ...attachLocation.fields,
    // The host resolves a named request before enqueueing. Public path requests
    // cannot opt themselves into managed storage.
    source: Schema.Union([
      Schema.Struct({
        type: Schema.Literal("path"),
        cwd: TrimmedNonEmptyString,
        managedRepository: Schema.optionalKey(TrimmedNonEmptyString),
      }),
      Schema.Struct({ type: Schema.Literal("location"), locationId: LocationId }),
    ]),
    preparedWorktree: Schema.optional(Schema.Boolean),
    /** Other already prepared checkouts of the same task folder, published together. */
    additionalCheckouts: Schema.optional(Schema.Array(TrimmedNonEmptyString)),
  }),
  prepareLocation,
  ...otherLocationChanges,
]);

export const ConversationLocationChangeInput = Schema.Struct({
  commandId: CommandId,
  threadId: ThreadId,
  change: locationRequestChange,
});
export type ConversationLocationChangeInput = typeof ConversationLocationChangeInput.Type;

export const ConversationLocationPreparation = Schema.Struct({
  cwd: TrimmedNonEmptyString,
  worktreePath: Schema.NullOr(TrimmedNonEmptyString),
  branch: Schema.NullOr(TrimmedNonEmptyString),
  baseCommit: Schema.NullOr(TrimmedNonEmptyString),
  targetRef: Schema.optional(TrimmedNonEmptyString),
  managedReference: Schema.optionalKey(ManagedReference),
  workingRepository: Schema.optionalKey(TrimmedNonEmptyString),
});
export type ConversationLocationPreparation = typeof ConversationLocationPreparation.Type;

export const ConversationLocationOperation = Schema.Struct({
  ...ConversationLocationChangeInput.fields,
  requestedAt: IsoDateTime,
  status: Schema.Literals(["pending", "preparing", "applying", "ready", "failed"]),
  preparation: Schema.NullOr(ConversationLocationPreparation),
  revision: Schema.NullOr(NonNegativeInt),
  attachmentId: Schema.NullOr(CommandId),
  sourceRunId: Schema.NullOr(RunId),
  continuationRunId: Schema.NullOr(RunId),
  error: Schema.NullOr(Schema.String),
});
export type ConversationLocationOperation = typeof ConversationLocationOperation.Type;

/** A published change must finish updating the execution directory. */
export function blocksConversationExecution(operation: ConversationLocationOperation): boolean {
  return (
    operation.status !== "ready" && (operation.status !== "failed" || operation.revision !== null)
  );
}

export const ConversationLocationsResult = Schema.Struct({
  threadId: ThreadId,
  attachments: Schema.Array(
    Schema.Struct({
      attachment: ConversationLocationAttachment,
      location: SourceLocation,
      /** Last observed in this conversation. Subscribe to VCS status for live changes. */
      repository: Schema.NullOr(RepositoryIdentity),
      branch: Schema.NullOr(TrimmedNonEmptyString),
    }),
  ),
  desiredRevision: Schema.NullOr(NonNegativeInt),
  appliedRevision: Schema.NullOr(NonNegativeInt),
  operations: Schema.Array(ConversationLocationOperation),
});
export type ConversationLocationsResult = typeof ConversationLocationsResult.Type;

export class ConversationLocationError extends Schema.TaggedError<ConversationLocationError>()(
  "ConversationLocationError",
  { message: Schema.String },
) {}
