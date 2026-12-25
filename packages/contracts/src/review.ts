import * as Schema from "effect/Schema";
import {
  GitRefName,
  IsoDateTime,
  NonBlankString,
  LocationId,
  NonNegativeInt,
  PositiveInt,
  ThreadId,
  TrimmedNonEmptyString,
} from "./baseSchemas.ts";
import { PROVIDER_SEND_TURN_SUPPORTED_IMAGE_MIME_TYPES } from "./chatAttachment.ts";
import { RepositoryIdentity } from "./environment.ts";
import { GitCommandError } from "./git.ts";
import { ProjectEntry } from "./project.ts";
import { SourceRecordingHealth } from "./sourceLocations.ts";
import { VcsError } from "./vcs.ts";

// An object id or HEAD, never an option-looking ref, since it is passed to git as a revision.
const ReviewMergeBase = Schema.String.check(
  Schema.isPattern(/^(?:[0-9a-f]{40}|[0-9a-f]{64}|HEAD)$/),
);

export const ReviewDiffChangeType = Schema.Literals([
  "change",
  "rename-pure",
  "rename-changed",
  "new",
  "deleted",
]);
export type ReviewDiffChangeType = typeof ReviewDiffChangeType.Type;

export const ReviewDiffPreviewInput = Schema.Struct({
  cwd: NonBlankString,
  baseRef: Schema.optional(GitRefName),
  // A branch-range file read reuses its preview's merge base instead of resolving it again.
  mergeBase: Schema.optionalKey(ReviewMergeBase),
  commitSha: Schema.optional(TrimmedNonEmptyString),
  ignoreWhitespace: Schema.optionalKey(Schema.Boolean),
  sourceKind: Schema.optionalKey(Schema.Literals(["working-tree", "branch-range"])),
  trackedOnly: Schema.optionalKey(Schema.Boolean),
  /** From a trackedOnly result, so the complete read adds only the untracked files. */
  completionToken: Schema.optionalKey(Schema.String),
  /** Opt into delta completion responses instead of resending tracked files. */
  completionDelta: Schema.optionalKey(Schema.Boolean),
  /** Attach per-file content fingerprints so patch caches survive unchanged refreshes. */
  includeFileFingerprints: Schema.optionalKey(Schema.Boolean),
  metadataOnly: Schema.optionalKey(Schema.Boolean),
  file: Schema.optionalKey(
    Schema.Struct({
      path: Schema.NonEmptyString,
      previousPath: Schema.NullOr(Schema.NonEmptyString),
      sourceKind: Schema.Literals(["working-tree", "branch-range", "commit"]),
      // The preview's change type; the server still confirms a tracked path before relying on it.
      changeType: Schema.optionalKey(ReviewDiffChangeType),
    }),
  ),
});
export type ReviewDiffPreviewInput = typeof ReviewDiffPreviewInput.Type;

export const ReviewBranchCommitsInput = Schema.Struct({
  cwd: NonBlankString,
  baseRef: Schema.optional(GitRefName),
});
export type ReviewBranchCommitsInput = typeof ReviewBranchCommitsInput.Type;

export const ReviewBranchCommitsResult = Schema.Struct({
  commits: Schema.Array(
    Schema.Struct({
      sha: Schema.String,
      subject: Schema.String,
      committedAt: Schema.String,
    }),
  ),
  truncated: Schema.Boolean,
});
export type ReviewBranchCommitsResult = typeof ReviewBranchCommitsResult.Type;

export const ReviewDiffPreviewSourceKind = Schema.Literals([
  "working-tree",
  "branch-range",
  "commit",
]);
export type ReviewDiffPreviewSourceKind = typeof ReviewDiffPreviewSourceKind.Type;

export const ReviewDiffFileStat = Schema.Struct({
  path: Schema.String,
  previousPath: Schema.NullOr(Schema.String),
  // Older servers omit it.
  changeType: Schema.optionalKey(ReviewDiffChangeType),
  additions: Schema.Number,
  deletions: Schema.Number,
  // Content identity for patch cache invalidation; present only when requested.
  fingerprint: Schema.optionalKey(TrimmedNonEmptyString),
});
export type ReviewDiffFileStat = typeof ReviewDiffFileStat.Type;

export const ReviewDiffPreviewSource = Schema.Struct({
  id: TrimmedNonEmptyString,
  kind: ReviewDiffPreviewSourceKind,
  title: TrimmedNonEmptyString,
  commitSubject: Schema.optionalKey(TrimmedNonEmptyString),
  baseRef: Schema.NullOr(GitRefName),
  headRef: Schema.NullOr(GitRefName),
  // Branch-range only; older servers omit it.
  mergeBase: Schema.optionalKey(ReviewMergeBase),
  diff: Schema.String,
  diffHash: TrimmedNonEmptyString,
  truncated: Schema.Boolean,
  patchesDeferred: Schema.optionalKey(Schema.Boolean),
  files: Schema.optionalKey(Schema.Array(ReviewDiffFileStat)),
});
export type ReviewDiffPreviewSource = typeof ReviewDiffPreviewSource.Type;

export const ReviewDiffFileContentsInput = Schema.Struct({
  cwd: NonBlankString,
  sourceKind: ReviewDiffPreviewSourceKind,
  changeType: ReviewDiffChangeType,
  baseRef: Schema.NullOr(GitRefName),
  headRef: Schema.NullOr(GitRefName),
  oldPath: Schema.NonEmptyString,
  newPath: Schema.NonEmptyString,
});
export type ReviewDiffFileContentsInput = typeof ReviewDiffFileContentsInput.Type;

export const ReviewDiffFileContentsResult = Schema.Struct({
  oldContents: Schema.String,
  newContents: Schema.String,
});
export type ReviewDiffFileContentsResult = typeof ReviewDiffFileContentsResult.Type;

export const ReviewDiffPreviewResult = Schema.Struct({
  cwd: NonBlankString,
  generatedAt: Schema.DateTimeUtc,
  sources: Schema.Array(ReviewDiffPreviewSource),
  incomplete: Schema.optionalKey(Schema.Boolean),
  completionToken: Schema.optionalKey(Schema.String),
  completionMode: Schema.optionalKey(Schema.Literals(["unchanged", "append-files"])),
});
export type ReviewDiffPreviewResult = typeof ReviewDiffPreviewResult.Type;

export const ReviewDiffPreviewError = Schema.Union([VcsError, GitCommandError]);
export type ReviewDiffPreviewError = typeof ReviewDiffPreviewError.Type;

/**
 * Whole-conversation Changes: every recorded source location of the thread and its
 * subagent descendants, grouped by repository, without any patch text. Patches load per
 * range through `review.getConversationRangeDiff`; a live location's current working tree
 * and branch comparison still come from `review.getDiffPreview` at its `cwd`.
 */
export const ConversationChangesInput = Schema.Struct({
  threadId: ThreadId,
});
export type ConversationChangesInput = typeof ConversationChangesInput.Type;

/** A linked pull request's merge receipt, exactly as far as the forge integration reports it. */
export const ConversationChangeDelivery = Schema.Struct({
  threadId: ThreadId,
  repository: TrimmedNonEmptyString,
  number: PositiveInt,
  url: TrimmedNonEmptyString,
  state: Schema.Literals(["open", "closed", "merged"]),
  /** Last observed source head of the pull request; null when the host read failed. */
  headCommit: Schema.NullOr(TrimmedNonEmptyString),
  baseCommit: Schema.NullOr(TrimmedNonEmptyString),
  mergeStrategy: Schema.NullOr(TrimmedNonEmptyString),
  /** Target tip before and the commit the host actually placed on it; null when not exposed. */
  targetHeadCommit: Schema.NullOr(TrimmedNonEmptyString),
  mergeCommit: Schema.NullOr(TrimmedNonEmptyString),
});
export type ConversationChangeDelivery = typeof ConversationChangeDelivery.Type;

export const ConversationChangeRangeKind = Schema.Literals(["committed", "uncommitted", "adopted"]);
export type ConversationChangeRangeKind = typeof ConversationChangeRangeKind.Type;

export const ConversationChangeRange = Schema.Struct({
  id: TrimmedNonEmptyString,
  kind: ConversationChangeRangeKind,
  title: TrimmedNonEmptyString,
  fromCommit: TrimmedNonEmptyString,
  toCommit: TrimmedNonEmptyString,
  /** When `toCommit` was observed; the range may have grown after a retained location expired. */
  observedAt: IsoDateTime,
  commitCount: Schema.NullOr(NonNegativeInt),
  /** Merge commits inside the range: imported upstream work can appear in its patch. */
  mergeCount: Schema.NullOr(NonNegativeInt),
  /** Ancestry of `toCommit` in the recorded target ref as it is now; null when unknown. */
  integration: Schema.NullOr(
    Schema.Struct({
      targetRef: TrimmedNonEmptyString,
      targetCommit: TrimmedNonEmptyString,
      integrated: Schema.Boolean,
    }),
  ),
  /** Another range of the same repository whose head already contains this head. */
  includedIn: Schema.NullOr(TrimmedNonEmptyString),
  /** A merged pull request whose source head contains this head. */
  delivery: Schema.NullOr(ConversationChangeDelivery),
});
export type ConversationChangeRange = typeof ConversationChangeRange.Type;

export const ConversationChangeLocation = Schema.Struct({
  threadId: ThreadId,
  /** Whether the thread being reviewed or one of its subagent descendants recorded this. */
  origin: Schema.Literals(["conversation", "child"]),
  locationId: LocationId,
  cwd: TrimmedNonEmptyString,
  kind: Schema.Literals(["git-worktree", "directory", "forge-mirror"]),
  /** `live` locations also serve `review.getDiffPreview` at `cwd`. */
  availability: Schema.Literals(["live", "retained", "read-only", "not-git"]),
  branch: Schema.NullOr(TrimmedNonEmptyString),
  coverage: SourceRecordingHealth,
  ranges: Schema.Array(ConversationChangeRange),
});
export type ConversationChangeLocation = typeof ConversationChangeLocation.Type;

export const ConversationChangeRepository = Schema.Struct({
  id: TrimmedNonEmptyString,
  name: TrimmedNonEmptyString,
  repository: Schema.NullOr(RepositoryIdentity),
  locations: Schema.Array(ConversationChangeLocation),
  /** Merge receipts of linked pull requests that matched no recorded range. */
  unmatchedDeliveries: Schema.Array(ConversationChangeDelivery),
});
export type ConversationChangeRepository = typeof ConversationChangeRepository.Type;

export const ConversationChangesResult = Schema.Struct({
  threadId: ThreadId,
  generatedAt: Schema.DateTimeUtc,
  repositories: Schema.Array(ConversationChangeRepository),
  /** Known evidence limits of this read, e.g. a forge that could not be queried. */
  limits: Schema.Array(Schema.String),
});
export type ConversationChangesResult = typeof ConversationChangesResult.Type;

export const ConversationRangeDiffInput = Schema.Struct({
  threadId: ThreadId,
  locationId: LocationId,
  fromCommit: TrimmedNonEmptyString,
  toCommit: TrimmedNonEmptyString,
  ignoreWhitespace: Schema.optionalKey(Schema.Boolean),
  file: Schema.optionalKey(
    Schema.Struct({
      path: Schema.NonEmptyString,
      previousPath: Schema.NullOr(Schema.NonEmptyString),
    }),
  ),
});
export type ConversationRangeDiffInput = typeof ConversationRangeDiffInput.Type;

export const ConversationRangeDiffResult = Schema.Struct({
  diff: Schema.String,
  diffHash: TrimmedNonEmptyString,
  truncated: Schema.Boolean,
  files: Schema.Array(ReviewDiffFileStat),
});
export type ConversationRangeDiffResult = typeof ConversationRangeDiffResult.Type;

// The operator names the conversation. Only the server chooses the checkout and Git refs.
export const ThreadReadResourceInput = Schema.Union([
  Schema.Struct({
    threadId: ThreadId,
    kind: Schema.Literal("file"),
    path: Schema.NonEmptyString.check(Schema.isMaxLength(4096)),
  }),
  Schema.Struct({
    threadId: ThreadId,
    kind: Schema.Literal("image"),
    path: Schema.NonEmptyString.check(Schema.isMaxLength(4096)),
    inline: Schema.Boolean,
  }),
  // Any file as a signed URL, for previews that need its bytes or exceed the inline limits.
  Schema.Struct({
    threadId: ThreadId,
    kind: Schema.Literal("download"),
    path: Schema.NonEmptyString.check(Schema.isMaxLength(4096)),
  }),
  // Files in the thread's own folder by name. Needs the `threadFileSearch` capability.
  Schema.Struct({
    threadId: ThreadId,
    kind: Schema.Literal("search"),
    query: Schema.String.check(Schema.isMaxLength(256)),
  }),
  // One folder in the thread's own workspace. Needs the `threadFileList` capability.
  Schema.Struct({
    threadId: ThreadId,
    kind: Schema.Literal("list"),
    directoryPath: Schema.String.check(Schema.isMaxLength(4096)),
  }),
  Schema.Struct({ threadId: ThreadId, kind: Schema.Literal("changes") }),
  Schema.Struct({
    threadId: ThreadId,
    kind: Schema.Literal("diff"),
    locationId: Schema.NullOr(LocationId),
    rangeId: Schema.NullOr(TrimmedNonEmptyString),
    path: Schema.optionalKey(Schema.NonEmptyString.check(Schema.isMaxLength(4096))),
  }),
]);
export type ThreadReadResourceInput = typeof ThreadReadResourceInput.Type;

export const ThreadImageMime = Schema.Literals(PROVIDER_SEND_TURN_SUPPORTED_IMAGE_MIME_TYPES);
export const ThreadReadResourceResult = Schema.Union([
  Schema.Struct({
    kind: Schema.Literal("image"),
    path: Schema.String,
    mime: ThreadImageMime,
    base64: Schema.String,
  }),
  Schema.Struct({
    kind: Schema.Literal("file"),
    path: Schema.String,
    contents: Schema.String,
    truncated: Schema.Boolean,
  }),
  Schema.Struct({
    kind: Schema.Literal("download"),
    path: Schema.String,
    relativeUrl: Schema.String,
    sizeBytes: NonNegativeInt,
  }),
  Schema.Struct({
    kind: Schema.Literal("search"),
    /** Best match first, relative to the thread's folder. */
    files: Schema.Array(Schema.String),
    truncated: Schema.Boolean,
  }),
  Schema.Struct({
    kind: Schema.Literal("list"),
    entries: Schema.Array(ProjectEntry),
    truncated: Schema.Boolean,
  }),
  Schema.Struct({
    kind: Schema.Literal("changes"),
    sources: Schema.Array(
      Schema.Struct({
        locationId: Schema.NullOr(LocationId),
        rangeId: Schema.NullOr(TrimmedNonEmptyString),
        cwd: Schema.String,
        title: Schema.String,
      }),
    ),
  }),
  Schema.Struct({
    kind: Schema.Literal("diff"),
    diff: Schema.String,
    truncated: Schema.Boolean,
    files: Schema.Array(ReviewDiffFileStat),
  }),
  Schema.Struct({
    kind: Schema.Literal("unavailable"),
    reason: Schema.Literals(["missing", "binary", "too-large", "no-repository", "changed"]),
  }),
]);
export type ThreadReadResourceResult = typeof ThreadReadResourceResult.Type;

export class ConversationChangesError extends Schema.TaggedError<ConversationChangesError>()(
  "ConversationChangesError",
  { message: Schema.String },
) {}
