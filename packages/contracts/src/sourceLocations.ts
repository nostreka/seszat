import * as Schema from "effect/Schema";
import * as Effect from "effect/Effect";

import {
  EnvironmentId,
  IsoDateTime,
  LocationId,
  NonNegativeInt,
  RunId,
  ThreadId,
  TrimmedNonEmptyString,
} from "./baseSchemas.ts";
import { RepositoryIdentity } from "./environment.ts";

/** A physical directory instance, independent of its conversation users. */
export const SourceLocation = Schema.Struct({
  id: LocationId,
  environmentId: EnvironmentId,
  cwd: TrimmedNonEmptyString,
  directoryIdentity: TrimmedNonEmptyString,
  kind: Schema.Literals(["git-worktree", "directory", "forge-mirror"]),
  gitDirectory: Schema.NullOr(TrimmedNonEmptyString),
  gitCommonDirectory: Schema.NullOr(TrimmedNonEmptyString),
  gitCommonDirectoryIdentity: Schema.NullOr(TrimmedNonEmptyString),
  registeredAt: IsoDateTime,
});
export type SourceLocation = typeof SourceLocation.Type;

/** Observation at attachment/run start; later ref motion never rewrites this baseline. */
export const SourceBaseline = Schema.Struct({
  id: TrimmedNonEmptyString,
  locationId: LocationId,
  threadId: ThreadId,
  runId: Schema.NullOr(RunId),
  cwd: TrimmedNonEmptyString,
  capturedAt: IsoDateTime,
  repository: Schema.NullOr(RepositoryIdentity),
  branch: Schema.NullOr(TrimmedNonEmptyString),
  targetRef: Schema.NullOr(TrimmedNonEmptyString),
  targetCommit: Schema.NullOr(TrimmedNonEmptyString),
  baseCommit: Schema.NullOr(TrimmedNonEmptyString),
  headCommit: Schema.NullOr(TrimmedNonEmptyString),
  snapshotCommit: Schema.NullOr(TrimmedNonEmptyString),
  /** Git porcelain, including untracked paths, at the same capture boundary. */
  dirtyStatus: Schema.String,
  eventSequence: NonNegativeInt,
});
export type SourceBaseline = typeof SourceBaseline.Type;

export const SourceRecordingHealth = Schema.Struct({
  locationId: LocationId,
  state: Schema.Literals(["ready", "retained", "incomplete", "not-git", "read-only"]),
  checkedAt: IsoDateTime,
  error: Schema.NullOr(TrimmedNonEmptyString),
  /** Current recording can recover; an observed historical gap never disappears. */
  hasCoverageGaps: Schema.Boolean.pipe(Schema.withDecodingDefault(Effect.succeed(false))),
});
export type SourceRecordingHealth = typeof SourceRecordingHealth.Type;

export const SourceRefObservation = Schema.Struct({
  ref: TrimmedNonEmptyString,
  /** Old and new values are object IDs, or `ref:<target>` for a symbolic reference update. */
  oldOid: TrimmedNonEmptyString,
  newOid: TrimmedNonEmptyString,
  resolvedOid: Schema.NullOr(TrimmedNonEmptyString),
});

export const SourceRecordingPayload = Schema.Union([
  Schema.Struct({
    type: Schema.Literal("coverage-gap"),
    reason: TrimmedNonEmptyString,
    evidence: Schema.Array(Schema.Struct({ name: TrimmedNonEmptyString, contents: Schema.String })),
  }),
  Schema.Struct({
    type: Schema.Literal("reference-transaction"),
    phase: Schema.Literals(["prepared", "committed", "aborted"]),
    updates: Schema.Array(SourceRefObservation),
  }),
  Schema.Struct({
    type: Schema.Literal("post-rewrite"),
    command: Schema.Literals(["amend", "rebase"]),
    rebaseInProgress: Schema.Boolean,
    rewrites: Schema.Array(
      Schema.Struct({ oldOid: TrimmedNonEmptyString, newOid: TrimmedNonEmptyString }),
    ),
  }),
  Schema.Struct({
    type: Schema.Literal("reflog"),
    oldOid: TrimmedNonEmptyString,
    newOid: TrimmedNonEmptyString,
    message: Schema.String,
  }),
  Schema.Struct({
    type: Schema.Literal("checkpoint"),
    runId: Schema.NullOr(RunId),
    headCommit: Schema.NullOr(TrimmedNonEmptyString),
    snapshotCommit: Schema.NullOr(TrimmedNonEmptyString),
    error: Schema.NullOr(TrimmedNonEmptyString),
  }),
]);
export type SourceRecordingPayload = typeof SourceRecordingPayload.Type;

/** Raw local evidence. A callback is not proof of a logical merge or exclusive authorship. */
export const SourceRecordingEvent = Schema.Struct({
  id: TrimmedNonEmptyString,
  locationId: LocationId,
  observedAt: IsoDateTime,
  payload: SourceRecordingPayload,
});
export type SourceRecordingEvent = typeof SourceRecordingEvent.Type;

export const SourceRecordingPage = Schema.Struct({
  location: SourceLocation,
  health: SourceRecordingHealth,
  baselines: Schema.Array(SourceBaseline),
  baselineCount: NonNegativeInt,
  events: Schema.Array(SourceRecordingEvent),
  nextSequence: Schema.NullOr(NonNegativeInt),
  latestSequence: NonNegativeInt,
});
export type SourceRecordingPage = typeof SourceRecordingPage.Type;
