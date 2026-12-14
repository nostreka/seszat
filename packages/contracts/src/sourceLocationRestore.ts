import * as Schema from "effect/Schema";
import {
  CommandId,
  IsoDateTime,
  LocationId,
  RunId,
  ThreadId,
  TrimmedNonEmptyString,
} from "./baseSchemas.ts";

export const SourceLocationRestoreReadInput = Schema.Struct({
  threadId: ThreadId,
  locationId: LocationId,
});
export type SourceLocationRestoreReadInput = typeof SourceLocationRestoreReadInput.Type;

export const SourceLocationRestoreTarget = Schema.Struct({
  id: TrimmedNonEmptyString,
  kind: Schema.Literals(["baseline", "checkpoint"]),
  recordedId: TrimmedNonEmptyString,
  snapshotCommit: TrimmedNonEmptyString,
  recordedAt: IsoDateTime,
  runId: Schema.NullOr(RunId),
});
export type SourceLocationRestoreTarget = typeof SourceLocationRestoreTarget.Type;

export const SourceLocationRestoreReadResult = Schema.Struct({
  ...SourceLocationRestoreReadInput.fields,
  availability: Schema.Literals([
    "writable",
    "reference",
    "non-git",
    "missing",
    "replaced",
    "shared",
    "active",
    "original",
    "read-only",
  ]),
  reason: Schema.NullOr(Schema.String),
  currentSnapshot: Schema.NullOr(TrimmedNonEmptyString),
  targets: Schema.Array(SourceLocationRestoreTarget),
});
export type SourceLocationRestoreReadResult = typeof SourceLocationRestoreReadResult.Type;

export const SourceLocationRestoreInput = Schema.Struct({
  ...SourceLocationRestoreReadInput.fields,
  targetId: TrimmedNonEmptyString,
  expectedCurrentSnapshot: TrimmedNonEmptyString,
  commandId: CommandId,
});
export type SourceLocationRestoreInput = typeof SourceLocationRestoreInput.Type;

export const SourceLocationRestoreResult = Schema.Struct({
  ...SourceLocationRestoreReadInput.fields,
  targetId: TrimmedNonEmptyString,
  status: Schema.Literals(["restored", "already-restored"]),
});
export type SourceLocationRestoreResult = typeof SourceLocationRestoreResult.Type;

export class SourceLocationRestoreError extends Schema.TaggedError<SourceLocationRestoreError>()(
  "SourceLocationRestoreError",
  { message: Schema.String },
) {}
