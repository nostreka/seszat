import { LocationId } from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { SourceRecordingService } from "../sourceRecording/SourceRecordingService.ts";
import { SourceLocationRegistry } from "../sourceRecording/SourceLocationRegistry.ts";

/** Explicit stand-in for caller tests whose fake workspaces do not exist on disk. */
export const sourceRecordingTestService = {
  prepare: (input) =>
    Effect.succeed({
      id: input.baselineKey,
      locationId: LocationId.make("location:test"),
      threadId: input.threadId,
      runId: input.runId,
      cwd: input.cwd,
      capturedAt: "2026-09-21T00:00:00.000Z",
      repository: null,
      branch: null,
      targetRef: input.targetRef ?? null,
      targetCommit: null,
      baseCommit: null,
      headCommit: null,
      snapshotCommit: null,
      dirtyStatus: "",
      eventSequence: 0,
    }),
  capture: () => Effect.void,
  checkpoint: () => Effect.die("Keyed source checkpoints are not expected in this caller test"),
  beforeRemove: () => Effect.void,
  releaseThread: () => Effect.void,
  releasePreparedLocation: () => Effect.succeed(true),
  reconcile: () => Effect.void,
  list: () => Effect.succeed([]),
  read: () => Effect.die("Source reads are not expected in this caller test"),
  diff: () => Effect.die("Source diffs are not expected in this caller test"),
} satisfies SourceRecordingService["Service"];

const sourceLocationRegistryTestLayer = Layer.mock(SourceLocationRegistry)({
  isForgeMirror: () => Effect.succeed(false),
});

export const sourceRecordingTestLayer = Layer.merge(
  Layer.succeed(SourceRecordingService, sourceRecordingTestService),
  sourceLocationRegistryTestLayer,
);
