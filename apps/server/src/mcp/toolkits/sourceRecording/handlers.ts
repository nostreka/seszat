import { OrchestratorMcpFailure } from "@seszat/contracts";
import * as Effect from "effect/Effect";
import {
  SourceRecordingService,
  type SourceRecordingError,
} from "../../../sourceRecording/SourceRecordingService.ts";
import { readThreadForFiles } from "../../threadAccess.ts";
import { SourceRecordingToolkit } from "./tools.ts";
const failure = (error: SourceRecordingError) =>
  new OrchestratorMcpFailure({ code: "orchestration_error", message: error.message });
const handlers = {
  t3_source_locations: Effect.fn("mcp.t3_source_locations")(function* (input) {
    const { projection } = yield* readThreadForFiles(input.threadId);
    const recording = yield* SourceRecordingService;
    return yield* recording.list(projection.thread.id).pipe(Effect.mapError(failure));
  }),
  t3_source_history: Effect.fn("mcp.t3_source_history")(function* (input) {
    const { projection } = yield* readThreadForFiles(input.threadId);
    const recording = yield* SourceRecordingService;
    return yield* recording
      .read({
        threadId: projection.thread.id,
        locationId: input.locationId,
        ...(input.afterSequence === undefined ? {} : { afterSequence: input.afterSequence }),
        ...(input.limit === undefined ? {} : { limit: input.limit }),
      })
      .pipe(Effect.mapError(failure));
  }),
  t3_source_diff: Effect.fn("mcp.t3_source_diff")(function* (input) {
    const { projection } = yield* readThreadForFiles(input.threadId);
    const recording = yield* SourceRecordingService;
    return {
      patch: yield* recording
        .diff({ ...input, threadId: projection.thread.id })
        .pipe(Effect.mapError(failure)),
    };
  }),
} satisfies Parameters<typeof SourceRecordingToolkit.toLayer>[0];
export const SourceRecordingHandlersLive = SourceRecordingToolkit.toLayer(handlers);
