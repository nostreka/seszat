import {
  CommandId,
  type ConversationLocationChange,
  type ConversationLocationChangeInput,
  OrchestratorMcpFailure,
} from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as Path from "effect/Path";
import { instructionsForConversationPath } from "@seszat/shared/conversationContext";
import { ConversationLocationStore } from "../../../conversationLocations/ConversationLocationStore.ts";
import { ConversationLocationService } from "../../../conversationLocations/ConversationLocationService.ts";
import { RepositoryCheckouts } from "../../../conversationLocations/RepositoryCheckouts.ts";
import { requireMcpCapability } from "../../McpInvocationContext.ts";
import { readThreadCaller, readThreadForFiles } from "../../threadAccess.ts";
import { ConversationLocationsToolkit } from "./tools.ts";

const failure = (error: { readonly message: string }) =>
  new OrchestratorMcpFailure({ code: "orchestration_error", message: error.message });
export const ConversationLocationsHandlersLive = ConversationLocationsToolkit.toLayer({
  t3_location_instructions: Effect.fn("mcp.t3_location_instructions")(function* (input) {
    const { caller } = yield* readThreadCaller("Reading location instructions");
    if (caller.activeRunId === null)
      return yield* failure({ message: "No active run has recorded location instructions." });
    const snapshot = yield* (yield* ConversationLocationStore)
      .deliveredForRun(caller.id, caller.activeRunId)
      .pipe(Effect.mapError(() => failure({ message: "Cannot read the run's location context." })));
    const entry = snapshot?.locations.find((location) => location.location.id === input.locationId);
    if (!snapshot || !entry)
      return yield* failure({ message: "This location is not attached to the active run." });
    if (entry.instructionsError !== undefined && entry.instructions.length === 0)
      return yield* failure({ message: entry.instructionsError });
    const path = yield* Path.Path;
    const targetPath = path.resolve(entry.location.cwd, input.path);
    const relative = path.relative(entry.location.cwd, targetPath);
    if (relative === ".." || relative.startsWith(`..${path.sep}`) || path.isAbsolute(relative))
      return yield* failure({ message: "The requested path is outside the attached location." });
    return {
      revision: snapshot.revision,
      locationId: input.locationId,
      path: targetPath,
      instructions: instructionsForConversationPath(entry, targetPath),
    };
  }),
  t3_location_list: Effect.fn("mcp.t3_location_list")(function* (input) {
    const { projection } = yield* readThreadForFiles(input.threadId);
    return yield* (yield* ConversationLocationService)
      .read(projection.thread.id)
      .pipe(Effect.mapError(failure));
  }),
  t3_location_change: Effect.fn("mcp.t3_location_change")(function* (input) {
    yield* requireMcpCapability("worktree").pipe(Effect.mapError(failure));
    const { caller } = yield* readThreadCaller("Changing locations");
    const locations = yield* ConversationLocationService;
    const commandId = CommandId.make(
      `command:location:mcp:${encodeURIComponent(caller.id)}:${encodeURIComponent(input.clientRequestId)}`,
    );
    const requested = input.change;
    let change: ConversationLocationChangeInput["change"];
    if ("source" in requested && requested.source.type === "repository") {
      const checkouts = yield* RepositoryCheckouts;
      const { name } = requested.source;
      // A name can resolve to another path after an upgrade or once clones change. A retry keeps
      // the recorded path; any other difference still conflicts with the recorded request.
      const recorded = (yield* locations
        .operation(caller.id, commandId)
        .pipe(Effect.mapError(failure)))?.change;
      const recordedCwd =
        recorded?.type === requested.type &&
        "source" in recorded &&
        recorded.source.type === "path" &&
        !("managedRepository" in recorded.source)
          ? recorded.source.cwd
          : undefined;
      change =
        requested.type === "attach"
          ? {
              ...requested,
              source: yield* checkouts
                .referenceSource(name, recordedCwd)
                .pipe(Effect.mapError(failure)),
            }
          : {
              ...requested,
              source: {
                type: "path",
                cwd: yield* checkouts
                  .locate(name, requested.baseRef, recordedCwd)
                  .pipe(Effect.mapError(failure)),
              },
            };
    } else {
      change = requested as ConversationLocationChange;
    }
    // The tool result carries the context, so the calling run is the one that receives it.
    return yield* locations
      .change({ threadId: caller.id, commandId, change }, caller.activeRunId)
      .pipe(Effect.mapError(failure));
  }),
});
