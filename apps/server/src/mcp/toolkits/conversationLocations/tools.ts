import {
  ConversationLocationChange,
  ConversationLocationOperation,
  ConversationLocationsResult,
  ConversationLocationInstruction,
  LocationId,
  NonNegativeInt,
  OrchestratorMcpFailure,
  ThreadId,
  TrimmedNonEmptyString,
} from "@seszat/contracts";
import * as Schema from "effect/Schema";
import * as Path from "effect/Path";
import { Tool, Toolkit } from "effect/ai";
import { ConversationLocationService } from "../../../conversationLocations/ConversationLocationService.ts";
import { ThreadManagementService } from "../../../orchestration-v2/ThreadManagementService.ts";
import { McpInvocationContext } from "../../McpInvocationContext.ts";
import { RepositoryCheckouts } from "../../../conversationLocations/RepositoryCheckouts.ts";
import { ConversationLocationStore } from "../../../conversationLocations/ConversationLocationStore.ts";

const dependencies = [McpInvocationContext, ThreadManagementService, ConversationLocationService];
const ConversationLocationsListTool = Tool.make("t3_location_list", {
  description:
    "Inspect this conversation's attached location instances, preparation state and applied context revision. Reference locations are read-only context; working locations have their own source baseline. Selecting or detaching a location does not remove its files or source history.",
  parameters: Schema.Struct({ threadId: Schema.optional(ThreadId) }),
  success: ConversationLocationsResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies,
})
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false);

const repositorySource = Schema.Struct({
  type: Schema.Literal("repository"),
  name: TrimmedNonEmptyString,
});
// Resolved to a path before the change is recorded, so clients never see this source.
const NamedRepositoryChange = Schema.Union([
  Schema.Struct({
    type: Schema.Literal("attach"),
    source: repositorySource,
    role: Schema.Literal("reference"),
  }),
  Schema.Struct({
    type: Schema.Literal("prepare"),
    source: repositorySource,
    sourceOnly: Schema.optional(Schema.Boolean),
    baseRef: Schema.optional(TrimmedNonEmptyString),
    branch: Schema.optional(TrimmedNonEmptyString),
  }),
]);

const ConversationLocationsChangeTool = Tool.make("t3_location_change", {
  description:
    "Attach a folder, prepare a Git worktree, detach an attachment, or refresh location instructions in this conversation. To prepare directly from a repository or forge mirror, use change: { type: 'prepare', source: { type: 'path', cwd: '/absolute/repo/path' } }. When you know the repository but not its folder, use source: { type: 'repository', name: 'owner/name' } (GitHub; otherwise 'host/owner/name' or a clone URL) with prepare or a reference attach: Seszat finds its checkout on this machine or clones it. You can also prepare an attached repository by sourceLocationId. A named reference pins a clean read-only checkout at the checked default branch commit. Read files directly there. Offline results show the last successful check. Reattach by name with a new request ID to check again. Explicit paths refer to their local contents. For changes at the exact revision read, prepare with sourceLocationId and its full SHA as baseRef. Forge mirrors are reference-only. Preparation uses a local branch, tag or commit as-is and fetches `origin/<branch>` or the default branch first; it pins the base, records adopted changes, and waits for setup. Set sourceOnly: true on prepare to skip project setup. To run it later, attach the prepared path as working with a new clientRequestId, reusing that ID for retries. Calls may run in parallel and Seszat applies them one at a time per conversation. Each call waits for its result and returns the ready revision, paths, and applicable ancestor instructions within the current turn. Use the same clientRequestId to retry the same request. Paths belong to this environment. Detach leaves files and source history intact.",
  parameters: Schema.Struct({
    clientRequestId: TrimmedNonEmptyString,
    change: Schema.Union([ConversationLocationChange, NamedRepositoryChange]),
  }),
  success: Schema.Struct({
    ...ConversationLocationOperation.fields,
    context: Schema.String,
    contextRevision: NonNegativeInt,
  }),
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [...dependencies, RepositoryCheckouts],
})
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, false);

const ConversationLocationInstructionsTool = Tool.make("t3_location_instructions", {
  description:
    "Read additional recorded subtree instructions governing a file or directory in an attached location for the active run. Call before working in a listed subtree scope. Ancestor rules already delivered in the run context are omitted. Includes resolved imports with file-pattern scopes preserved; apply only patterns matching the files you work on. This reads the run snapshot, not newer live files. Paths are absolute or relative to the location root.",
  parameters: Schema.Struct({ locationId: LocationId, path: TrimmedNonEmptyString }),
  success: Schema.Struct({
    revision: NonNegativeInt,
    locationId: LocationId,
    path: TrimmedNonEmptyString,
    instructions: Schema.Array(ConversationLocationInstruction),
  }),
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [
    McpInvocationContext,
    ThreadManagementService,
    ConversationLocationStore,
    Path.Path,
  ],
})
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false);

export const ConversationLocationsToolkit = Toolkit.make(
  ConversationLocationsListTool,
  ConversationLocationsChangeTool,
  ConversationLocationInstructionsTool,
);
