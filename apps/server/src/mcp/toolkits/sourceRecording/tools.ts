import {
  LocationId,
  ThreadId,
  TrimmedNonEmptyString,
  NonNegativeInt,
  OrchestratorMcpFailure,
  SourceLocation,
  SourceRecordingHealth,
  SourceRecordingPage,
} from "@seszat/contracts";
import * as Schema from "effect/Schema";
import { Tool, Toolkit } from "effect/ai";
import { ThreadManagementService } from "../../../orchestration-v2/ThreadManagementService.ts";
import { SourceRecordingService } from "../../../sourceRecording/SourceRecordingService.ts";
import { McpInvocationContext } from "../../McpInvocationContext.ts";
const dependencies = [McpInvocationContext, ThreadManagementService, SourceRecordingService];

const SourceLocationsTool = Tool.make("t3_source_locations", {
  description:
    "List recorded physical locations and capture health for a conversation. Health state describes current recording; hasCoverageGaps stays true after any observed historical gap even when recording recovers. Location identity survives retargeting; a directory without Git has explicit no-Git coverage. Ref observations include shared human/agent edits, not exclusive authorship or proof of delivery.",
  parameters: Schema.Struct({ threadId: Schema.optional(ThreadId) }),
  success: Schema.Array(Schema.Struct({ location: SourceLocation, health: SourceRecordingHealth })),
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies,
})
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false);
const SourceHistoryTool = Tool.make("t3_source_history", {
  description:
    "Read a bounded page of retained source evidence and the most recent 100 baselines for one recorded location. Baselines identify pre-existing dirty files and base/target/head snapshots. A hook callback is raw evidence, not a logical merge. hasCoverageGaps includes gaps outside this page; coverage-gap evidence never proves that its raw callback input completed or was pinned. Coverage is best effort: transient hooksPath overrides cannot always be detected. Use nextSequence for pagination; baselineCount reports omitted older baselines.",
  parameters: Schema.Struct({
    threadId: Schema.optional(ThreadId),
    locationId: LocationId,
    afterSequence: Schema.optional(NonNegativeInt),
    limit: Schema.optional(NonNegativeInt),
  }),
  success: SourceRecordingPage,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies,
})
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false);
const SourceDiffTool = Tool.make("t3_source_diff", {
  description:
    "Diff two full retained object IDs in the recorded repository, even after the conversation moves or its disposable worktree is removed. Snapshot differences show filesystem state; they do not establish ancestry or exclusive authorship.",
  parameters: Schema.Struct({
    threadId: Schema.optional(ThreadId),
    locationId: LocationId,
    from: TrimmedNonEmptyString,
    to: TrimmedNonEmptyString,
  }),
  success: Schema.Struct({ patch: Schema.String }),
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies,
})
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false);
export const SourceRecordingToolkit = Toolkit.make(
  SourceLocationsTool,
  SourceHistoryTool,
  SourceDiffTool,
);
