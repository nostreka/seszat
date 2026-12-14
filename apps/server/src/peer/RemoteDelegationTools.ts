import {
  OrchestratorMcpFailure,
  OrchestratorMcpRemoteTaskStart,
  OrchestratorMcpRemoteTaskStarted,
  OrchestratorMcpRemoteTaskClose,
  OrchestratorMcpThreadSendInput,
  OrchestratorMcpThreadSendResult,
} from "@seszat/contracts";
import { McpSchema, Tool } from "effect/ai";
import * as Schema from "effect/Schema";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import { ThreadManagementService } from "../orchestration-v2/ThreadManagementService.ts";

const linked = {
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [McpInvocationContext.McpInvocationContext, ThreadManagementService],
};

export const Start = Tool.make("t3_delegated_task_start", {
  ...linked,
  description: "Start a repository-free child for a linked parent using this host's model policy.",
  parameters: OrchestratorMcpRemoteTaskStart,
  success: OrchestratorMcpRemoteTaskStarted,
})
  .annotate(Tool.Destructive, true)
  .annotate(Tool.Idempotent, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.linkedCallersOnly);

export const Close = Tool.make("t3_delegated_task_close", {
  ...linked,
  description: "Stop a linked parent's child and release its model allocation.",
  parameters: OrchestratorMcpRemoteTaskClose,
  success: Schema.Struct({}),
})
  .annotate(Tool.Destructive, true)
  .annotate(Tool.Idempotent, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.linkedCallersOnly);

// The forwarder needs the wire schemas without depending on the toolkit that calls it.
export const Send = Tool.make("t3_thread_send", {
  parameters: OrchestratorMcpThreadSendInput,
  success: OrchestratorMcpThreadSendResult,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
});
