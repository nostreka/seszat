import { describe, expect, it } from "vite-plus/test";

import {
  T3_MCP_TOOL_NAMES,
  resolveT3McpSummaryAction,
  resolveT3McpToolPresentation,
} from "./t3McpToolPresentation.ts";

describe("resolveT3McpToolPresentation", () => {
  it("recognizes every T3 tool across provider prefixes and completion suffixes", () => {
    for (const tool of T3_MCP_TOOL_NAMES) {
      expect(resolveT3McpToolPresentation(tool), tool).not.toBeNull();
      expect(resolveT3McpToolPresentation(`mcp__another-server__${tool}`), tool).toBeNull();
    }
    for (const prefix of [
      "mcp__t3-code__",
      "mcp__t3_code__",
      "mcp__t3code__",
      "T3-code.",
      "t3code.",
      "t3-code-direct.",
      "mcp__t3_code_direct__",
      "t3_code/",
      "t3code:",
      "mcp_t3-code_",
      "Seszat ",
      "t3-code · ",
    ]) {
      expect(resolveT3McpToolPresentation(`${prefix}seszat_thread_read completed`)).toEqual({
        displayName: "Read a Seszat thread",
        logo: "seszat",
      });
    }
  });

  it("pretty prints current Seszat MCP tool names", () => {
    expect(resolveT3McpToolPresentation("mcp__seszat__seszat_thread_read")).toEqual({
      displayName: "Read a Seszat thread",
      logo: "seszat",
    });
    expect(resolveT3McpToolPresentation("seszat.create_threads")).toEqual({
      displayName: "Create Seszat threads",
      logo: "seszat",
    });
    expect(resolveT3McpToolPresentation("mcp__seszat__seszat_worktree_handoff")).toEqual({
      displayName: "Hand off thread to a git worktree",
      logo: "seszat",
    });
  });

  it("keeps historical T3 MCP tool names readable as Seszat activity", () => {
    expect(resolveT3McpToolPresentation("mcp__t3-code__t3_thread_read")).toEqual({
      displayName: "Read a Seszat thread",
      logo: "seszat",
    });
    expect(resolveT3McpToolPresentation("t3-code.t3_worktree_status")).toEqual({
      displayName: "Get thread worktree status",
      logo: "seszat",
    });
  });

  it("matches the separator variants ACP registry agents emit", () => {
    for (const name of [
      "mcp_t3-code_delegate_task",
      "t3_code:delegate_task",
      "t3code/delegate_task",
      "t3-code delegate_task",
      "Seszat delegate_task",
      "t3-code__delegate_task",
    ]) {
      expect(resolveT3McpToolPresentation(name)?.displayName).toBe("Delegate a child task");
    }
  });
});

describe("resolveT3McpSummaryAction", () => {
  it("summarizes an action tool by the action each call ran", () => {
    expect(resolveT3McpSummaryAction("mcp__t3-code__t3_queue", { action: "list" })).toBe(
      "queue-list",
    );
    expect(resolveT3McpSummaryAction("t3_queue", { action: "edit" })).toBe("queue-edit");
    expect(resolveT3McpSummaryAction("t3_thread_transfer", { action: "status" })).toBe(
      "thread-transfers",
    );
    expect(resolveT3McpSummaryAction("t3_thread_configure", {})).toBe("thread-configuration");
    expect(resolveT3McpSummaryAction("schedule_task", { scheduledTaskId: "task-1" })).toBe(
      "schedule-update",
    );
    expect(resolveT3McpSummaryAction("delegate_task", { task: "x" })).toBe("delegate");
  });
});
