import { assert, it } from "@effect/vitest";
import type * as EffectAcpSchema from "@seszat/effect-acp/compat";

import { antigravityPermissionDisposition } from "./AntigravityAcpSupport.ts";

const request = (title: string, rawInput: unknown) =>
  ({
    sessionId: "agy-session",
    toolCall: { toolCallId: "call-1", title, kind: "other", rawInput },
    options: [],
  }) as unknown as EffectAcpSchema.RequestPermissionRequest;

// Antigravity's auto modes must run skill reads and Rules & Skills edits through tool_call
// without asking, as for every other Seszat tool, while unknown targets still ask.
it("runs read_skill and edit_guidance through tool_call unasked in auto modes", () => {
  for (const runtimeMode of ["auto", "auto-accept-edits"] as const) {
    const policy = { runtimeMode, cwd: "/tmp" };
    for (const name of ["read_skill", "edit_guidance"]) {
      const args = { name, arguments: {} };
      assert.equal(
        antigravityPermissionDisposition(policy, request("Run mcp_seszat_tool_call", args)),
        "allow",
        `${runtimeMode} ${name}`,
      );
      assert.equal(
        antigravityPermissionDisposition(
          policy,
          request("MCP Tool tool_call", {
            ServerName: "seszat",
            ToolName: "tool_call",
            Arguments: args,
          }),
        ),
        "allow",
        `${runtimeMode} proxied ${name}`,
      );
    }
    assert.equal(
      antigravityPermissionDisposition(
        policy,
        request("Run mcp_seszat_tool_call", { name: "not_a_seszat_tool", arguments: {} }),
      ),
      "ask",
    );
  }
});
