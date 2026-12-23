import { expect, it } from "@effect/vitest";

import { claudeApprovalPresentation } from "./ClaudeAdapter.ts";

// Catches blaming Claude's own check for an approval that the user's ask rule forced.
it("names the user's ask rule when Claude reports only the reason type", () => {
  const cause = (decisionReasonType: string) => {
    const callbackOptions = { suppressAlwaysAllowRule: false, decisionReasonType };
    return claudeApprovalPresentation({
      permissionMode: "bypassPermissions",
      prompt: "rm -rf /home/user/repos/app",
      callbackOptions,
    }).fullAccessOverride;
  };
  expect(cause("rule")).toBe("ask_rule");
  expect(cause("subcommandResults")).toBe("ask_rule");
  expect(cause("safetyCheck")).toBe("provider_check");
});
