import { expect, it } from "@effect/vitest";

import {
  claudeApprovalPresentation,
  claudeBypassSubagentDenialMessage,
} from "./ClaudeAdapter.ts";

type CallbackOptions = Parameters<typeof claudeApprovalPresentation>[0]["callbackOptions"];

// Catches blaming Claude's own check for an approval that the user's ask rule forced.
it("names the user's ask rule when Claude reports only the reason type", () => {
  const cause = (
    decisionReasonType: string,
    extra: Partial<CallbackOptions> = { suppressAlwaysAllowRule: false },
  ) => {
    const callbackOptions = { ...extra, decisionReasonType } as CallbackOptions;
    return claudeApprovalPresentation({
      permissionMode: "bypassPermissions",
      prompt: "rm -rf /home/user/repos/app",
      callbackOptions,
    }).fullAccessOverride;
  };
  expect(cause("rule")).toBe("ask_rule");
  expect(cause("subcommandResults")).toBe("ask_rule");
  expect(cause("subcommandResults", {})).toBe("ask_rule");
  expect(cause("safetyCheck")).toBe("provider_check");
});

// Catches blaming a nonexistent ask rule when a compound command hits Claude's own safety check
// (for example, a glob + ".." path checked against Read deny rules inside a pipeline).
it("names Claude's check on compound subcommandResults with suppressAlwaysAllowRule", () => {
  const presentation = claudeApprovalPresentation({
    permissionMode: "bypassPermissions",
    prompt: "tail -30 build/zen-*/scripts/../package.json | head -5",
    callbackOptions: {
      suppressAlwaysAllowRule: true,
      decisionReasonType: "subcommandResults",
    } as CallbackOptions,
  });
  expect(presentation.fullAccessOverride).toBe("provider_check");
  expect(presentation.reason).toContain("safety check");
  expect(presentation.options?.map((option) => option.decision)).toEqual(["decline", "accept"]);
});

it("still names the user's ask rule when matchedAskRule is present alongside suppressAlwaysAllowRule", () => {
  const presentation = claudeApprovalPresentation({
    permissionMode: "bypassPermissions",
    prompt: "rm -rf /home/user/repos/app | cat",
    callbackOptions: {
      suppressAlwaysAllowRule: true,
      matchedAskRule: { source: "userSettings", toolName: "Bash", ruleContent: "rm -*r*/repos*" },
      decisionReasonType: "subcommandResults",
    } as CallbackOptions,
  });
  expect(presentation.fullAccessOverride).toBe("ask_rule");
});

it("surfaces blockedPath without terminal escapes when a safety check omits decisionReason", () => {
  const presentation = claudeApprovalPresentation({
    permissionMode: "bypassPermissions",
    prompt: "tail -30 build/zen-*/scripts/../package.json",
    callbackOptions: {
      blockedPath: "\u001b[31mbuild/zen-*/scripts/../package.json\u001b[0m",
      suppressAlwaysAllowRule: true,
      decisionReasonType: "safetyCheck",
    } as CallbackOptions,
  });
  expect(presentation.fullAccessOverride).toBe("provider_check");
  expect(presentation.reason).toBe(
    "Claude Code's safety check could not verify path: build/zen-*/scripts/../package.json",
  );
});

it("denies provider_check overrides in delegated subagents while preserving ask_rule approvals", () => {
  const providerCheck = claudeApprovalPresentation({
    permissionMode: "bypassPermissions",
    prompt: "tail -30 build/zen-*/scripts/../package.json",
    callbackOptions: {
      blockedPath: "build/zen-*/scripts/../package.json",
      suppressAlwaysAllowRule: true,
      decisionReasonType: "safetyCheck",
    } as CallbackOptions,
  });
  const askRule = claudeApprovalPresentation({
    permissionMode: "bypassPermissions",
    prompt: "rm -rf /home/user/repos/app",
    callbackOptions: {
      decisionReasonType: "rule",
    } as CallbackOptions,
  });

  expect(
    claudeBypassSubagentDenialMessage({
      delegated: false,
      permissionMode: "bypassPermissions",
      presentation: providerCheck,
    }),
  ).toBeUndefined();

  expect(
    claudeBypassSubagentDenialMessage({
      delegated: true,
      permissionMode: "default",
      presentation: providerCheck,
    }),
  ).toBeUndefined();

  // User ask rules must still reach the approval card on the parent thread.
  expect(
    claudeBypassSubagentDenialMessage({
      delegated: true,
      permissionMode: "bypassPermissions",
      presentation: askRule,
    }),
  ).toBeUndefined();

  const safetyMessage = claudeBypassSubagentDenialMessage({
    delegated: true,
    permissionMode: "bypassPermissions",
    presentation: providerCheck,
  });
  expect(safetyMessage).toContain("safety check");
  expect(safetyMessage).toContain("build/zen-*/scripts/../package.json");
});
