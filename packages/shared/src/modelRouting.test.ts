import { describe, expect, it } from "@effect/vitest";

import { ModelRoutingPolicy, ServerProvider } from "@seszat/contracts";
import * as Schema from "effect/Schema";

import { buildModelRoutingOffer } from "./modelRouting.ts";

const decodePolicy = Schema.decodeSync(ModelRoutingPolicy);
const policy = decodePolicy({
  schemaVersion: 2,
  classes: Object.fromEntries(
    ["routine", "standard", "complex", "all_in"].map((tier) => [
      tier,
      {
        enabled: true,
        targets: [
          { harness: "codex", model: "test-model" },
          { harness: "opencode", model: "test-model" },
        ],
      },
    ]),
  ),
});

const SOL = "codex/test-model";
const GO = "opencode/test-model";

const decodeProvider = Schema.decodeSync(ServerProvider);

const provider = (
  instanceId: string,
  driver: string,
  modelFamily: string,
  capabilities: Record<string, boolean>,
) =>
  decodeProvider({
    instanceId,
    driver,
    enabled: true,
    installed: true,
    version: null,
    status: "ready",
    auth: { status: "authenticated", email: "test@example.com" },
    checkedAt: "2026-09-08T00:00:00.000Z",
    models: [{ slug: "test-model", name: "Test", isCustom: false, capabilities: { modelFamily } }],
    ...capabilities,
  });

// Codex accepts both a projectless conversation and attached locations;
// OpenCode accepts neither, which is exactly the pair that shipped a child
// against an adapter that could only fail once it tried to start.
const providers = [
  provider("local-codex", "codex", "gpt", {
    supportsRepositoryFree: true,
    supportsMultipleLocations: true,
  }),
  provider("local-opencode", "opencode", "deepseek", {
    supportsRepositoryFree: false,
  }),
];

const offerFor = (context?: { repositoryFree: boolean; locationContext: boolean }) =>
  buildModelRoutingOffer({
    policy,
    complexity: "standard",
    providers,
    ...(context === undefined ? {} : { context }),
  });

describe("buildModelRoutingOffer", () => {
  it("offers every executable candidate when the offer is not for a specific conversation", () => {
    expect(offerFor().offer.map((entry) => entry.candidateId)).toEqual([SOL, GO]);
  });

  // catches: a Gemini offer spending the separate Claude and GPT quota in Antigravity.
  it("offers only the executing Antigravity instance's Gemini quota", () => {
    const base = provider("local-antigravity", "antigravity", "google", {});
    const checkedAt = base.checkedAt;
    const usageLimits = {
      checkedAt,
      windows: [
        { id: "3p-5h", label: "Claude/GPT", kind: "session", usedPercent: 100 },
        { id: "gemini-5h", label: "Gemini", kind: "session", usedPercent: 25 },
        { id: "gemini-weekly", label: "Gemini", kind: "weekly", usedPercent: 10 },
      ],
    } as const;
    const account = {
      ...base,
      usageLimits,
      models: [{ ...base.models[0]!, slug: "gemini-4-neon" }],
    };
    const result = buildModelRoutingOffer({
      policy: decodePolicy({
        schemaVersion: 2,
        classes: {
          standard: {
            enabled: true,
            targets: [{ harness: "antigravity", model: "gemini-4-neon" }],
          },
        },
      }),
      complexity: "standard",
      providers: [account],
    });
    expect(result.offer[0]).toMatchObject({
      localTargetRef: account.instanceId,
      localBudget: {
        checkedAt,
        windows: [
          { kind: "session", usedPercent: 25 },
          { kind: "weekly", usedPercent: 10 },
        ],
      },
    });
  });

  // catches: a projectless child is offered an adapter that cannot run without
  // a repository, so it is created, holds the allocation and fails at start.
  it("drops candidates that cannot run a repository-free conversation", () => {
    const result = offerFor({ repositoryFree: true, locationContext: false });
    expect(result.offer.map((entry) => entry.candidateId)).toEqual([SOL]);
    expect(result.skipped).toContainEqual(
      expect.objectContaining({ candidateId: GO, reasonCode: "repository-free-unsupported" }),
    );
  });

  it("offers Antigravity for a repository-free child inheriting locations", () => {
    const result = buildModelRoutingOffer({
      policy: decodePolicy({
        ...policy,
        classes: {
          ...policy.classes,
          standard: { enabled: true, targets: [{ harness: "antigravity", model: "test-model" }] },
        },
      }),
      complexity: "standard",
      providers: [
        provider("local-antigravity", "antigravity", "gemini", {
          supportsRepositoryFree: true,
          supportsMultipleLocations: true,
        }),
      ],
      context: { repositoryFree: true, locationContext: true },
    });
    expect(result.offer.map((candidate) => candidate.candidateId)).toEqual([
      "antigravity/test-model",
    ]);
  });

  // catches: a child inheriting the parent's locations is offered an adapter
  // that rejects attached location context at session open.
  it("drops candidates that cannot accept attached location context", () => {
    const result = offerFor({ repositoryFree: false, locationContext: true });
    expect(result.offer.map((entry) => entry.candidateId)).toEqual([SOL]);
    expect(result.skipped).toContainEqual(
      expect.objectContaining({ candidateId: GO, reasonCode: "location-context-unsupported" }),
    );
  });
});
