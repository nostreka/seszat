import { describe, expect, it } from "@effect/vitest";
import {
  offersProviderModels,
  ProviderDriverKind,
  ProviderInstanceId,
  type ServerProvider,
} from "@seszat/contracts";

import { mergeProviderSnapshot } from "./ProviderRegistry.ts";
import { hydrateCachedProvider } from "./providerStatusCache.ts";

const model = (slug: string, isCustom: boolean): ServerProvider["models"][number] => ({
  slug,
  name: slug,
  isCustom,
  capabilities: null,
});

const ready: ServerProvider = {
  instanceId: ProviderInstanceId.make("codex_pool"),
  driver: ProviderDriverKind.make("codex"),
  enabled: true,
  installed: true,
  version: "0.180.0",
  status: "ready",
  auth: { status: "unknown" },
  checkedAt: "2026-12-26T20:45:00.000Z",
  models: [model("custom", true), model("listed", false)],
  slashCommands: [],
  skills: [],
};

// What the Codex check reports when `model/list` misses its deadline.
const catalogTimeout = (checkedAt: string): ServerProvider => ({
  ...ready,
  status: "warning",
  checkedAt,
  models: [model("custom", true)],
});
const slugs = (provider: ServerProvider) => provider.models.map(({ slug }) => slug);

describe("Codex model catalog timeouts", () => {
  it("keeps offering the known models through repeated timeouts and a restart", () => {
    const once = mergeProviderSnapshot(ready, catalogTimeout("2026-12-26T20:50:00.000Z"));
    const twice = mergeProviderSnapshot(once, catalogTimeout("2026-12-26T20:55:00.000Z"));
    const restarted = hydrateCachedProvider({
      cachedProvider: twice,
      fallbackProvider: { ...catalogTimeout("2026-12-26T20:56:00.000Z"), installed: false },
    });
    const afterRestart = mergeProviderSnapshot(
      restarted,
      catalogTimeout("2026-12-26T20:57:00.000Z"),
    );
    for (const provider of [once, twice, restarted, afterRestart]) {
      expect(slugs(provider)).toEqual(["custom", "listed"]);
      expect(offersProviderModels(provider)).toBe(true);
    }
  });

  it("stops offering them after repeated failures or a sign-out", () => {
    const once = mergeProviderSnapshot(ready, catalogTimeout("2026-12-26T20:50:00.000Z"));
    const next = catalogTimeout("2026-12-26T20:55:00.000Z");
    expect(offersProviderModels(mergeProviderSnapshot(once, { ...next, status: "error" }))).toBe(
      false,
    );
    expect(
      offersProviderModels(
        mergeProviderSnapshot(once, { ...next, auth: { status: "unauthenticated" } }),
      ),
    ).toBe(false);
  });

  it("stops offering another driver after repeated warnings, which can mean a lost sign-in", () => {
    const driver = ProviderDriverKind.make("opencode");
    const warn = (checkedAt: string) => ({ ...catalogTimeout(checkedAt), driver });
    const once = mergeProviderSnapshot({ ...ready, driver }, warn("2026-12-26T20:50:00.000Z"));
    expect(offersProviderModels(once)).toBe(true);
    expect(
      offersProviderModels(mergeProviderSnapshot(once, warn("2026-12-26T20:55:00.000Z"))),
    ).toBe(false);
  });
});
