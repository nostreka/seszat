import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { CodexSettings, ProviderDriverKind, ProviderInstanceId } from "@seszat/contracts";
import { withInstanceIdentity } from "@seszat/provider-core/server/instanceIdentity";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import {
  checkCodexProviderStatus,
  hasCodexModelDiscovery,
  shouldRefreshCodexProviderOnInterval,
} from "./CodexProvider.ts";
import { mergeProviderSnapshot } from "./ProviderRegistry.ts";

// Catches a healthy instance keeping an old catalog forever or probing an unrelated provider.
it("refreshes only the selected remote catalog when due", () => {
  const config = {
    model_provider: "pool",
    model_providers: { pool: { model_catalog_url: "https://example.test/v1/models" }, local: {} },
    features: { api_key_model_discovery: true },
  };
  const snapshot = {
    status: "ready",
    auth: { status: "authenticated" },
    checkedAt: "2026-01-01T00:00:00Z",
  } as const;
  const due = Date.parse(snapshot.checkedAt) + 30 * 60_000;
  const enabled = hasCodexModelDiscovery(config);
  expect(shouldRefreshCodexProviderOnInterval(snapshot, enabled, due - 1)).toBe(false);
  expect(shouldRefreshCodexProviderOnInterval(snapshot, enabled, due)).toBe(true);
  expect(shouldRefreshCodexProviderOnInterval(snapshot, false, due)).toBe(false);
  expect(hasCodexModelDiscovery({ ...config, model_provider: "local" })).toBe(false);
  expect(hasCodexModelDiscovery({ ...config, features: { api_key_model_discovery: false } })).toBe(
    false,
  );
  expect(
    shouldRefreshCodexProviderOnInterval(
      { ...snapshot, auth: { status: "unauthenticated" } },
      enabled,
      due,
    ),
  ).toBe(false);
  expect(shouldRefreshCodexProviderOnInterval({ ...snapshot, status: "error" }, false, due)).toBe(
    true,
  );
});

// Catches a check made before the network is up replacing the catalog with custom models only.
it.effect("keeps the known models when the remote catalog comes back empty", () =>
  Effect.gen(function* () {
    const settings = Schema.decodeSync(CodexSettings)({
      enabled: true,
      customModels: [{ slug: "custom", name: "Custom" }],
    });
    const check = (slugs: ReadonlyArray<string>) =>
      checkCodexProviderStatus(settings, () =>
        Effect.succeed({
          account: { account: null, requiresOpenaiAuth: false },
          modelDiscovery: true,
          version: "0.180.0",
          models: slugs.map((slug) => ({ slug, name: slug, isCustom: false, capabilities: null })),
          skills: [],
        }),
      ).pipe(
        Effect.map(
          withInstanceIdentity({
            instanceId: ProviderInstanceId.make("codex_pool"),
            driverKind: ProviderDriverKind.make("codex"),
            displayName: undefined,
            accentColor: undefined,
            continuationGroupKey: "codex",
          }),
        ),
      );
    const online = yield* check(["remote"]);
    const offline = yield* check([]);
    const merged = mergeProviderSnapshot(online, offline);

    expect(online.status).toBe("ready");
    expect(merged.modelsRetained).toBe(true);
    expect(merged.models.map((model) => model.slug).toSorted()).toEqual(["custom", "remote"]);
    expect(shouldRefreshCodexProviderOnInterval(offline, true, Date.parse(offline.checkedAt))).toBe(
      true,
    );
  }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);
