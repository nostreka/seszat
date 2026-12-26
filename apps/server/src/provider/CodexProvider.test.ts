import { expect, it } from "@effect/vitest";
import { hasCodexModelDiscovery, shouldRefreshCodexProviderOnInterval } from "./CodexProvider.ts";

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
