import { assert, it } from "@effect/vitest";

import { AntigravityProviderCapabilities } from "./AntigravityConfig.ts";

// Upstream's ACP default is false, so an upstream merge can silently drop Seszat's override.
it("offers Antigravity for conversations without a repository", () => {
  assert.isTrue(AntigravityProviderCapabilities.context.repositoryFree);
});
