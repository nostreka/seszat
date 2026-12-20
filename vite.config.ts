import { defineConfig } from "vite-plus";

export default defineConfig({
  test: {
    include: ["apps/server/src/**/*.test.ts", "packages/*/src/**/*.test.ts"],
    setupFiles: ["packages/shared/src/testing/i18n.ts"],
    hookTimeout: 45_000,
    testTimeout: 45_000,
  },
});
