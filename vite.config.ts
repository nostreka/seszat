import { defineConfig } from "vite-plus";

export default defineConfig({
  test: {
    include: ["apps/server/src/**/*.test.ts", "packages/*/src/**/*.test.ts"],
    globalSetup: ["packages/shared/src/testing/memoryTemp.ts"],
    setupFiles: ["packages/shared/src/testing/setup.ts"],
    hookTimeout: 45_000,
    testTimeout: 45_000,
  },
});
