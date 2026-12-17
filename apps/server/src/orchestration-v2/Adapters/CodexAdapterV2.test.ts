import { assert, it } from "@effect/vitest";
import { codexApplicationThreadParams } from "./CodexAdapterV2.ts";

// Opting into interactive tools must not grant execution or widen other applications' access.
it("keeps web lookups and default-mode questions opt-in for isolated applications", () => {
  const agent = { agentId: "chat", instructions: "Help the user.", tools: [] };
  const input = {
    agent,
    model: "model",
    reasoningEffort: undefined,
    cwd: null,
    mcpServers: [],
    pluginIds: [],
  };
  assert.include(codexApplicationThreadParams(input).config, {
    web_search: "disabled",
    "tools.experimental_request_user_input.enabled": false,
  });
  const thread = codexApplicationThreadParams({
    ...input,
    agent: { ...agent, webSearch: true, requestUserInput: true },
  });
  assert.include(thread.config, {
    web_search: "live",
    "tools.experimental_request_user_input.enabled": true,
    "features.default_mode_request_user_input": true,
    "features.shell_tool": false,
    "features.browser_use": false,
  });
  assert.deepEqual(thread.environments, []);
  assert.equal(thread.sandbox, "read-only");
  assert.equal(thread.developerInstructions, agent.instructions);
});
