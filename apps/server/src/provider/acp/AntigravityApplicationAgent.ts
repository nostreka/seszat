import type { ApplicationAgent } from "@seszat/contracts";
import { agentInstructions } from "@seszat/provider-core/server/applicationAgent";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

export const ANTIGRAVITY_APPLICATION_AGENT = "application";

/**
 * agy's own format for a primary agent. `excludeDefaultComponents` leaves out its coding prompt,
 * shell, file and subagent tools, so only the tools named here and the session's MCP server remain.
 * agy refuses the session when a named tool does not exist, and gives such an agent no page reader.
 */
export function antigravityApplicationAgentFile(agent: ApplicationAgent): string {
  const tools = [
    ...(agent.webSearch === true ? ["search_web"] : []),
    ...(agent.requestUserInput === true ? ["ask_question"] : []),
  ];
  return [
    "---",
    `name: ${ANTIGRAVITY_APPLICATION_AGENT}`,
    "description: The agent of an application",
    "excludeDefaultComponents: true",
    `tools: ${JSON.stringify(tools)}`,
    "---",
    agentInstructions(agent),
    "",
  ].join("\n");
}

/** Leaves the agent where agy looks for a workspace's agents. */
export const writeAntigravityApplicationAgent = Effect.fn("writeAntigravityApplicationAgent")(
  function* (cwd: string, agent: ApplicationAgent) {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = path.join(cwd, ".agents", "agents");
    yield* fileSystem.makeDirectory(directory, { recursive: true });
    yield* fileSystem.writeFileString(
      path.join(directory, `${ANTIGRAVITY_APPLICATION_AGENT}.md`),
      antigravityApplicationAgentFile(agent),
      { mode: 0o600 },
    );
  },
);
