import type { ApplicationAgent } from "@seszat/contracts";

export const DEFAULT_APPLICATION_IDLE_TIMEOUT_MS = 60 * 60 * 1_000;

/** The application's role for its model: its instructions, then its skills. */
export const agentInstructions = (agent: ApplicationAgent) =>
  [
    agent.instructions,
    ...(agent.skills ?? []).map((skill) => `## Skill: ${skill.name}\n\n${skill.instructions}`),
  ].join("\n\n");
