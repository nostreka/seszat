import { expect, it } from "@effect/vitest";

import { createClaudeLoadedToolsCollector } from "./claudeOutdatedTools.ts";

const tool = (description: string, properties: object = {}) => ({
  name: "mcp__seszat__drag",
  description,
  input_schema: { type: "object", properties },
});
const loads = (...entries: ReadonlyArray<object>) =>
  JSON.stringify({ type: "attachment", attachment: { type: "deferred_tools_record", entries } });
const hookContext = (content: string) =>
  JSON.stringify({
    type: "attachment",
    attachment: { type: "hook_additional_context", content: [content] },
  });
const COMPACTED = JSON.stringify({ type: "system", subtype: "compact_boundary" });

const noteAfter = (
  lines: ReadonlyArray<string>,
  ...current: ReadonlyArray<ReturnType<typeof tool>>
) => {
  const collector = createClaudeLoadedToolsCollector();
  for (const line of lines) collector.push(line);
  return collector.note(current);
};

it("gives a changed definition once, and again only after another change", () => {
  const old = loads({ ...tool("Drag a locator."), defer_loading: true });
  const current = tool("Drag a locator or a point.", { speed: { type: "number" } });
  const note = noteAfter([old], current);
  expect(note).toContain(JSON.stringify(current));
  expect(noteAfter([old, hookContext(note!)], current)).toBeUndefined();
  expect(noteAfter([old, hookContext(note!)], tool("Drag anything."))).toContain("Drag anything.");
});

it("says nothing about tools Claude has not loaded, holds unchanged, or drops at compaction", () => {
  const current = tool("New.");
  expect(noteAfter([], current)).toBeUndefined();
  expect(noteAfter([loads(tool("Old.")), COMPACTED], current)).toBeUndefined();
  expect(
    noteAfter(
      [
        loads({
          input_schema: { properties: {}, type: "object" },
          description: "New.",
          name: current.name,
        }),
      ],
      current,
    ),
  ).toBeUndefined();
});
