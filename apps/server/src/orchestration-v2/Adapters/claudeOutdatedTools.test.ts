import { expect, it } from "@effect/vitest";

import {
  claudeOutdatedToolsNote,
  createClaudeLoadedToolsCollector,
} from "./claudeOutdatedTools.ts";

const tool = (description: string, properties: object = {}) => ({
  name: "mcp__seszat__drag",
  description,
  input_schema: { type: "object", properties },
});
const loads = (...entries: ReadonlyArray<object>) => ({
  type: "attachment",
  attachment: { type: "deferred_tools_record", entries },
});
const hookContext = (content: string) => ({
  type: "attachment",
  attachment: { type: "hook_additional_context", content: [content] },
});
const COMPACTED = { type: "system", subtype: "compact_boundary" };

// Entries follow each other unless one names its parent; uuids are their positions.
const noteAfter = (
  lines: ReadonlyArray<object>,
  current: ReturnType<typeof tool>,
  headUuid?: string,
) => {
  const collector = createClaudeLoadedToolsCollector();
  lines.forEach((line, index) =>
    collector.push(
      JSON.stringify({ uuid: `${index}`, parentUuid: index ? `${index - 1}` : null, ...line }),
    ),
  );
  return claudeOutdatedToolsNote(collector.loaded(headUuid), [current]);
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

it("ignores turns a rewind removed", () => {
  const current = tool("New.");
  const note = noteAfter([loads(tool("Old."))], current)!;
  for (const removed of [COMPACTED, hookContext(note)]) {
    expect(noteAfter([loads(tool("Old.")), removed], current, "0")).toBe(note);
    expect(
      noteAfter([loads(tool("Old.")), removed, { type: "user", parentUuid: "0" }], current),
    ).toBe(note);
  }
  expect(noteAfter([{ type: "user" }, loads(tool("Old."))], current, "0")).toBeUndefined();
});
