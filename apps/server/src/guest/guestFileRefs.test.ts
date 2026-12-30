import { describe, expect, it } from "vite-plus/test";

import { makeCommandFrameCleaner, withoutFileRefs, withoutFileRefText } from "./guestFileRefs.ts";

const fileRef = {
  version: 1,
  spaceId: "SECRET-space",
  itemId: "SECRET-item",
  revisionId: "SECRET-r1",
  currentRevisionId: "SECRET-r2",
  origin: "html",
  delivery: "confirmed",
  projectId: "SECRET-project",
};
const page = { htmlRender: { attachmentId: "page", fileRef, title: "Report" }, done: true };
const clean = { htmlRender: { attachmentId: "page", title: "Report" }, done: true };
const encodings: ReadonlyArray<readonly [string, (value: unknown) => string]> = [
  ["compact", (value) => JSON.stringify(value)],
  ["indented", (value) => JSON.stringify(value, null, 2)],
  ["escaped", (value) => JSON.stringify({ text: JSON.stringify(value) })],
  ["escaped and indented", (value) => JSON.stringify({ text: JSON.stringify(value, null, 2) })],
  ["escaped twice", (value) => JSON.stringify(JSON.stringify({ text: JSON.stringify(value) }))],
];

describe("file references in guest text", () => {
  it.each(encodings)("removes only the reference from wrapped %s JSON", (name, encode) => {
    const text = withoutFileRefText(`Wall time: 1s\nOutput:\n${encode(page)}\nExit "0", {ok}`);
    expect(text).not.toContain("SECRET");
    if (name === "indented") {
      expect(JSON.parse(text.slice(text.indexOf("{"), text.lastIndexOf("}\nExit") + 1))).toEqual(
        clean,
      );
      expect(text.endsWith('\nExit "0", {ok}')).toBe(true);
    } else {
      expect(text).toBe(`Wall time: 1s\nOutput:\n${encode(clean)}\nExit "0", {ok}`);
    }
  });

  it.each(encodings)("leaks nothing from %s JSON cut short at any point", (_, encode) => {
    const text = encode(page);
    for (let end = 0; end <= text.length; end++) {
      const cut = withoutFileRefText(`Output:\n${text.slice(0, end)}\n...[truncated]`);
      expect(cut, `cut at ${end}`).not.toContain("SECRET");
      expect(cut.startsWith("Output:\n") && cut.endsWith("\n...[truncated]")).toBe(true);
    }
  });

  it.each(encodings)(
    "leaks no whole id from %s JSON that lost its start or middle",
    (_, encode) => {
      const text = encode(page);
      // From here on only the project is left, which nothing tells apart from other output.
      const last = text.indexOf("confirmed");
      for (let start = 0; start < last; start++) {
        const tail = withoutFileRefText(text.slice(start));
        expect(tail, `starts at ${start}`).not.toContain("SECRET");
        const middle = withoutFileRefText(`${text.slice(0, 60)}\n[cut]\n${text.slice(start)}`);
        if (start > 60) expect(middle, `resumes at ${start}`).not.toContain("SECRET");
      }
    },
  );

  it("leaves other output alone", () => {
    for (const text of [
      'const fileRef = { path: "a" };',
      'log: {"itemId":"i1","title":"A","delivery":"courier","origin":"PL"}',
      '{"spaceId":"s1","itemId":"i1","revisionId":"r1"} trailing',
      'the "fileRef" field and its "delivery" state',
      '  "revisionId": "r1",\n  "title": "A"',
    ]) {
      expect(withoutFileRefText(text)).toBe(text);
    }
    const message = { type: "assistant_message", text: `See ${JSON.stringify(page)}` };
    expect(withoutFileRefs(message)).toBe(message);
    const command = { type: "command_execution", output: "delivery ok" };
    expect(withoutFileRefs(command)).toBe(command);
  });

  it("cleans live output whose reference spans frames", () => {
    const text = `Output:\n${JSON.stringify(page)}\nnext\n`;
    for (const size of [1, 7, 40]) {
      const next = makeCommandFrameCleaner();
      let shown = "";
      for (let at = 0; at < text.length; at += size) {
        const frame = next({
          kind: at === 0 ? "replace" : "append",
          text: text.slice(at, at + size),
          truncated: false,
          running: true,
        });
        shown = frame.kind === "replace" ? frame.text : shown + frame.text;
        expect(shown).not.toContain("SECRET");
      }
      expect(shown).toBe(`Output:\n${JSON.stringify(clean)}\nnext\n`);
    }
    const plain = { kind: "append", text: "a", truncated: false, running: true } as const;
    expect(makeCommandFrameCleaner()(plain)).toEqual(plain);
  });
});
