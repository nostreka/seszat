import { expect, it } from "@effect/vitest";
import { viewerCommand } from "./GeckoConnection.ts";

// Without the flag the host sends moving elements as pictures instead of letting the viewer play them.
it("forwards local CSS playback only when the viewer asks for it", () => {
  const url = "https://example.org/";
  const attach = { op: "attach", jxl: true };
  const go = { op: "go", url, thread: true, jxl: true };
  for (const controlled of [true, false])
    expect(viewerCommand({ ...attach, play: true }, controlled)).toEqual({ ...attach, play: true });
  expect(viewerCommand({ op: "go", url, jxl: true, play: true }, true)).toEqual({
    ...go,
    play: true,
  });
  expect(viewerCommand({ op: "go", url, play: true }, false)).toBeNull();
  for (const play of [undefined, false, 1, "true", {}]) {
    expect(viewerCommand({ ...attach, play }, true)).toStrictEqual(attach);
    expect(viewerCommand({ op: "go", url, jxl: true, play }, true)).toStrictEqual(go);
  }
  expect(viewerCommand({ op: "reload", play: true }, true)).toStrictEqual({ op: "reload" });
});
