import { expect, it } from "@effect/vitest";
import type { Page } from "playwright-core";
import { click, drag } from "./ServerBrowserPage.ts";

it("checks both endpoints before pressing and releases the mouse if a drag fails", async () => {
  const events: unknown[] = [];
  const page = {
    once: () => {},
    off: () => {},
    viewportSize: () => ({ width: 640, height: 480 }),
    locator: () => ({ boundingBox: async () => ({ x: 10, y: 20, width: 40, height: 30 }) }),
    mouse: {
      move: async (x: number, y: number, options?: { steps: number }) => {
        events.push([x, y]);
        if (options?.steps) throw new Error("Page closed");
      },
      down: async () => events.push("down"),
      up: async () => {
        events.push("up");
        throw new Error("Cannot release");
      },
    },
  } as unknown as Page;
  const source = { x: 0, y: 0 };
  const target = { x: 640, y: 200 };
  await expect(click(page, target)).rejects.toThrow("640 × 480");
  await expect(drag(page, { source, target })).rejects.toThrow("640 × 480");
  expect(events).toEqual([]);
  await expect(drag(page, { source, target: "#end" })).rejects.toThrow("Page closed");
  expect(events).toEqual([[0, 0], "down", [30, 35], "up"]);
});

it("returns while a press waits for a dialog and only releases after the answer", async () => {
  const answer = Promise.withResolvers<void>();
  const released = Promise.withResolvers<void>();
  const events: string[] = [];
  let open: (() => void) | undefined;
  const page = {
    viewportSize: () => ({ width: 640, height: 480 }),
    once: (_: string, callback: () => void) => {
      open = callback;
    },
    off: () => {
      open = undefined;
    },
    mouse: {
      move: async () => events.push("move"),
      down: async () => {
        events.push("down");
        open!();
        await answer.promise;
      },
      up: async () => {
        events.push("up");
        released.resolve();
      },
    },
  } as unknown as Page;
  await drag(page, { source: { x: 10, y: 20 }, target: { x: 100, y: 120 } });
  expect(open).toBeUndefined();
  expect(events).toEqual(["move", "down"]);
  answer.resolve();
  await released.promise;
  expect(events).toEqual(["move", "down", "up"]);
});
