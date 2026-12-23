import { expect, it } from "@effect/vitest";
import type { Page } from "playwright-core";
import { click, drag } from "./ServerBrowserPage.ts";

it("checks both endpoints before pressing and releases the mouse if a drag fails", async () => {
  const events: unknown[] = [];
  const page = {
    viewportSize: () => ({ width: 640, height: 480 }),
    locator: () => ({ boundingBox: async () => ({ x: 10, y: 20, width: 40, height: 30 }) }),
    mouse: {
      move: async (x: number, y: number, options?: { steps: number }) => {
        events.push([x, y]);
        if (options?.steps) throw new Error("Page closed");
      },
      down: async () => events.push("down"),
      up: async () => events.push("up"),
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
