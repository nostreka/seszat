import { PreviewTabId, ThreadId, type PreviewAutomationRequest } from "@seszat/contracts";
import { expect, it } from "@effect/vitest";
import { geckoAutomation, type Command, type Scene } from "./gecko.ts";

const list = {
  id: 7,
  x: 10,
  v: 20,
  name: "Colors",
  multiple: true,
  options: ["Red", "Green", "Blue"].map((label, index) => ({
    id: 71 + index,
    label,
    value: label.toLowerCase(),
    selected: false,
    disabled: false,
  })),
};

/** One tab whose page answers with the next state every time it is read. */
function tab(...states: Partial<Scene>[]) {
  const commands: Command[] = [];
  const engine = geckoAutomation("tab", "", {
    unsupported: (message = "unsupported") => new Error(message),
    normalizeUrl: (url) => url,
  });
  const act = (
    operation: PreviewAutomationRequest["operation"],
    input: unknown,
    timeoutMs = 2000,
  ) =>
    engine.action(
      {
        requestId: "one",
        threadId: ThreadId.make("thread"),
        tabId: PreviewTabId.make("tab"),
        operation,
        input,
        timeoutMs,
      },
      async (command) => {
        commands.push(command);
        const meta = { rev: 1, y: 0, controls: [list], ...states[0] };
        if (command.op === "inspect" && states.length > 1) states.shift();
        engine.update(command, meta);
        return { meta, pixels: Buffer.alloc(0) };
      },
    );
  return { act, commands };
}

// Waiting must work with a worker that cannot search the whole page, and must not outlive a question.
it("waits for text in view or anywhere on the page", async () => {
  await tab({ text: "Loading" }, { text: "Saved" }).act("waitFor", { text: "Saved" });
  const whole = tab({ text: "Top", found: true });
  await whole.act("waitFor", { text: "Bottom" });
  expect(whole.commands).toEqual([{ op: "inspect", wanted: "Bottom" }]);
  await expect(
    tab({ text: "Loading" }).act("waitFor", { text: "Saved" }, 700),
  ).rejects.toMatchObject({
    tag: "PreviewAutomationTimeoutError",
  });
  const dialog = { id: 1, type: "alert", origin: null, message: "Sure?" };
  await expect(tab({ dialog }).act("waitFor", { text: "Saved" })).rejects.toMatchObject({
    detail: "dialogPending",
  });
  await expect(tab({}).act("waitFor", { selector: "#saved" })).rejects.toThrow("aria-ref");
});

// A list of several options needs all of them in one command, or the page sees half a choice.
it("chooses several options at once", async () => {
  const { act, commands } = tab({ selected: ["red", "blue"] });
  const { accessibilityTree } = (await act("snapshot", { pixelsRequired: false })) as {
    accessibilityTree: string;
  };
  const locator = "aria-ref=" + /listbox "Colors" \[ref=([^\]]+)\]/.exec(accessibilityTree)![1];
  await act("select", { locator, values: ["Red", "blue"] });
  expect(commands.at(-1)).toMatchObject({ op: "select", id: 7, options: [71, 73] });
  expect(commands.at(-1)).not.toHaveProperty("option");
});
