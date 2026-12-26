// @effect-diagnostics-next-line nodeBuiltinImport:off - A socket peer exercises the actual binary channel.
import { createServer } from "node:net";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { expect, it } from "@effect/vitest";
import {
  EnvironmentId,
  ThreadId,
  type PreviewAutomationOperation,
  type PreviewAutomationResizeResult,
  type PreviewAutomationStatus,
  type PreviewAutomationSnapshot,
} from "@seszat/contracts";
import { Effect, Queue } from "effect";
import { liveThreadsLayer, liveThreadShell } from "../mcp/McpToolAccess.testkit.ts";
import * as Broker from "../mcp/PreviewAutomationBroker.ts";
import * as Manager from "./Manager.ts";
import { makeGeckoTransfer } from "./ServerBrowserStream.ts";
import { makeGeckoBrowser } from "./GeckoBrowser.ts";

// Catches a second browser opening for the viewer, stale actions after takeover and leaking private pixels.
it.effect("uses one bound Firefox tab across broker, catalog and viewer handoff", () =>
  Effect.gen(function* () {
    const path = `/tmp/gecko-${crypto.randomUUID()}.sock`;
    const commands: Record<string, unknown>[] = [];
    let size: unknown[] | undefined;
    let clickModifiers = false;
    let loseReply = false;
    const url = "https://example.org/";
    const host = createServer((socket) => {
      let pending = "";
      socket.setEncoding("utf8").on("data", (chunk) => {
        pending += chunk;
        while (pending.includes("\n")) {
          const index = pending.indexOf("\n");
          const q = JSON.parse(pending.slice(0, index));
          pending = pending.slice(index + 1);
          commands.push(q);
          if (q.op === "resize") size = [q.width, q.height, 2];
          if (q.op === "bind") continue;
          if (loseReply) {
            loseReply = false;
            socket.destroy();
            return;
          }
          const meta = Buffer.from(
            JSON.stringify(
              q.op === "close"
                ? { closed: true }
                : {
                    url,
                    title: "Example",
                    rev: 9,
                    ...(size ? { size } : {}),
                    ...(clickModifiers ? { clickModifiers: true } : {}),
                    y: 0,
                    text: "Page",
                    controls: [
                      { id: 7, name: "Go", x: 12, v: 45 },
                      { id: 8, name: "Search", field: true, x: 15, v: 16 },
                      { id: 13, name: "Message", rich: true, x: 30, v: 70 },
                      {
                        id: 9,
                        name: "Choice",
                        x: 22,
                        v: 50,
                        options: [
                          { id: 10, label: "One", value: "1", selected: true },
                          { id: 11, label: "Two", value: "2" },
                          { id: 12, label: "Three", value: "3", disabled: true },
                        ],
                      },
                    ],
                    ...(q.op === "select" ? { selected: [q.option === 11 ? "2" : "1"] } : {}),
                    ...(q.op === "point" && q.id === 8
                      ? { focus: { id: 8, value: "old", start: 3, end: 3 } }
                      : {}),
                    ...(q.id === 13 ? { rich: { id: 13 } } : {}),
                    loginScope: "thread",
                    newTabScope: "thread",
                  },
            ),
          );
          const pixels =
            q.op === "snapshot"
              ? Buffer.from("89504e470d0a1a0a0000000d494844520000050000000320", "hex")
              : Buffer.alloc(0);
          const header = Buffer.alloc(8);
          header.writeUInt32BE(4 + meta.length + pixels.length);
          header.writeUInt32BE(meta.length, 4);
          socket.write(header.subarray(0, 3));
          socket.write(Buffer.concat([header.subarray(3), meta, pixels]));
        }
      });
    });
    yield* Effect.acquireRelease(
      Effect.promise(
        () =>
          new Promise<void>((resolve, reject) => host.once("error", reject).listen(path, resolve)),
      ),
      () =>
        Effect.sync(() => {
          host.close();
        }),
    );
    const environmentId = EnvironmentId.make("host");
    const threadId = ThreadId.make("thread");
    const broker = yield* Broker.make;
    const manager = yield* Manager.make;
    const browser = yield* makeGeckoBrowser(environmentId, path).pipe(
      Effect.provideService(Broker.PreviewAutomationBroker, broker),
      Effect.provideService(Manager.PreviewManager, manager),
    );
    const shell = liveThreadShell(threadId);
    const scope = {
      environmentId,
      thread: {
        threadId,
        providerSessionId: "ps",
        providerInstanceId: shell.providerInstanceId,
        previewExecutor: { id: "turn", runId: shell.activeRunId!, isCurrent: Effect.succeed(true) },
      },
      client: undefined,
      issuedAt: 1,
      requestNamespace: "test",
      capabilities: new Set(["preview"] as const),
    };
    const invoke = <A = PreviewAutomationStatus>(
      operation: PreviewAutomationOperation,
      input: unknown = {},
      tabId?: string,
    ) =>
      broker.invoke<A>({
        scope,
        sharedThreadId: threadId,
        operation,
        input,
        ...(tabId ? { tabId } : {}),
      });
    expect(
      (yield* Effect.flip(invoke("open", { target: { kind: "environment-port", port: 8080 } })))
        ._tag,
    ).toBe("PreviewAutomationUnsupportedClientError");
    expect(commands).toHaveLength(0);
    const { tabId } = yield* invoke("open", { url });
    expect(tabId).toBeTruthy();
    if (!tabId) return;
    expect(commands.slice(0, 2)).toEqual([
      { op: "bind", environment: environmentId, thread: threadId, tab: tabId },
      { op: "go", url, jxl: false, thread: true, metadataOnly: true },
    ]);
    expect((yield* manager.list({ threadId })).sessions.map((s) => s.tabId)).toEqual([tabId]);
    expect((yield* invoke("status")).tabs?.[0]).toMatchObject({ tabId, ownedByCaller: true, url });
    yield* Effect.flip(invoke("evaluate", { script: "1" }));
    const snap = yield* invoke<PreviewAutomationSnapshot>("snapshot", {}, tabId);
    expect(snap.screenshot.width).toBe(1280);
    expect(snap.accessibilityTree).toContain("[ref=t3-1-e7]");
    expect(snap.accessibilityTree).toContain('combobox "Choice" [ref=t3-1-e9]');
    expect(snap.accessibilityTree).toContain('option "One" value="1" [selected]');
    expect(snap.accessibilityTree).toContain('option "Three" value="3" [disabled]');
    const select = (...values: string[]) =>
      invoke("select", { locator: "aria-ref=t3-1-e9", values }, tabId);
    expect(yield* select("Two")).toEqual({ selected: ["2"] });
    expect(commands.at(-1)).toMatchObject({
      op: "select",
      id: 9,
      option: 11,
      rev: 9,
      x: 22,
      v: 50,
      y: 0,
      metadataOnly: true,
    });
    expect(yield* select("1")).toEqual({ selected: ["1"] });
    const afterSelect = commands.length;
    yield* Effect.flip(select("Three"));
    yield* Effect.flip(select("One", "Two"));
    expect(commands).toHaveLength(afterSelect);
    const click = invoke("click", { locator: "aria-ref=t3-1-e7" }, tabId);
    yield* click;
    expect(commands.at(-1)).toMatchObject({
      op: "point",
      id: 7,
      rev: 9,
      x: 12,
      v: 45,
      metadataOnly: true,
    });
    // An older worker must refuse modified clicks rather than running a plain click.
    const beforeMod = commands.length;
    expect(
      (yield* Effect.flip(
        invoke("click", { locator: "aria-ref=t3-1-e7", modifiers: ["Control"] }, tabId),
      ))._tag,
    ).toBe("PreviewAutomationUnsupportedClientError");
    expect(commands).toHaveLength(beforeMod);
    for (const action of [
      invoke("click", { x: 1, y: 1 }, tabId),
      invoke("click", { locator: "aria-ref=t3-1-e7", clickCount: 2 }, tabId),
      invoke("drag", { source: { x: 1, y: 1 }, target: { x: 2, y: 2 } }, tabId),
    ]) {
      expect((yield* Effect.flip(action)).message).toContain("Update Browser");
    }
    expect(commands.slice(beforeMod).every((command) => command.op === "inspect")).toBe(true);
    clickModifiers = true;
    yield* invoke("snapshot", {}, tabId);
    yield* invoke("click", { locator: "aria-ref=t3-2-e7", modifiers: ["Control"] }, tabId);
    expect(commands.at(-1)).toMatchObject({ op: "point", id: 7, ctrl: true, metadataOnly: true });
    expect(commands.at(-1)).not.toHaveProperty("shift");
    yield* invoke("click", { locator: "aria-ref=t3-2-e7", modifiers: ["Meta"] }, tabId);
    expect(commands.at(-1)).toMatchObject({ op: "point", id: 7, ctrl: true, metadataOnly: true });
    yield* invoke("click", { locator: "aria-ref=t3-2-e7", modifiers: ["Shift"] }, tabId);
    expect(commands.at(-1)).toMatchObject({ op: "point", id: 7, shift: true, metadataOnly: true });
    expect(commands.at(-1)).not.toHaveProperty("ctrl");
    yield* invoke("click", { locator: "aria-ref=t3-2-e7", modifiers: ["Meta", "Shift"] }, tabId);
    expect(commands.at(-1)).toMatchObject({
      op: "point",
      id: 7,
      ctrl: true,
      shift: true,
      metadataOnly: true,
    });
    expect(
      (yield* Effect.flip(
        invoke("click", { locator: "aria-ref=t3-2-e7", modifiers: ["Alt"] }, tabId),
      ))._tag,
    ).toBe("PreviewAutomationUnsupportedClientError");
    yield* invoke("type", { locator: "aria-ref=t3-2-e8", text: "hello", clear: true }, tabId);
    // Without this flag the worker takes a number field for one that only a person fills in.
    expect(commands.at(-1)).toMatchObject({
      op: "edit",
      id: 8,
      value: "hello",
      start: 5,
      end: 5,
      metadataOnly: true,
    });
    yield* invoke("press", { key: "Enter" }, tabId);
    expect(commands.at(-1)).toMatchObject({ op: "key", id: 8, key: "Enter", metadataOnly: true });
    // A rich text editor takes ordered keys and text, never a rewritten value.
    const typed = commands.length;
    const message = { locator: "aria-ref=t3-2-e13", text: "Dzień dobry", clear: true };
    yield* invoke("type", message, tabId);
    yield* invoke("press", { key: "B", modifiers: ["Meta"] }, tabId);
    yield* invoke("press", { key: "!" }, tabId);
    expect(commands.slice(typed)).toMatchObject([
      { op: "point", id: 13 },
      { op: "key", id: 13, key: "a", ctrl: true },
      { op: "key", id: 13, key: "Delete" },
      { op: "insert", id: 13, text: "Dzień dobry", paste: false },
      { op: "key", id: 13, key: "b", ctrl: true, shift: false },
      { op: "insert", id: 13, text: "!" },
    ]);
    // An older worker reports no size and keeps every tab at 1280 × 800.
    const phone = { mode: "freeform", width: 390, height: 844 };
    expect((yield* Effect.flip(invoke("resize", phone, tabId)))._tag).toBe(
      "PreviewAutomationUnsupportedClientError",
    );
    expect(commands.at(-1)?.op).toBe("inspect");
    size = [1280, 800, 2];
    expect(yield* invoke<PreviewAutomationResizeResult>("resize", phone, tabId)).toMatchObject({
      setting: { _tag: "freeform" },
      viewport: { width: 390, height: 844 },
    });
    expect(commands.at(-1)).toEqual({ op: "resize", width: 390, height: 844, metadataOnly: true });
    expect((yield* invoke("status", {}, tabId)).viewport).toEqual({ width: 390, height: 844 });
    yield* invoke("scroll", { deltaY: 10 }, tabId);
    expect(commands.at(-1)).toMatchObject({ op: "sync", metadataOnly: true });
    const params = {
      threadId,
      tabId,
      gecko: true,
      canOperate: true,
      maxWidth: 1280,
      maxHeight: 800,
      quality: 90,
    };
    const viewer = yield* browser.attachViewer(params);
    expect(yield* Queue.take(viewer.output)).toMatchObject({
      _tag: "control",
      renderer: "gecko-v1",
      loginScope: "thread",
    });
    // A watcher must learn about agent input immediately, without a new frame or a new grant.
    yield* invoke("scroll", { deltaY: 10 }, tabId);
    expect(yield* Queue.take(viewer.output)).toEqual({ _tag: "geckoRefresh" });
    const watch = yield* browser.attachViewer({ ...params, canOperate: false });
    const send = (id: number, command: unknown) => watch.input({ type: "gecko", id, command });
    yield* send(1, { op: "attach", thread: "another" });
    expect(commands.at(-1)).toEqual({ op: "attach", jxl: false, viewportOnly: true });
    yield* send(7, { op: "sync", scroll: false, rev: 9, y: 0, frame: 0, metadataOnly: true });
    expect(commands.at(-1)).toEqual({
      op: "sync",
      scroll: false,
      rev: 9,
      y: 0,
      frame: 0,
      viewportOnly: true,
    });
    const count = commands.length;
    yield* send(2, { op: "close" });
    yield* send(3, { op: "sync", scroll: true });
    yield* viewer.input({ type: "takeControl", private: true });
    yield* send(4, { op: "attach" });
    // Even a read queued before takeover must not run under the new private grant.
    yield* viewer.input({ type: "gecko", id: 6, receivedGeneration: 0, command: { op: "attach" } });
    yield* Effect.flip(invoke("snapshot", {}, tabId));
    yield* Effect.flip(select("Two"));
    yield* Effect.flip(click);
    expect(commands).toHaveLength(count);
    yield* viewer.input({
      type: "gecko",
      id: 5,
      command: { op: "profile", scope: "shared", thread: "another" },
    });
    expect(commands.at(-1)).toEqual({ op: "profile", scope: "shared" });
    yield* viewer.input({ type: "releaseControl" });
    yield* Effect.flip(select("Two"));
    yield* Effect.flip(click);
    // A lost write may already have taken effect. Recovery only observes the existing tab.
    const start = commands.length;
    loseReply = true;
    yield* Effect.flip(invoke("navigate", { url }, tabId));
    yield* Effect.flip(invoke("navigate", { url }, tabId));
    yield* invoke("status", {}, tabId);
    expect(commands.slice(start).map((c) => c.op)).toEqual(["go", "bind", "inspect"]);
    expect(commands[start + 1]).toEqual(commands[0]);
    loseReply = true;
    yield* Effect.flip(invoke("status", {}, tabId));
    yield* send(8, { op: "attach", metadataOnly: true });
    expect(commands.at(-1)).toEqual({ op: "attach", jxl: false, viewportOnly: true });
    loseReply = true;
    yield* Effect.flip(invoke("status", {}, tabId));
    yield* invoke("close", {}, tabId);
    expect(commands.at(-2)).toEqual(commands[0]);
    expect(commands.at(-1)).toEqual({ op: "close" });
    expect((yield* manager.list({ threadId })).sessions).toHaveLength(0);
    const manual = yield* manager.open({ threadId, runtime: "server", url });
    const owner = yield* browser.attachViewer({ ...params, tabId: manual.tabId });
    expect(yield* Queue.take(owner.output)).toMatchObject({ controller: "you" });
    yield* manager.close({ threadId, tabId: manual.tabId });
    expect(commands.slice(-3).map((c) => c.op)).toEqual(["bind", "go", "close"]);
    expect(commands.at(-2)?.metadataOnly).toBe(true);
    loseReply = true;
    yield* Effect.flip(invoke("open", { url, reuseExistingTab: false }));
    const recovered = yield* invoke("status");
    expect(commands.slice(-4).map((c) => c.op)).toEqual(["bind", "go", "bind", "inspect"]);
    expect(commands.at(-2)).toEqual(commands.at(-4));
    expect(recovered.tabId).toBe(commands.at(-2)?.tab);
    yield* invoke("close", {}, recovered.tabId!);
  }).pipe(Effect.provide(liveThreadsLayer), Effect.provide(NodeCrypto.layer)),
);

// Catches interleaved chunks, unpaced delivery, or ownership changes blocked behind a large reply.
it.effect("paces Gecko replies per ACK while allowing control events through", () =>
  Effect.gen(function* () {
    const output = yield* Queue.make<never>();
    const sent: (Uint8Array | string)[] = [];
    const inputs: unknown[] = [];
    const transfer = makeGeckoTransfer(
      {
        output,
        geckoGeneration: () => 3,
        input: (m) =>
          Effect.sync(() => {
            inputs.push(m);
          }),
        setPaused: () => Effect.void,
        setFrameCap: () => Effect.void,
      },
      true,
      (data) =>
        Effect.sync(() => {
          sent.push(data);
        }),
      Effect.die("unexpected disconnect"),
    );
    const submit = (id: number) =>
      transfer.receive({ type: "gecko", id, command: { op: "attach" } }, 64);
    yield* submit(1);
    yield* submit(2);
    yield* Effect.yieldNow;
    const data = Buffer.alloc(512 * 1024 + 15, 42);
    yield* transfer.send({ _tag: "gecko", id: 1, data, valid: () => true });
    expect(sent[0]).toBe(JSON.stringify({ type: "gecko", id: 1, bytes: data.length }));
    expect(sent[1]?.length).toBe(512 * 1024);
    yield* Effect.yieldNow;
    expect(inputs.at(-1)).toMatchObject({ id: 2, receivedGeneration: 3 });
    let current = true;
    yield* transfer.send({ _tag: "gecko", id: 2, data, valid: () => current });
    yield* submit(3);
    expect(sent.length).toBe(2);
    yield* transfer.receive({ type: "releaseControl" }, 24);
    yield* Effect.yieldNow;
    expect(inputs).toMatchObject([{ id: 1 }, { id: 2 }, { type: "releaseControl" }]);
    yield* transfer.receive({ type: "ack" }, 14);
    expect(sent[2]?.length).toBe(15);
    expect(inputs).toHaveLength(3);
    yield* transfer.receive({ type: "ack" }, 14);
    expect(sent[3]).toBe(JSON.stringify({ type: "gecko", id: 2, bytes: data.length }));
    expect(sent[4]?.length).toBe(512 * 1024);
    current = false;
    yield* transfer.receive({ type: "ack" }, 14);
    expect(sent.at(-1)).toBe(JSON.stringify({ type: "gecko", id: 2, error: "expired" }));
    yield* Effect.yieldNow;
    expect(inputs.at(-1)).toMatchObject({ id: 3 });
    yield* transfer.send({ _tag: "gecko", id: 3, data, valid: () => false });
    expect(sent.at(-1)).toBe(JSON.stringify({ type: "gecko", id: 3, error: "expired" }));
    yield* submit(4);
    yield* transfer.send({ _tag: "gecko", id: 4, data, valid: () => true });
    expect(sent.at(-1)?.length).toBe(512 * 1024);
  }),
);
