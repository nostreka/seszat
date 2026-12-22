// oxlint-disable effecttsgo/node-builtin-import -- Exercise the real private socket and descriptors.
import { mkdir, mkdtemp, readFile, rm, stat } from "node:fs/promises";
import { createServer } from "node:net";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { browserService } from "./PreviewBrowserHost.ts";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { expect, it } from "@effect/vitest";
import {
  EnvironmentId,
  RunId,
  ThreadId,
  type PreviewAutomationOperation,
  type PreviewAutomationStatus,
  type PreviewAutomationSnapshot,
  type OrchestrationV2DomainEvent,
} from "@seszat/contracts";
import { Effect, Fiber, Queue, Stream } from "effect";
import * as TestClock from "effect/testing/TestClock";
import { liveThreadsLayer, liveThreadShell } from "../mcp/McpToolAccess.testkit.ts";
import * as Broker from "../mcp/PreviewAutomationBroker.ts";
import { ThreadManagementService } from "../orchestration-v2/ThreadManagementService.ts";
import * as Manager from "./Manager.ts";
import { makeBrowserService } from "./BrowserService.ts";
import { geckoFeatures } from "./GeckoAutomation.ts";
import { ServerBrowserTabNotFoundError, switchBrowser } from "./ServerBrowser.ts";

const environmentId = EnvironmentId.make("environment");
const parent = ThreadId.make("parent");
const child = ThreadId.make("child");
const url = "https://example.test/shop?cart=1#items";
const tabId = crypto.randomUUID();
const firstRun = RunId.make("first");
const nextRun = RunId.make("second");
type Wire = {
  op: string;
  id: string;
  thread: string;
  run: string | null;
  tab?: string;
  command?: { op: string };
};
const fixture = Effect.gen(function* () {
  const dir = yield* Effect.acquireRelease(
    Effect.promise(() => mkdtemp("/tmp/sb-")),
    (d) => Effect.promise(() => rm(d, { recursive: true, force: true })),
  );
  const path = dir + "/agent.sock";
  const commands: Wire[] = [];
  const record = {
    tab: tabId,
    browser: "browser",
    worker: "worker",
    peer: "operator",
    thread: child,
    environment: environmentId,
    partition: "partition",
    controller: "executor",
    owner: null,
    private: false,
    generation: 2,
    state: "live",
    origin: "https://example.test" as string | null,
    title: "Example" as string | null,
  };
  const state = {
    online: true,
    live: false,
    lose: false,
    refuse: false,
    hold: false,
    protocol: 1,
    run: firstRun,
    owner: null as string | null,
  };
  const held = Promise.withResolvers<void>();
  const release = Promise.withResolvers<void>();
  const cancelled = Promise.withResolvers<void>();
  const server = createServer((socket) => {
    let line = "";
    socket.setEncoding("utf8").on("data", (chunk) => {
      line += chunk;
      while (line.includes("\n")) {
        const end = line.indexOf("\n");
        const q = JSON.parse(line.slice(0, end)) as Wire;
        line = line.slice(end + 1);
        commands.push(q);
        const reply = (payload: object) => {
          const meta = Buffer.from(JSON.stringify({ id: q.id, ...payload }));
          const image =
            q.command?.op === "snapshot"
              ? Buffer.from("89504e470d0a1a0a0000000d494844520000050000000320", "hex")
              : Buffer.alloc(0);
          const header = Buffer.alloc(8);
          header.writeUInt32BE(4 + meta.length + image.length);
          header.writeUInt32BE(meta.length, 4);
          socket.write(header.subarray(0, 2));
          socket.write(Buffer.concat([header.subarray(2), meta, image]));
        };
        if (q.op === "hello") reply({ protocol: state.protocol });
        else if (q.op === "run") {
          reply({});
          if (q.run === null) cancelled.resolve();
        } else if (q.op === "catalog")
          reply({
            online: state.online ? ["browser"] : [],
            tabs: state.live && state.online ? [record] : [],
          });
        else if (q.op === "close") {
          state.live = false;
          reply({ closed: true, tab: tabId });
        } else if (q.op === "outcome") reply({ disposition: "completed" });
        else if (q.op === "open" || q.op === "command") {
          if (state.refuse) {
            reply({ refused: "revoked" });
            continue;
          }
          state.live = true;
          if (state.lose) {
            state.lose = false;
            socket.destroy();
            return;
          }
          const respond = () =>
            reply({
              record,
              url: record.origin ? url : undefined,
              rev: 4,
              title: record.title,
              text: "Contents",
              y: 0,
              controls: [{ id: 7, name: "Go", x: 10, v: 20 }],
            });
          if (state.hold) {
            state.hold = false;
            held.resolve();
            void release.promise.then(respond);
          } else respond();
        } else reply({ refused: "unsupported" });
      }
    });
  });
  yield* Effect.acquireRelease(
    Effect.promise(
      () =>
        new Promise<void>((resolve, reject) => server.once("error", reject).listen(path, resolve)),
    ),
    () =>
      Effect.sync(() => {
        server.close();
      }),
  );
  const events = yield* Queue.make<OrchestrationV2DomainEvent>();
  const threads = yield* ThreadManagementService;
  const shell = (id: ThreadId) => {
    const shell = liveThreadShell(id, { activeRunId: state.run });
    return {
      ...shell,
      ownerSubject: state.owner,
      ...(id === child
        ? {
            lineage: {
              rootThreadId: parent,
              parentThreadId: parent,
              relationshipToParent: "subagent" as const,
            },
          }
        : {}),
    };
  };
  const start = Effect.gen(function* () {
    const broker = yield* Broker.make;
    const manager = yield* Manager.make;
    const browser = yield* makeBrowserService(environmentId, path, dir).pipe(
      Effect.provideService(Broker.PreviewAutomationBroker, broker),
      Effect.provideService(Manager.PreviewManager, manager),
      Effect.provideService(ThreadManagementService, {
        ...threads,
        getThreadShell: (id) => Effect.sync(() => shell(id)),
        streamDomainEvents: Stream.fromQueue(events),
      }),
    );
    const call = <A = PreviewAutomationStatus>(
      operation: PreviewAutomationOperation,
      input: unknown = {},
      tab?: string,
      threadId = child,
      runId = state.run,
    ) =>
      broker.invoke<A>({
        scope: {
          environmentId,
          thread: {
            threadId,
            providerSessionId: "ps-" + threadId,
            providerInstanceId: shell(threadId).providerInstanceId,
            subagent: threadId === child,
            previewExecutor: { id: runId, runId, isCurrent: Effect.succeed(true) },
          },
          client: undefined,
          issuedAt: 1,
          requestNamespace: "test",
          capabilities: new Set(["preview"] as const),
        },
        sharedThreadId: parent,
        operation,
        input,
        ...(tab ? { tabId: tab } : {}),
      });
    return { call, browser, manager };
  });
  return { start, state, record, commands, events, held, release, cancelled, dir };
});

// Catches an unpaired host losing Chromium, an offline Browser falling back to it, and a switch that needs a restart.
it.effect("uses Chromium until Browser is paired and again after it is turned off", () =>
  Effect.gen(function* () {
    const { dir } = yield* fixture;
    const { configured, socket } = yield* browserService(dir);
    expect(socket).toBe(dir + "/browser/agent.sock");
    let paired = yield* configured;
    const running: string[] = [];
    yield* switchBrowser(
      Effect.sync(() => paired),
      (browser) =>
        Effect.acquireRelease(
          Effect.sync(() => {
            running.push(browser ? "browser" : "chromium");
            return {
              ...geckoFeatures,
              attachViewer: (input: { threadId: string; tabId: string }) =>
                Effect.fail(new ServerBrowserTabNotFoundError(input)),
            };
          }),
          () => Effect.sync(() => running.pop()),
        ),
    );
    const check = Effect.gen(function* () {
      paired = yield* configured;
      yield* TestClock.adjust("1 second");
    });
    yield* check;
    expect(running).toEqual(["chromium"]);
    // Paired, with nothing listening on the socket.
    yield* Effect.promise(() => mkdir(dir + "/browser", { mode: 0o700 }));
    yield* check;
    expect(running).toEqual(["browser"]);
    yield* check;
    expect(running).toEqual(["browser"]);
    yield* Effect.promise(() => rm(dir + "/browser", { recursive: true }));
    yield* check;
    expect(running).toEqual(["chromium"]);
  }).pipe(
    Effect.provide(liveThreadsLayer),
    Effect.provide(NodeServices.layer),
    Effect.provide(NodeCrypto.layer),
  ),
);

// Catches group-based authority, stale run input, private reads and accidental frame relay.
it.effect(
  "projects a child tab under its parent but fences every action to the active child run",
  () =>
    Effect.gen(function* () {
      const { start, state, commands, record, events, held, release, cancelled, dir } =
        yield* fixture;
      const { call, manager, browser } = yield* start;
      state.owner = "different-person";
      yield* Effect.flip(call("open", { url }));
      state.owner = null;
      expect(commands).toHaveLength(0);
      record.state = "opening";
      record.origin = null;
      record.title = null;
      const opening = yield* call("open");
      expect(opening).toMatchObject({ tabId, loading: true, url: null });
      expect(commands.at(-1)).not.toHaveProperty("url");
      expect((yield* manager.list({ threadId: parent })).sessions).toMatchObject([
        { tabId, remoteBrowserState: "opening", navStatus: { _tag: "Idle" } },
      ]);
      record.state = "live";
      record.origin = "https://example.test";
      record.title = "Example";
      const opened = yield* call("status", {}, tabId);
      expect(opened.tabId).toBe(tabId);
      expect(commands.slice(0, 4).map((q) => q.op)).toEqual(["hello", "run", "catalog", "open"]);
      expect(commands.at(-1)).toMatchObject({
        environment: environmentId,
        thread: child,
        run: firstRun,
      });
      expect((yield* manager.list({ threadId: parent })).sessions).toMatchObject([
        {
          tabId,
          remoteBrowser: {
            thread: child,
            tab: tabId,
            peer: "operator",
            worker: "worker",
            browser: "browser",
          },
          remoteController: "executor",
          remoteBrowserState: "live",
          navStatus: { url: "https://example.test" },
        },
      ]);
      const saved = yield* Effect.promise(() => readFile(dir + "/tabs.json", "utf8"));
      expect(JSON.parse(saved)).toEqual({
        environment: environmentId,
        tabs: [
          { thread: child, tab: tabId, peer: "operator", worker: "worker", browser: "browser" },
        ],
      });
      expect((yield* Effect.promise(() => stat(dir + "/tabs.json"))).mode & 0o777).toBe(0o600);
      expect((yield* call("status", {}, undefined, parent)).tabs).toEqual([]);
      yield* Effect.flip(call("snapshot", {}, tabId, parent));
      yield* Effect.flip(
        browser.attachViewer({
          threadId: parent,
          tabId,
          canOperate: true,
          gecko: true,
          maxWidth: 1280,
          maxHeight: 800,
          quality: 90,
        }),
      );
      const snapshot = yield* call<PreviewAutomationSnapshot>("snapshot", {}, tabId);
      expect(snapshot.visibleText).toBe("Contents");
      expect(snapshot.screenshot).not.toHaveProperty("data");
      expect(commands.at(-1)).toMatchObject({
        op: "command",
        thread: child,
        browser: "browser",
        worker: "worker",
        tab: tabId,
        generation: 2,
        command: { op: "inspect" },
      });
      const image = yield* call<PreviewAutomationSnapshot>(
        "snapshot",
        { pixelsRequired: true },
        tabId,
      );
      expect(image.screenshot.width).toBe(1280);
      expect(commands.filter((c) => c.command).map((c) => c.command?.op)).toEqual([
        "inspect", // status after the blank tab became live
        "inspect", // metadata-only snapshot
        "snapshot",
      ]);
      const locator = "aria-ref=" + String(image.accessibilityTree).match(/ref=([^\]]+)/)?.[1];
      yield* call("click", { locator }, tabId);
      expect(commands.at(-1)?.command).toMatchObject({ op: "point", id: 7, metadataOnly: true });
      state.hold = true;
      const inFlight = yield* Effect.flip(call("snapshot", {}, tabId)).pipe(Effect.forkScoped);
      yield* Effect.promise(() => held.promise);
      const queued = yield* Effect.flip(call("navigate", { url }, tabId)).pipe(Effect.forkScoped);
      yield* Effect.yieldNow;
      state.run = nextRun;
      yield* Queue.offer(events, {
        threadId: child,
        type: "run.updated",
        payload: { id: firstRun, status: "completed" },
      } as OrchestrationV2DomainEvent);
      yield* Effect.promise(() => cancelled.promise);
      release.resolve();
      yield* Fiber.join(inFlight);
      yield* Fiber.join(queued);
      expect(commands.some((q) => q.command?.op === "go")).toBe(false);
      yield* Effect.flip(call("click", { locator }, tabId, child, firstRun));
      yield* Effect.flip(call("click", { locator }, tabId));
      expect(commands.filter((q) => q.op === "run" && q.thread === child)).toMatchObject([
        { run: firstRun },
        { run: null, previousRun: firstRun },
        { run: nextRun },
      ]);
      expect(commands.filter((q) => q.command?.op === "point")).toHaveLength(1);
      record.generation++;
      record.controller = "owner";
      record.private = true;
      expect(yield* call("status", {}, tabId)).toMatchObject({
        url: null,
        title: null,
        control: { ownedByCaller: false, owner: "human" },
      });
      yield* Effect.flip(call("snapshot", {}, tabId));
      yield* Effect.flip(call("close", {}, tabId));
      expect(commands.at(-1)?.op).toBe("catalog");
      record.generation++;
      record.controller = "executor";
      record.private = false;
      yield* call("status", {}, tabId);
      yield* call("close", {}, tabId);
      expect(commands.at(-1)).toMatchObject({
        op: "close",
        run: nextRun,
        thread: child,
        browser: "browser",
        worker: "worker",
        generation: 4,
        tab: tabId,
      });
      expect((yield* manager.list({ threadId: parent })).sessions).toEqual([]);
    }).pipe(Effect.provide(liveThreadsLayer), Effect.provide(NodeCrypto.layer)),
);

// Catches replay on a lost acknowledgment and rebinding to a different worker after a restart.
it.effect(
  "recovers by request id and catalog, retaining offline descriptors and expiring replacements",
  () =>
    Effect.gen(function* () {
      const { start, state, record, commands } = yield* fixture;
      yield* Effect.scoped(
        Effect.gen(function* () {
          const { call } = yield* start;
          state.protocol = 2;
          yield* Effect.flip(call("open", { url }));
          expect(commands.map((q) => q.op)).toEqual(["hello"]);
          state.protocol = 1;
          state.lose = true;
          yield* Effect.flip(call("open", { url }));
          expect(commands.slice(-5).map((q) => q.op)).toEqual([
            "open",
            "hello",
            "run",
            "outcome",
            "catalog",
          ]);
          expect(commands.at(-2)).toMatchObject({ ref: commands.at(-5)?.id });
          expect(commands.at(-5)).toMatchObject({ op: "open", url, thread: child, run: firstRun });
          expect((yield* call("status")).tabId).toBe(tabId);
          state.lose = true;
          yield* Effect.flip(call("navigate", { url }, tabId));
          expect(commands.filter((q) => q.op === "open")).toHaveLength(1);
          expect(commands.filter((q) => q.command?.op === "go")).toHaveLength(1);
        }),
      );
      state.online = false;
      const { call, manager } = yield* start;
      yield* Effect.flip(call("status", {}, tabId));
      expect((yield* manager.list({ threadId: parent })).sessions).toMatchObject([
        { tabId, remoteBrowserState: "offline", navStatus: { _tag: "Idle" } },
      ]);
      state.online = true;
      expect((yield* call("status", {}, tabId)).url).toBe(url);
      state.refuse = true;
      expect((yield* Effect.flip(call("snapshot", {}, tabId))).message).toContain("revoked");
      expect((yield* manager.list({ threadId: parent })).sessions).toMatchObject([
        { tabId, remoteBrowserState: "offline", navStatus: { _tag: "Idle" } },
      ]);
      state.refuse = false;
      record.worker = "another";
      yield* Effect.flip(call("navigate", { url }, tabId));
      expect(commands.at(-1)?.op).toBe("catalog");
      expect((yield* manager.list({ threadId: parent })).sessions).toMatchObject([
        { tabId, remoteBrowserState: "expired" },
      ]);
    }).pipe(Effect.provide(liveThreadsLayer), Effect.provide(NodeCrypto.layer)),
);
