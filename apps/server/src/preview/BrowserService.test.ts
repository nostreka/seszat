// oxlint-disable effecttsgo/node-builtin-import -- Exercise the real private socket and descriptors.
import { mkdir, mkdtemp, readFile, rm, stat, symlink, writeFile } from "node:fs/promises";
import { createConnection, createServer } from "node:net";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { expect, it } from "@effect/vitest";
import {
  EnvironmentId,
  RunId,
  RuntimeRequestId,
  TurnItemId,
  ThreadId,
  type OrchestrationV2ServerCommand,
  type PreviewAutomationOperation,
  type PreviewAutomationStatus,
  type PreviewAutomationSnapshot,
  type OrchestrationV2DomainEvent,
} from "@seszat/contracts";
import { Context, Effect, Fiber, Layer, Queue, Stream } from "effect";
import * as TestClock from "effect/testing/TestClock";
import { layerTest } from "../config.ts";
import { ServerEnvironment } from "../environment/ServerEnvironment.ts";
import {
  idleThreadProjection,
  liveThreadsLayer,
  liveThreadShell,
} from "../mcp/McpToolAccess.testkit.ts";
import * as Broker from "../mcp/PreviewAutomationBroker.ts";
import { OrchestratorProjectionError } from "../orchestration-v2/Orchestrator.ts";
import { ThreadManagementService } from "../orchestration-v2/ThreadManagementService.ts";
import * as Manager from "./Manager.ts";
import { makeBrowserService } from "./BrowserService.ts";
import { browserOrigin } from "./BrowserCatalog.ts";
import * as DesktopBrowserChannel from "./DesktopBrowserChannel.ts";
import * as PreviewAgentActivity from "./PreviewAgentActivity.ts";
import { PreviewBrowser } from "./PreviewBrowser.ts";
import * as PreviewTunnel from "./PreviewTunnel.ts";
import { layer, ServerBrowser, ServerBrowserContextsProvider } from "./ServerBrowser.ts";
import * as ServerSettings from "../serverSettings.ts";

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
  url?: string;
  dev?: { socket: string; port: number; path: string };
  command?: { op: string; includeDownloads?: boolean; offset?: number };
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
    owner: null as string | null,
    private: false,
    opener: null as string | null,
    replaces: undefined as typeof tabId | undefined,
    returned: undefined as string | undefined,
    personal: undefined as boolean | undefined,
    generation: 2,
    state: "live",
    origin: "https://example.test" as string | null,
    title: "Example" as string | null,
  };
  const state = {
    closes: false,
    online: true,
    closed: [] as string[],
    otherTabs: [] as (typeof record)[],
    live: false,
    lose: false,
    refuse: false,
    hold: false,
    hit: { id: 8 } as { id?: number; blocked?: boolean },
    dragRefusal: undefined as string | undefined,
    moved: false,
    size: [1280, 800, 2],
    shape: 3,
    omitShape: false,
    rev: 4,
    y: 0,
    protocol: 1,
    devServers: undefined as boolean | undefined,
    devOrigin: `http://nostreka-${crypto.randomUUID()}.localhost:43210` as string,
    keptFields: undefined as boolean | undefined,
    kept: "kept-id" as string | null,
    keepRefusal: undefined as string | undefined,
    unusedRefusal: undefined as string | undefined,
    shellReads: 0,
    failPage: undefined as "move" | "lookup" | "dismiss" | "return" | undefined,
    run: firstRun,
    owner: null as string | null,
    // What happened to a thread. A deleted one is null.
    threads: {} as Partial<Record<ThreadId, object | null>>,
    downloads: undefined as unknown,
    dialog: undefined as object | undefined,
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
              : q.command?.op === "download"
                ? Buffer.from(q.command.offset === 0 ? "PK" : "ZIP")
                : Buffer.alloc(0);
          const header = Buffer.alloc(8);
          header.writeUInt32BE(4 + meta.length + image.length);
          header.writeUInt32BE(meta.length, 4);
          socket.write(header.subarray(0, 2));
          socket.write(Buffer.concat([header.subarray(2), meta, image]));
        };
        if (q.op === "hello")
          reply({
            protocol: state.protocol,
            ...(state.devServers !== undefined ? { devServers: state.devServers } : {}),
            keptFields: state.keptFields,
          });
        else if (q.op === "run") {
          reply({});
          if (q.run === null) cancelled.resolve();
        } else if (q.op === "catalog")
          reply({
            online: state.online ? ["browser"] : [],
            closed: state.closed,
            tabs: state.online ? [...(state.live ? [record] : []), ...state.otherTabs] : [],
          });
        else if (q.op === "closeUnused" && state.unusedRefusal)
          reply({ refused: state.unusedRefusal });
        else if (q.op === "close" || q.op === "closeUnused") {
          state.live = false;
          reply({ closed: true, tab: tabId });
        } else if (q.op === "outcome") reply({ disposition: "completed" });
        else if (q.op === "open" || q.op === "command") {
          if (state.refuse) {
            reply({ refused: "revoked" });
            continue;
          }
          if (q.command?.op === "keep" && state.keepRefusal) {
            reply({ refused: state.keepRefusal });
            continue;
          }
          if (state.closes && q.command?.op === "point") {
            state.closed = [record.tab];
            state.live = false;
            reply({ refused: "expired", outcome: "unknown" });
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
              record: state.otherTabs.find((t) => t.tab === q.tab) ?? record,
              ...(q.command?.op === "keep" && {
                kept: state.kept,
                origin: "https://login.example.test/account#secret",
              }),
              canvasInput: true,
              clickModifiers: true,
              shape: state.omitShape ? undefined : state.shape,
              size: state.size,
              hit: q.command?.op === "hover" ? state.hit : undefined,
              refused: q.command?.op === "mouseDrag" ? state.dragRefusal : undefined,
              downloads: q.command?.includeDownloads ? state.downloads : undefined,
              url: record.origin
                ? record.origin.startsWith("http://nostreka-")
                  ? `${record.origin}${q.dev?.path ?? "/"}`
                  : url
                : undefined,
              rev: state.rev,
              title: record.title,
              text: "Contents",
              y: state.moved && q.command?.op === "hover" ? 5 : state.y,
              outcome:
                q.command?.op === "mouseDrag" && state.dragRefusal === "htmlDrag"
                  ? "unknown"
                  : undefined,
              controls: [{ id: 7, name: "Go", x: 10, v: 20 }],
              dialog: state.dialog,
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
  const sockets = new Set<ReturnType<typeof createConnection>>();
  server.on("connection", (socket) => {
    sockets.add(socket);
    socket.once("close", () => sockets.delete(socket));
  });
  const dropAgentSocket = () => {
    for (const s of sockets) s.destroy();
    sockets.clear();
  };
  yield* Effect.acquireRelease(
    Effect.promise(
      () =>
        new Promise<void>((resolve, reject) => server.once("error", reject).listen(path, resolve)),
    ),
    () =>
      Effect.sync(() => {
        dropAgentSocket();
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
  // Like the server's pending question, this record survives a Browser service restart.
  let pendingAsk:
    | Extract<OrchestrationV2ServerCommand, { type: "page_request.record" }>
    | undefined;
  const startWith = Effect.fnUntraced(function* <E, R>(
    build: Effect.Effect<ServerBrowser["Service"], E, R>,
  ) {
    const broker = yield* Broker.make;
    const manager = yield* Manager.make;
    const tunnelServices = yield* Layer.build(
      PreviewTunnel.layer.pipe(Layer.provideMerge(ServerSettings.layerTest())),
    );
    const settings = Context.get(tunnelServices, ServerSettings.ServerSettingsService);
    const tunnel = Context.get(tunnelServices, PreviewTunnel.PreviewTunnel);
    const dispatched: OrchestrationV2ServerCommand[] = [];
    const browser = yield* build.pipe(
      Effect.provideService(Broker.PreviewAutomationBroker, broker),
      Effect.provideService(Manager.PreviewManager, manager),
      Effect.provideService(PreviewTunnel.PreviewTunnel, tunnel),
      Effect.provideService(ThreadManagementService, {
        ...threads,
        dispatch: (command) =>
          (state.failPage === "return" && command.type === "page_request.return") ||
          (state.failPage === "move" && command.type === "page_request.move") ||
          (state.failPage === "dismiss" && command.type === "thread.user-input.dismiss")
            ? Effect.fail(new OrchestratorProjectionError({ threadId: child }))
            : Effect.sync(() => {
                dispatched.push(command);
                if (command.type === "page_request.record") pendingAsk = command;
                if (command.type === "page_request.return")
                  state.threads[command.threadId] = { pendingRuntimeRequest: null };
                return { sequence: dispatched.length, storedEvents: [] };
              }),
        getThreadRecords: (id) => {
          if (state.failPage === "lookup")
            return Effect.fail(new OrchestratorProjectionError({ threadId: id }));
          const projection = idleThreadProjection(shell(id));
          const ask = pendingAsk;
          if (!ask) return Effect.succeed(projection);
          const move = dispatched.findLast((command) => command.type === "page_request.move");
          const item = {
            type: "user_input_request" as const,
            id: TurnItemId.make("question"),
            threadId: id,
            requestId: RuntimeRequestId.make("request"),
            questions: [],
            page: move
              ? { ...ask.page, tabId: move.remoteBrowser.tab, remoteBrowser: move.remoteBrowser }
              : ask.page,
            runId: ask.runId,
            nodeId: null,
            providerTurnId: null,
            providerThreadId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 1,
            title: null,
            status: "waiting" as const,
            startedAt: null,
            completedAt: null,
            updatedAt: projection.updatedAt,
          };
          return Effect.succeed({ ...projection, turnItems: [item] });
        },
        getThreadShell: (id) =>
          Effect.sync(() => {
            state.shellReads++;
            return state.threads[id] === null ? null : { ...shell(id), ...state.threads[id] };
          }),
        streamDomainEvents: Stream.fromQueue(events),
      }),
    );
    const call = <A = PreviewAutomationStatus>(
      operation: PreviewAutomationOperation,
      input: unknown = {},
      tab?: string,
      threadId = child,
      runId = state.run,
      loopbackInput?: unknown,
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
        loopbackInput,
        ...(tab ? { tabId: tab } : {}),
      });
    return { call, browser, manager, broker, dispatched, settings, tunnel };
  });
  const start = startWith(makeBrowserService(environmentId, path, dir));
  return {
    start,
    startWith,
    state,
    record,
    commands,
    events,
    held,
    release,
    cancelled,
    dir,
    path,
    dropAgentSocket,
  };
});

// Catches an unpaired host losing Chromium, pairing that discards open pages, a dead browser serving
// after a failed switch, an outage falling back to Chromium, Chromium adopting Browser's tabs, and a
// paired host with no Chromium for development servers.
it.effect("switches between Chromium and Browser without losing or mixing tabs", () =>
  Effect.gen(function* () {
    const { startWith, state, dir } = yield* fixture;
    const marker = dir + "/userdata/browser";
    const opened: string[] = [];
    const { call, browser, manager, broker } = yield* startWith(
      Layer.build(layer).pipe(
        Effect.map((services) => Context.get(services, ServerBrowser)),
        Effect.provide(
          Layer.mergeAll(DesktopBrowserChannel.layer, PreviewAgentActivity.layer).pipe(
            Layer.provideMerge(layerTest(dir, dir)),
          ),
        ),
        Effect.provideService(PreviewBrowser, {
          executable: Effect.die("unused"),
          installed: Effect.succeedNone,
        }),
        Effect.provideService(ServerEnvironment, {
          getEnvironmentId: Effect.succeed(environmentId),
          getDescriptor: Effect.die("unused"),
        }),
        Effect.provideService(ServerBrowserContextsProvider, {
          presentAsChrome: () => Promise.resolve(),
          create: () => ({
            contextFor: (profile) => {
              opened.push(profile);
              return Promise.reject(new Error("No Chromium in this test."));
            },
            scratchPage: () => Promise.reject(new Error("unused")),
            connectDesktopPage: () => Promise.reject(new Error("unused")),
            clearProfile: () => Promise.resolve(),
            close: () => Promise.resolve(),
          }),
        }),
      ),
    );
    // Directory checks are real I/O, so let them settle between clock steps.
    const checks = Effect.fnUntraced(function* (done: Effect.Effect<boolean>) {
      for (let i = 0; i < 200 && !(yield* done); i++) {
        yield* TestClock.adjust("1 second");
        yield* Effect.promise(() => new Promise((resolve) => setTimeout(resolve, 5)));
      }
      expect(yield* done).toBe(true);
    });
    const severalChecks = Effect.suspend(() => {
      let left = 10;
      return checks(Effect.sync(() => left-- <= 0));
    });
    const view = (threadId: ThreadId, tab: string) =>
      Effect.flip(
        browser.attachViewer({
          threadId,
          tabId: tab,
          canOperate: true,
          maxWidth: 1280,
          maxHeight: 800,
          quality: 90,
        }),
      );

    yield* severalChecks;
    expect(yield* call("status")).toMatchObject({ available: true, tabId: null });
    const page = yield* manager.open({ threadId: parent, runtime: "server", url });
    yield* checks(Effect.sync(() => opened.length > 0));
    opened.length = 0;

    // Paired with a page open and a catalog that cannot be read.
    yield* Effect.promise(async () => {
      await mkdir(marker, { mode: 0o700 });
      await writeFile(marker + "/tabs.json", "{");
    });
    yield* severalChecks;
    expect(yield* broker.usesBrowserService).toBe(false);
    expect(yield* call("status")).toMatchObject({ available: true });
    expect((yield* manager.list({})).sessions).toMatchObject([{ tabId: page.tabId }]);

    // The page closes and the switch fails: neither browser may answer.
    yield* manager.close({ threadId: parent, tabId: page.tabId });
    yield* severalChecks;
    yield* Effect.flip(call("status"));
    yield* Effect.flip(browser.clearProfile("default"));
    expect((yield* view(parent, page.tabId))._tag).toBe("ServerBrowserTabNotFoundError");

    // Paired and offline, then online.
    yield* Effect.promise(() => rm(marker + "/tabs.json"));
    yield* checks(broker.usesBrowserService);
    expect((yield* Effect.flip(call("open", { url }))).message).toContain("offline");
    yield* Effect.promise(() => symlink(dir + "/agent.sock", marker + "/agent.sock"));
    expect((yield* call("open", { url })).tabId).toBe(tabId);
    state.online = false;
    yield* severalChecks;
    yield* Effect.flip(call("status", {}, tabId));
    expect(yield* broker.usesBrowserService).toBe(true);
    const [remote] = (yield* manager.list({})).sessions;
    expect(remote).toMatchObject({ tabId, remoteBrowserState: "offline" });
    yield* manager.open({ threadId: parent, runtime: "server", url });
    yield* severalChecks;
    expect(opened).toEqual([]);
    const dev = { url: "http://localhost:5173" };
    const failed = yield* Effect.flip(call("open", dev, undefined, child, state.run, dev));
    expect(failed.message).toContain("No Chromium in this test.");
    expect(opened).toEqual(["default"]);
    opened.length = 0;
    yield* manager.close({ threadId: parent });

    // Turned off.
    yield* Effect.promise(() => rm(marker, { recursive: true }));
    yield* checks(Effect.map(broker.usesBrowserService, (used) => !used));
    yield* severalChecks;
    expect((yield* manager.list({})).sessions).toEqual([]);
    expect(yield* call("status")).toMatchObject({ available: true, tabId: null });
    yield* manager.projectRemote({
      threadId: parent,
      remoteBrowser: remote!.remoteBrowser!,
      remoteBrowserState: "offline",
      navStatus: { _tag: "Success", url, title: "" },
    });
    yield* severalChecks;
    expect((yield* view(parent, tabId))._tag).toBe("ServerBrowserTabNotFoundError");
    expect(opened).toEqual([]);
  }).pipe(
    Effect.provide(liveThreadsLayer),
    Effect.provide(NodeServices.layer),
    Effect.provide(NodeCrypto.layer),
  ),
);

it.effect("uses Firefox viewport points and refuses blocked, stale and unsupported gestures", () =>
  Effect.gen(function* () {
    const { start, state, commands } = yield* fixture;
    const { call } = yield* start;
    yield* call("open", { url });
    const noSnapshot = Effect.fnUntraced(function* () {
      const before = commands.filter((q) => q.command).length;
      expect((yield* Effect.flip(call("click", { x: 7, y: 9 }))).message).toContain(
        "fresh snapshot",
      );
      expect(commands.filter((q) => q.command)).toHaveLength(before);
    });
    yield* noSnapshot();
    const snapshot = yield* call<PreviewAutomationSnapshot>("snapshot");
    expect(snapshot.viewport).toEqual({ width: 1280, height: 800 });
    expect(snapshot.screenshot).toEqual({ width: 2560, height: 1600 });
    const locator = "aria-ref=" + String(snapshot.accessibilityTree).match(/ref=([^\]]+)/)![1];
    const source = { x: 1279, y: 799 };
    const target = { x: 0, y: 0 };
    const pos = { x: 1279, v: 799, rev: 4, y: 0, shape: 3, metadataOnly: true };
    yield* call("click", source);
    yield* call("status", {}, tabId);
    yield* call("click", target);
    yield* call("click", { ...source, clickCount: 2, modifiers: ["Shift"] });
    expect(commands.slice(-2).map((q) => q.command)).toEqual([
      { op: "hover", ...pos },
      { op: "point", ...pos, id: 8, frame: 0, clickCount: 2, shift: true },
    ]);
    yield* call("drag", { source, target: locator });
    expect(commands.at(-1)?.command).toEqual({
      op: "mouseDrag",
      ...pos,
      id: 8,
      endX: 10,
      endY: 20,
      endId: 7,
    });
    yield* Effect.flip(call("drag", { source: locator, target }));
    for (const key of ["shape", "y", "rev"] as const) {
      yield* call("snapshot");
      state[key]++;
      yield* call("status", {}, tabId);
      yield* noSnapshot();
    }
    yield* call("snapshot");
    yield* call("scroll", { deltaY: 10 });
    yield* noSnapshot();
    yield* call("snapshot");
    state.size = [1024, 768, 2];
    yield* call("status", {}, tabId);
    yield* noSnapshot();
    state.size = [1280, 800, 2];
    yield* call("snapshot");
    yield* call("navigate", { url });
    yield* noSnapshot();
    for (const point of [
      { x: 1280, y: 20 },
      { x: 0, y: -1 },
    ]) {
      yield* call("snapshot");
      expect((yield* Effect.flip(call("drag", { source, target: point }))).message).toContain(
        "1280 × 800",
      );
    }
    yield* call("snapshot");
    state.hit = { blocked: true };
    expect((yield* Effect.flip(call("click", source))).message).toContain("protected");
    expect(commands.at(-1)?.command?.op).toBe("hover");
    yield* noSnapshot();
    yield* call("snapshot");
    state.hit = { id: 8 };
    state.moved = true;
    yield* Effect.flip(call("click", source));
    expect(commands.at(-1)?.command?.op).toBe("hover");
    state.moved = false;
    yield* call("snapshot");
    state.dragRefusal = "request";
    expect((yield* Effect.flip(call("drag", { source, target }))).message).toContain(
      "Update Nostreka AI",
    );
    yield* call("snapshot");
    state.dragRefusal = "htmlDrag";
    const failure = yield* Effect.flip(call("drag", { source, target }));
    expect(failure.message).toContain("HTML drag");
    expect(failure.message).toContain("already");
    expect(failure.message).toContain("preview_snapshot");
  }).pipe(
    Effect.provide(liveThreadsLayer),
    Effect.provide(NodeServices.layer),
    Effect.provide(NodeCrypto.layer),
  ),
);

it.effect("a child cannot ask for its parent's Browser tab even in the same conversation", () =>
  Effect.gen(function* () {
    const { start, state, record, commands } = yield* fixture;
    state.keptFields = true;
    record.thread = parent;
    const { call, dispatched } = yield* start;
    yield* call("open", { url }, undefined, parent);
    yield* Effect.flip(call("requestTakeover", { instruction: "Sign in", kind: "code" }, tabId));
    expect(commands.some((q) => q.command?.op === "keep")).toBe(false);
    expect(dispatched).toEqual([]);
  }).pipe(Effect.provide(liveThreadsLayer), Effect.provide(NodeCrypto.layer)),
);

it.effect.each(["close", "closed", "expired"] as const)(
  "ends a page request only on deliberate closure (%s)",
  (outcome) =>
    Effect.gen(function* () {
      const { start, state } = yield* fixture;
      const { call, dispatched, manager } = yield* start;
      yield* call("open", { url });
      yield* call("requestTakeover", { instruction: "Sign in" });
      state.threads[child] = {
        pendingRuntimeRequest: { id: "request", kind: "user_input", userOnly: true },
      };
      if (outcome === "close") yield* call("close", {}, tabId);
      else {
        state.live = false;
        if (outcome === "closed") state.closed = [tabId];
        yield* manager.beforeList(parent);
      }
      const dismissals = dispatched.filter(
        (command) => command.type === "thread.user-input.dismiss",
      );
      if (outcome === "expired") expect(dismissals).toEqual([]);
      else expect(dismissals).toMatchObject([{ threadId: child, requestId: "request" }]);
    }).pipe(Effect.provide(liveThreadsLayer), Effect.provide(NodeCrypto.layer)),
);

it.effect.each(["reopened", "old worker", "forgotten", "chain"] as const)(
  "refreshes a page request before removing an expired row (%s)",
  (outcome) =>
    Effect.gen(function* () {
      const { start, state, record } = yield* fixture;
      const { call, dispatched, manager } = yield* start;
      yield* call("open", { url });
      yield* call("requestTakeover", { instruction: "Sign in", kind: "code" });
      state.threads[child] = {
        pendingRuntimeRequest: { id: "request", kind: "user_input", userOnly: true },
      };
      state.live = false;
      yield* manager.beforeList(parent);
      expect(dispatched).toHaveLength(1);
      state.live = outcome !== "forgotten";
      record.tab = crypto.randomUUID();
      record.worker = "new-worker";
      record.controller = "owner";
      record.private = true;
      if (outcome === "reopened") record.replaces = tabId;
      if (outcome === "chain") {
        // The newest tab precedes its predecessor in the catalog.
        record.replaces = crypto.randomUUID();
        state.otherTabs = [{ ...record, tab: record.replaces, replaces: tabId }];
      }
      yield* manager.close({ threadId: parent, tabId });
      if (outcome === "reopened" || outcome === "chain") {
        expect(dispatched.slice(1)).toMatchObject([
          {
            type: "page_request.move",
            threadId: child,
            requestId: "request",
            fromTabId: tabId,
            remoteBrowser: { tab: record.tab, worker: record.worker, thread: child },
          },
        ]);
        yield* manager.beforeList(parent);
        expect(dispatched).toHaveLength(2);
        // The intermediate tab has gone by the next refresh.
        record.replaces = record.tab;
        record.tab = crypto.randomUUID();
        state.otherTabs = [];
        yield* manager.beforeList(parent);
        expect(dispatched.slice(2)).toMatchObject([
          {
            type: "page_request.move",
            requestId: "request",
            fromTabId: record.replaces,
            remoteBrowser: { tab: record.tab },
          },
        ]);
      } else {
        expect(dispatched).toHaveLength(1);
      }
    }).pipe(Effect.provide(liveThreadsLayer), Effect.provide(NodeCrypto.layer)),
);

it.effect(
  "answers only a matching Browser return after moving a reopened page and retries on failure",
  () =>
    Effect.gen(function* () {
      const { start, state, record } = yield* fixture;
      const { call, dispatched, manager } = yield* start;
      yield* call("open", { url });
      yield* call("requestTakeover", { instruction: "Sign in" });
      state.threads[child] = {
        pendingRuntimeRequest: { id: "request", kind: "user_input", userOnly: true },
      };
      record.returned = "previous-request";
      state.otherTabs = [{ ...record, tab: crypto.randomUUID(), returned: "request" }];
      yield* manager.beforeList(parent);
      expect(dispatched).toHaveLength(1);
      state.otherTabs = [];
      record.controller = "owner";
      record.returned = "request";
      yield* manager.beforeList(parent);
      expect(dispatched).toHaveLength(1);
      record.controller = "executor";
      record.private = true;
      yield* manager.beforeList(parent);
      record.private = false;
      record.owner = "someone";
      yield* manager.beforeList(parent);
      expect(dispatched).toHaveLength(1);
      record.owner = null;
      record.replaces = tabId;
      record.tab = crypto.randomUUID();
      state.failPage = "return";
      yield* manager.beforeList(parent);
      expect(dispatched.slice(1)).toMatchObject([
        { type: "page_request.move", remoteBrowser: { tab: record.tab } },
      ]);
      state.failPage = undefined;
      yield* manager.beforeList(parent);
      yield* manager.beforeList(parent);
      expect(dispatched.slice(2)).toMatchObject([
        { type: "page_request.return", threadId: child, requestId: "request", tabId: record.tab },
      ]);
    }).pipe(Effect.provide(liveThreadsLayer), Effect.provide(NodeCrypto.layer)),
);

it.effect(
  "finds a Browser return recorded before restart on the first refresh of the saved tab",
  () =>
    Effect.gen(function* () {
      const { start, state, record } = yield* fixture;
      yield* Effect.gen(function* () {
        const { call, dispatched } = yield* start;
        yield* call("open", { url });
        yield* call("requestTakeover", { instruction: "Sign in" });
        state.threads[child] = {
          pendingRuntimeRequest: { id: "request", kind: "user_input", userOnly: true },
        };
        record.returned = "request";
        expect(dispatched).toHaveLength(1);
      }).pipe(Effect.scoped);
      const { manager, dispatched } = yield* start;
      yield* manager.beforeList(parent);
      yield* manager.beforeList(parent);
      expect(dispatched).toMatchObject([
        { type: "page_request.return", threadId: child, requestId: "request", tabId },
      ]);
    }).pipe(Effect.provide(liveThreadsLayer), Effect.provide(NodeCrypto.layer)),
);

it.effect(
  "checks an owner-held waiting page every five seconds and leaves ordinary tabs at fifteen",
  () =>
    Effect.gen(function* () {
      const { start, state, record, commands } = yield* fixture;
      const { call, dispatched, manager } = yield* start;
      yield* call("open", { url });
      yield* call("requestTakeover", { instruction: "Sign in" });
      state.threads[child] = {
        pendingRuntimeRequest: { id: "request", kind: "user_input", userOnly: true },
      };
      const catalogs = () => commands.filter((q) => q.op === "catalog").length;
      const before = catalogs();
      yield* TestClock.adjust("5 seconds");
      expect(catalogs()).toBe(before);
      record.controller = "owner";
      yield* manager.beforeList(parent);
      record.controller = "executor";
      record.returned = "request";
      yield* TestClock.adjust("5 seconds");
      for (let i = 0; i < 100 && dispatched.length === 1; i++)
        yield* Effect.promise(() => new Promise((resolve) => setTimeout(resolve, 5)));
      expect(dispatched.slice(1)).toMatchObject([
        { type: "page_request.return", threadId: child, requestId: "request", tabId },
      ]);
      yield* manager.beforeList(parent);
      yield* TestClock.adjust("5 seconds");
      yield* manager.beforeList(parent);
      const settled = catalogs();
      yield* TestClock.adjust("5 seconds");
      expect(catalogs()).toBe(settled);
      expect(dispatched).toHaveLength(2);
    }).pipe(Effect.provide(liveThreadsLayer), Effect.provide(NodeCrypto.layer)),
);

it.effect("does not poll expired rows when no question waits", () =>
  Effect.gen(function* () {
    const { start, state } = yield* fixture;
    const { call, manager } = yield* start;
    yield* call("open", { url });
    state.live = false;
    yield* manager.beforeList(parent);
    const reads = state.shellReads;
    yield* TestClock.adjust("30 seconds");
    expect(state.shellReads).toBe(reads);
  }).pipe(Effect.provide(liveThreadsLayer), Effect.provide(NodeCrypto.layer)),
);

it.effect.each(["move", "lookup", "periodic"] as const)(
  "a replacement stays usable and moves on the next look (%s)",
  (failure) =>
    Effect.gen(function* () {
      const { start, state, record } = yield* fixture;
      const { call, dispatched, manager } = yield* start;
      yield* call("open", { url });
      yield* call("requestTakeover", { instruction: "Sign in" });
      state.threads[child] = {
        pendingRuntimeRequest: { id: "request", kind: "user_input", userOnly: true },
      };
      state.live = false;
      yield* manager.beforeList(parent);
      state.live = true;
      record.tab = crypto.randomUUID();
      record.replaces = tabId;
      if (failure === "periodic") {
        yield* TestClock.adjust("15 seconds");
        for (let i = 0; i < 100 && dispatched.length === 1; i++)
          yield* Effect.promise(() => new Promise((resolve) => setTimeout(resolve, 5)));
      } else {
        state.failPage = failure;
        yield* manager.beforeList(parent);
        expect((yield* manager.list({})).sessions.some((s) => s.tabId === record.tab)).toBe(true);
        expect((yield* call("status")).tabId).toBe(record.tab);
        expect(dispatched).toHaveLength(1);
        state.failPage = undefined;
        yield* manager.beforeList(parent);
      }
      expect(dispatched.slice(1)).toMatchObject([
        { type: "page_request.move", remoteBrowser: { tab: record.tab } },
      ]);
    }).pipe(Effect.provide(liveThreadsLayer), Effect.provide(NodeCrypto.layer)),
);

it.effect.each(["close", "catalog", "dismiss"] as const)(
  "a failed question lookup or dismissal does not leave a closed tab behind (%s)",
  (mode) =>
    Effect.gen(function* () {
      const { start, state } = yield* fixture;
      const { call, manager } = yield* start;
      yield* call("open", { url });
      yield* call("requestTakeover", { instruction: "Sign in" });
      state.threads[child] = {
        pendingRuntimeRequest: { id: "request", kind: "user_input", userOnly: true },
      };
      state.failPage = mode === "dismiss" ? "dismiss" : "lookup";
      if (mode === "close") yield* call("close", {}, tabId);
      else {
        state.live = false;
        state.closed = [tabId];
        yield* manager.beforeList(parent);
      }
      state.failPage = undefined;
      yield* manager.beforeList(parent);
      expect((yield* manager.list({})).sessions).toEqual([]);
    }).pipe(Effect.provide(liveThreadsLayer), Effect.provide(NodeCrypto.layer)),
);

it.effect("trims a kept ID", () =>
  Effect.gen(function* () {
    const { start, state } = yield* fixture;
    const { call, dispatched } = yield* start;
    yield* call("open", { url });
    const ask = call("requestTakeover", { kind: "code", instruction: "Sign in" });
    state.kept = "   opaque   ";
    yield* ask;
    expect(dispatched.at(-1)).toMatchObject({ page: { field: "opaque" } });
  }).pipe(Effect.provide(liveThreadsLayer), Effect.provide(NodeCrypto.layer)),
);

it.effect("never reports a changed target for a kind", () =>
  Effect.gen(function* () {
    const { start, state } = yield* fixture;
    const { call } = yield* start;
    yield* call("open", { url });
    const ask = call("requestTakeover", { kind: "code", instruction: "Sign in" });
    for (const reason of ["changed", "moved"]) {
      state.keepRefusal = reason;
      const error = yield* Effect.flip(ask);
      expect(error).not.toMatchObject({ reason: "targetChanged" });
      expect(error.message).not.toContain("fresh snapshot");
    }
  }).pipe(Effect.provide(liveThreadsLayer), Effect.provide(NodeCrypto.layer)),
);

it.effect.each(["advertised", "unadvertised", "unsupported"] as const)(
  "asks on a child-owned Browser tab with keeping %s and never reports a match",
  (support) =>
    Effect.gen(function* () {
      const { start, state, commands, record } = yield* fixture;
      state.keptFields = support === "advertised" ? true : undefined;
      const supported = support !== "unsupported";
      if (!supported) state.keepRefusal = "request";
      state.omitShape = !supported;
      const { call, dispatched } = yield* start;
      yield* call("open", { url });
      const instruction = "Finish signing in";
      const ask = (input: object) => call("requestTakeover", { instruction, ...input });
      const snapshot = () =>
        call<PreviewAutomationSnapshot>("snapshot").pipe(
          Effect.map(
            ({ accessibilityTree }) =>
              "aria-ref=" + String(accessibilityTree).match(/ref=([^\]]+)/)![1],
          ),
        );
      const locator = yield* snapshot();
      expect(yield* ask({ locator, private: true })).toEqual({});
      const keeps = () => commands.flatMap((q) => (q.command?.op === "keep" ? [q.command] : []));
      expect(keeps()).toEqual([{ op: "keep", id: 7, rev: 4, y: 0 }]);
      const descriptor = {
        thread: child,
        tab: tabId,
        browser: "browser",
        worker: "worker",
        peer: "operator",
      };
      const base = { tabId, remoteBrowser: descriptor, origin: "https://example.test" };
      const field = supported ? { origin: "https://login.example.test", field: "kept-id" } : {};
      expect(dispatched.at(-1)).toMatchObject({
        type: "page_request.record",
        threadId: child,
        runId: firstRun,
        instruction,
        page: { ...base, ...field, step: "field", private: true },
      });
      const result = yield* ask({ kind: "code" });
      expect(dispatched.at(-1)).toMatchObject({
        page: { ...base, ...field, step: "code", private: true },
      });
      expect(keeps().at(-1)).toEqual({ op: "keep", kind: "code" });
      state.kept = null;
      expect(yield* ask({ kind: "code" })).toEqual(result);
      expect(dispatched.at(-1)).not.toHaveProperty("page.field");
      yield* ask({ kind: "password", private: false });
      expect(dispatched.at(-1)).toMatchObject({ page: { private: false } });
      yield* ask({});
      expect(dispatched.at(-1)).toMatchObject({ page: { ...base, step: "page", private: false } });
      expect(JSON.stringify(commands)).not.toContain(instruction);
      const count = keeps().length;
      yield* snapshot();
      expect((yield* Effect.flip(ask({ locator }))).message).toContain("fresh snapshot");
      expect(keeps()).toHaveLength(count);
      for (const reason of ["moved", "changed"]) {
        state.keepRefusal = reason;
        const fresh = yield* snapshot();
        const error = yield* Effect.flip(ask({ locator: fresh }));
        expect(error.message).toContain("fresh snapshot");
      }
      yield* Effect.flip(call("requestTakeover", { instruction }, tabId, parent));
      yield* Effect.flip(call("requestTakeover", { instruction }, crypto.randomUUID()));
      record.controller = "owner";
      record.private = true;
      yield* Effect.flip(ask({ kind: "card" }));
      expect(keeps()).toHaveLength(count + 2);
      expect(dispatched).toHaveLength(5);
    }).pipe(Effect.provide(liveThreadsLayer), Effect.provide(NodeCrypto.layer)),
);

// Catches an agent losing a page's question, or answering one it has not read.
it.effect("reports a page's question and answers only the one the agent has read", () =>
  Effect.gen(function* () {
    const { start, state, commands } = yield* fixture;
    const { call } = yield* start;
    yield* call("open", { url });
    const { accessibilityTree } = yield* call<PreviewAutomationSnapshot>("snapshot");
    const locator = "aria-ref=" + String(accessibilityTree).match(/ref=([^\]]+)/)![1];
    state.dialog = { id: 3, type: "prompt", origin: null, message: "Name?", value: "x" };
    expect((yield* Effect.flip(call("click", { locator }))).message).toContain("preview_dialog");
    yield* Effect.flip(call("dialog", { accept: true }));
    expect((yield* call("status")).dialog).toEqual({
      type: "prompt",
      message: "Name?",
      defaultValue: "x",
    });
    state.dialog = undefined;
    const answered = yield* call("dialog", { accept: true, promptText: "Ala" });
    expect(answered.dialog).toBeUndefined();
    expect(commands.filter((q) => q.command?.op === "dialog").map((q) => q.command)).toEqual([
      { op: "dialog", rev: 4, id: 3, accept: true, text: "Ala", frame: 0, metadataOnly: true },
    ]);
  }).pipe(
    Effect.provide(liveThreadsLayer),
    Effect.provide(NodeServices.layer),
    Effect.provide(NodeCrypto.layer),
  ),
);

// Catches incomplete or duplicate download delivery and exposure after private takeover.
it.effect("only publishes complete files from the controlled Browser tab", () =>
  Effect.gen(function* () {
    const { start, state, commands, record } = yield* fixture;
    const { call } = yield* start;
    yield* call("open", { url });
    const file = {
      id: crypto.randomUUID(),
      fileName: "photos.zip",
      sizeBytes: 5,
      completedAt: new Date().toISOString(),
      url: "https://example.test",
    };
    state.downloads = [file];
    const saved = (yield* call("status", {}, tabId)).downloads?.[0];
    expect(saved).toMatchObject({ fileName: file.fileName, sizeBytes: 5 });
    const path = saved!.path;
    expect(yield* Effect.promise(() => readFile(path, "utf8"))).toBe("PKZIP");
    expect((yield* Effect.promise(() => stat(path))).mode & 0o777).toBe(0o600);
    expect((yield* call("status", {}, tabId)).downloads).toEqual([saved]);
    record.controller = "owner";
    record.owner = "phone";
    record.private = true;
    record.generation++;
    expect((yield* call("status", {}, tabId)).downloads).toBeUndefined();
    expect(
      commands.filter((q) => q.command?.op === "download").map((q) => q.command?.offset),
    ).toEqual([0, 2]);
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
      yield* Effect.flip(call("click", { x: 7, y: 9 }, tabId));
      expect(commands.filter((q) => q.command?.op === "hover")).toHaveLength(0);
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

// The person invites a conversation to a page of their own in Browser. Seszat hears about it only
// by asking, and must neither keep the page after the invitation ends nor act on it by itself.
const invitation = Effect.gen(function* () {
  const { state, record, ...rest } = yield* fixture;
  const other = ThreadId.make("other");
  const page = {
    ...record,
    tab: crypto.randomUUID(),
    thread: parent,
    personal: true,
    controller: "owner",
  };
  record.thread = parent;
  const invite = (thread: ThreadId | null) => {
    page.generation++;
    page.thread = thread ?? parent;
    state.otherTabs = thread ? [page] : [];
  };
  return { ...rest, state, record, page, other, invite };
});

it.effect("finds an invited page in an empty thread, moves it and forgets it on detach", () =>
  Effect.gen(function* () {
    const { start, state, commands, dir, page, other, invite } = yield* invitation;
    state.threads = { [parent]: { activeRunId: null }, [other]: { activeRunId: null } };
    yield* Effect.gen(function* () {
      const { manager, dispatched } = yield* start;
      const rows = Effect.map(manager.list({}), ({ sessions }) =>
        sessions.map((s) => [s.threadId, s.tabId, s.remoteBrowserState]),
      );
      invite(parent);
      for (const shell of [
        { ownerSubject: "different-person" },
        { activeRunId: null, archivedAt: liveThreadShell(parent).createdAt },
        null,
      ]) {
        state.threads[parent] = shell;
        yield* manager.beforeList(parent);
      }
      expect(commands).toEqual([]);

      // An empty thread is asked about only when a client lists it.
      state.threads[parent] = { activeRunId: null };
      invite(null);
      yield* manager.beforeList(parent);
      expect(commands.map((q) => q.op)).toEqual(["hello", "catalog"]);
      const reads = state.shellReads;
      yield* TestClock.adjust("30 seconds");
      expect(state.shellReads).toBe(reads);

      state.threads[parent] = {
        activeRunId: null,
        status: "idle",
        settledAt: liveThreadShell(parent).createdAt,
      };
      invite(parent);
      yield* manager.beforeList(parent);
      expect(yield* rows).toEqual([[parent, page.tab, "live"]]);
      invite(null);
      yield* manager.beforeList(parent);
      expect(yield* rows).toEqual([]);
      invite(parent);
      yield* manager.beforeList(parent);
      invite(other);
      yield* manager.beforeList(other);
      expect(yield* rows).toEqual([[other, page.tab, "live"]]);

      // An answer from before the move arrives late.
      state.otherTabs = [{ ...page, thread: parent, generation: page.generation - 1 }];
      yield* manager.beforeList(parent);
      expect(yield* rows).toEqual([[other, page.tab, "live"]]);
      state.online = false;
      yield* manager.beforeList(other);
      expect(yield* rows).toEqual([[other, page.tab, "offline"]]);
      expect(dispatched).toEqual([]);
      expect(new Set(commands.map((q) => q.op))).toEqual(new Set(["hello", "catalog"]));
    }).pipe(Effect.scoped);

    // The invitation ends while this server is down.
    const stored = JSON.parse(yield* Effect.promise(() => readFile(dir + "/tabs.json", "utf8")));
    expect(stored.tabs).toMatchObject([{ tab: page.tab, thread: other, personal: true }]);
    const { manager } = yield* start;
    yield* manager.beforeList(other);
    expect((yield* manager.list({})).sessions).toMatchObject([{ remoteBrowserState: "offline" }]);
    state.online = true;
    invite(null);
    yield* manager.beforeList(other);
    expect((yield* manager.list({})).sessions).toEqual([]);
  }).pipe(Effect.provide(liveThreadsLayer), Effect.provide(NodeCrypto.layer)),
);

it.effect("shows the first run an invited page without opening over it or closing it", () =>
  Effect.gen(function* () {
    const { start, state, record, commands, page, invite } = yield* invitation;
    const { call, manager, dispatched } = yield* start;
    const count = (op: string) => commands.filter((q) => q.op === op).length;
    invite(parent);
    // No client listed the thread before this run.
    expect((yield* call("status", {}, undefined, parent)).tabs).toMatchObject([
      { tabId: page.tab, owner: "human", ownedByCaller: false },
    ]);
    page.controller = "executor";
    page.generation++;
    const opened = yield* call("open", { url }, undefined, parent);
    expect([opened.tabId, count("open"), count("command")]).toEqual([record.tab, 1, 0]);

    expect((yield* Effect.flip(call("close", {}, page.tab, parent))).message).toContain(
      "owner's own page",
    );
    yield* call("requestTakeover", { instruction: "Sign in" }, page.tab, parent);
    state.threads[parent] = {
      pendingRuntimeRequest: { id: "request", kind: "user_input", userOnly: true },
    };
    // The person ends the invitation while the agent acts. Its question has no page any more.
    yield* call("snapshot", {}, page.tab, parent);
    state.refuse = true;
    invite(null);
    yield* Effect.flip(call("press", { key: "Enter" }, page.tab, parent));
    const { sessions } = yield* manager.list({});
    expect(sessions.map((s) => [s.tabId, s.remoteBrowserState])).toEqual([[record.tab, "live"]]);
    expect(dispatched.map((command) => command.type)).toEqual([
      "page_request.record",
      "thread.user-input.dismiss",
    ]);

    // Settling and archiving close the agent's own tab only.
    state.refuse = false;
    invite(parent);
    page.controller = "executor";
    state.unusedRefusal = "request";
    state.threads[parent] = {
      activeRunId: null,
      status: "idle",
      settledAt: liveThreadShell(parent).createdAt,
    };
    yield* manager.beforeList(parent);
    expect(commands.filter((q) => q.op === "closeUnused").map((q) => q.tab)).toEqual([record.tab]);
    state.threads[parent] = {
      activeRunId: null,
      archivedAt: liveThreadShell(parent).createdAt,
    };
    yield* manager.beforeList(parent);
    expect(commands.filter((q) => q.op === "close").map((q) => q.tab)).toEqual([record.tab]);
  }).pipe(Effect.provide(liveThreadsLayer), Effect.provide(NodeCrypto.layer)),
);

// Catches a finished conversation's tab holding back Browser updates, and closing one that a person
// can still come back to or controls.
it.effect("closes a thread's tabs once it is archived or deleted, unless the owner has them", () =>
  Effect.gen(function* () {
    const { start, state, record, commands } = yield* fixture;
    const { call, manager } = yield* start;
    const rows = Effect.map(manager.list({}), ({ sessions }) => sessions.length);
    const closed = () => commands.filter((q) => q.op === "close").length;
    // Each refresh does real I/O, so let it settle between clock steps.
    const refresh = Effect.gen(function* () {
      const before = commands.length;
      yield* TestClock.adjust("15 seconds");
      for (let i = 0; i < 200 && commands.length === before; i++)
        yield* Effect.promise(() => new Promise((resolve) => setTimeout(resolve, 5)));
      yield* Effect.promise(() => new Promise((resolve) => setTimeout(resolve, 50)));
    });
    const idle = { activeRunId: null };
    const past = liveThreadShell(child).createdAt;

    yield* call("open", { url });
    state.threads = { [parent]: { archivedAt: past } };
    yield* refresh;
    expect(closed()).toBe(0); // The subagent still works.
    state.threads = { [child]: { ...idle, settledAt: past }, [parent]: { settledAt: past } };
    yield* refresh;
    expect([closed(), yield* rows]).toEqual([0, 1]);

    state.threads = { [child]: idle, [parent]: { archivedAt: past } };
    record.controller = "owner";
    record.owner = "phone";
    record.generation++;
    yield* refresh;
    expect([closed(), yield* rows]).toEqual([0, 1]);
    record.controller = "executor";
    record.owner = null;
    record.generation++;
    yield* refresh;
    expect([closed(), yield* rows]).toEqual([1, 0]);
    const [bound, close, ended] = commands.slice(-3);
    expect(close).toMatchObject({ op: "close", thread: child, tab: tabId, generation: 4 });
    expect(bound).toMatchObject({ op: "run", run: close!.run });
    expect(ended).toMatchObject({ op: "run", run: null, previousRun: close!.run });

    // The thread is restored. Its agent learns that the tab is gone and can open a new one.
    state.threads = {};
    yield* Effect.flip(call("open", { url }));
    expect((yield* call("status")).tabId).toBeNull();
    yield* call("open", { url });
    expect(yield* rows).toBe(1);
    state.threads = { [child]: null };
    yield* refresh;
    expect([closed(), yield* rows]).toEqual([2, 0]);
  }).pipe(Effect.provide(liveThreadsLayer), Effect.provide(NodeCrypto.layer)),
);

// Catches a settled conversation holding its tabs forever, and closing one that is still needed.
it.effect("closes unused tabs once their thread or its parent is settled and idle", () =>
  Effect.gen(function* () {
    const { start, state, record, commands } = yield* fixture;
    const { call, manager } = yield* start;
    const states = Effect.map(manager.list({}), ({ sessions }) =>
      sessions.map((s) => s.remoteBrowserState),
    );
    const asked = () => commands.filter((q) => q.op === "closeUnused").length;
    const past = liveThreadShell(child).createdAt;
    const idle = { activeRunId: null, status: "idle" };
    const settled = { ...idle, settledAt: past, settledOverride: "settled" };
    const settle = (childShell: object, parentShell: object) => {
      state.threads = { [child]: childShell, [parent]: parentShell };
      return manager.beforeList(parent);
    };

    yield* call("open", { url });
    const question = { id: "request", kind: "user_input", userOnly: true };
    for (const [childShell, parentShell] of [
      [idle, idle],
      [{ status: "running" }, settled],
      [{ ...idle, status: "queued" }, settled],
      [{ ...settled, pendingRuntimeRequest: question }, settled],
      [{ ...settled, pendingBackgroundTasks: [{}] }, settled],
      [idle, { ...settled, status: "running" }],
    ] as const)
      yield* settle(childShell, parentShell);
    expect([asked(), yield* states]).toEqual([0, ["live"]]);

    record.controller = "owner";
    record.owner = "phone";
    record.generation++;
    yield* settle(idle, settled);
    record.controller = "executor";
    record.owner = null;
    record.private = true;
    record.generation++;
    yield* settle(idle, settled);
    expect([asked(), yield* states]).toEqual([0, ["live"]]);
    record.private = false;
    record.generation++;

    yield* settle(idle, settled);
    expect([asked(), yield* states]).toEqual([1, []]);
    const [bound, close, ended] = commands.slice(-3);
    expect(close).toMatchObject({
      op: "closeUnused",
      thread: child,
      browser: "browser",
      worker: "worker",
      tab: tabId,
      generation: record.generation,
    });
    expect(bound).toMatchObject({ op: "run", run: close!.run });
    expect(ended).toMatchObject({ op: "run", run: null, previousRun: close!.run });

    // A subagent settled on its own does not wait for its parent.
    state.threads = {};
    yield* Effect.flip(call("open", { url }));
    yield* call("status");
    yield* call("open", { url });
    yield* settle(settled, {});
    expect([asked(), yield* states]).toEqual([2, []]);
    expect(commands.some((q) => q.op === "close")).toBe(false);
  }).pipe(Effect.provide(liveThreadsLayer), Effect.provide(NodeCrypto.layer)),
);

// Catches a fallback to close, asking an older Browser on every refresh, a kept tab shown as offline,
// and a refusal that rules out later cleanup.
it.effect("keeps a settled tab that Browser refuses to close and asks again later", () =>
  Effect.gen(function* () {
    const { start, state, record, commands } = yield* fixture;
    const { call, manager } = yield* start;
    const states = Effect.map(manager.list({}), ({ sessions }) =>
      sessions.map((s) => s.remoteBrowserState),
    );
    const count = (op: string) => commands.filter((q) => q.op === op).length;
    const past = liveThreadShell(child).createdAt;
    const idle = { activeRunId: null, status: "idle" };

    yield* call("open", { url });
    state.unusedRefusal = "request"; // What a Browser without closeUnused answers.
    state.threads = { [child]: idle, [parent]: { ...idle, settledAt: past } };
    yield* manager.beforeList(parent);
    const runs = count("run");
    for (let i = 0; i < 5; i++) yield* manager.beforeList(parent);
    expect([count("closeUnused"), count("run"), count("close")]).toEqual([1, runs, 0]);
    expect(yield* states).toEqual(["live"]);

    // A new generation is a new page as far as an earlier refusal goes.
    record.generation++;
    yield* manager.beforeList(parent);
    yield* manager.beforeList(parent);
    expect([count("closeUnused"), yield* states]).toEqual([2, ["live"]]);

    state.unusedRefusal = undefined;
    for (let i = 0; i < 130 && (yield* states).length; i++) {
      yield* TestClock.adjust("5 seconds");
      yield* Effect.promise(() => new Promise((resolve) => setTimeout(resolve, 5)));
      if (i < 100) expect(count("closeUnused")).toBe(2);
    }
    expect([count("closeUnused"), count("close"), yield* states]).toEqual([3, 0, []]);

    // Archiving does not wait for an earlier refusal.
    state.threads = {};
    yield* Effect.flip(call("open", { url }));
    yield* call("status");
    yield* call("open", { url });
    state.unusedRefusal = "request";
    state.threads = { [child]: idle, [parent]: { ...idle, settledAt: past } };
    yield* manager.beforeList(parent);
    state.threads = { [child]: idle, [parent]: { ...idle, archivedAt: past } };
    yield* manager.beforeList(parent);
    expect([count("closeUnused"), count("close"), yield* states]).toEqual([4, 1, []]);
  }).pipe(Effect.provide(liveThreadsLayer), Effect.provide(NodeCrypto.layer)),
);

// Catches a run that starts while the tabs of its settled thread are being closed.
it.effect("stops closing unused tabs when the thread is picked up again", () =>
  Effect.gen(function* () {
    const { start, state, commands } = yield* fixture;
    const { call, manager } = yield* start;
    yield* call("open", { url });
    let reads = 0;
    const past = liveThreadShell(child).createdAt;
    state.threads = {
      [child]: {
        status: "idle",
        activeRunId: null,
        get settledAt() {
          return commands.at(-1)?.op === "run" && ++reads ? null : past;
        },
      },
    };
    yield* manager.beforeList(parent);
    expect(reads).toBeGreaterThan(0);
    expect(commands.some((q) => q.op === "closeUnused")).toBe(false);
    expect(commands.at(-1)).toMatchObject({ op: "run", run: null });
    expect((yield* manager.list({})).sessions).toMatchObject([{ remoteBrowserState: "live" }]);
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
      // The owner opened the address again in a new tab, then closed the expired row.
      const again = (record.tab = crypto.randomUUID());
      yield* manager.close({ threadId: parent, tabId });
      expect((yield* manager.list({ threadId: parent })).sessions).toMatchObject([
        { tabId: again, remoteBrowserState: "live" },
      ]);
      expect((yield* call("status", {}, again)).tabId).toBe(again);
      // A page opened a window that finished and closed itself. Its row goes, too.
      state.closed = [again];
      record.tab = crypto.randomUUID();
      record.opener = again;
      yield* manager.beforeList(parent);
      expect((yield* manager.list({ threadId: parent })).sessions).toMatchObject([
        { tabId: record.tab, remoteBrowserState: "live" },
      ]);
      record.state = "opening";
      expect((yield* call("status")).tabs).toMatchObject([
        { openerTabId: again, owner: "agent", ownedByCaller: true },
      ]);
      // A click that makes the page close its window worked. Only that tab goes.
      record.state = "live";
      const page = yield* call<PreviewAutomationSnapshot>("snapshot", {}, record.tab);
      const locator = "aria-ref=" + String(page.accessibilityTree).match(/ref=([^\]]+)/)![1];
      state.closes = true;
      expect((yield* Effect.flip(call("click", { locator }, record.tab))).message).toContain(
        "closed during the action",
      );
      expect((yield* manager.list({ threadId: parent })).sessions).toEqual([]);
    }).pipe(Effect.provide(liveThreadsLayer), Effect.provide(NodeCrypto.layer)),
);

it.effect(
  "opens HTTP dev servers over a private PreviewTunnel Unix socket and enforces full lifecycle",
  () =>
    Effect.gen(function* () {
      const { startWith, state, record, commands, events, dir, path, dropAgentSocket } =
        yield* fixture;
      // Local echo/HTTP-like loopback TCP server on an ephemeral port.
      const serverSockets = new Set<ReturnType<typeof createConnection>>();
      const echoServer = createServer((sock) => {
        serverSockets.add(sock);
        sock.once("close", () => serverSockets.delete(sock));
        sock.on("data", (chunk) => {
          if (chunk.toString("utf8") === "WAIT") {
            sock.once("end", () => sock.end("after EOF"));
            return;
          }
          sock.write(Buffer.concat([Buffer.from("echo:"), chunk]));
          if (chunk.toString("utf8").includes("CLOSE")) sock.end();
        });
      });
      const devPort = yield* Effect.acquireRelease(
        Effect.promise(
          () =>
            new Promise<number>((resolve, reject) => {
              echoServer.once("error", reject).listen(0, "127.0.0.1", () => {
                const addr = echoServer.address();
                resolve(typeof addr === "object" && addr ? addr.port : 0);
              });
            }),
        ),
        () =>
          Effect.sync(() => {
            for (const s of serverSockets) s.destroy();
            echoServer.close();
          }),
      );
      const devOrigin = state.devOrigin;
      const servedPort = 49_999;
      const { call, manager, settings, dispatched } = yield* startWith(
        makeBrowserService(environmentId, path, dir, servedPort),
      );

      const roundTrip = (socketPath: string, payload: string) =>
        Effect.promise(
          () =>
            new Promise<string>((resolve, reject) => {
              const client = createConnection({ path: socketPath });
              client.setTimeout(3000, () => client.destroy(new Error("Missing tunnel response")));
              const chunks: Buffer[] = [];
              client.on("error", reject);
              client.on("data", (c) => chunks.push(c));
              client.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
              client.end(payload);
            }),
        );

      const openPersistent = (socketPath: string) =>
        Effect.promise(
          () =>
            new Promise<{
              socket: ReturnType<typeof createConnection>;
              closed: Promise<void>;
              firstReply: Promise<string>;
            }>((resolve, reject) => {
              const socket = createConnection({ path: socketPath });
              const closed = new Promise<void>((res) => socket.once("close", res));
              const firstReply = new Promise<string>((res, rej) => {
                socket.once("data", (d) => res(d.toString("utf8")));
                socket.once("error", rej);
              });
              socket.once("error", reject);
              socket.once("connect", () => resolve({ socket, closed, firstReply }));
            }),
        );

      const expectSocketGone = (socketPath: string) =>
        Effect.gen(function* () {
          for (let i = 0; i < 40; i++) {
            const exists = yield* Effect.promise(() =>
              stat(socketPath).then(
                () => true,
                () => false,
              ),
            );
            if (!exists) return;
            yield* Effect.promise(() => new Promise((r) => setTimeout(r, 15)));
          }
          expect(
            yield* Effect.promise(() =>
              stat(socketPath).then(
                () => true,
                () => false,
              ),
            ),
          ).toBe(false);
        });

      // browserOrigin accepts exact http://nostreka-<lowercase UUID>.localhost:<port> and rejects invalid forms.
      expect(browserOrigin(devOrigin)).toBe(devOrigin);
      expect(browserOrigin(`${devOrigin}/settings?a=1#top`)).toBe(devOrigin);
      expect(browserOrigin(devOrigin.toUpperCase())).toBeNull();
      expect(browserOrigin(`http://nostreka-${crypto.randomUUID()}.localhost`)).toBeNull();
      expect(browserOrigin(`http://localhost:${devPort}`)).toBeNull();

      // Without devServers:true advertised in hello, dev open is refused and no socket is created.
      state.devServers = undefined;
      expect(
        (yield* Effect.flip(
          call("open", { target: { kind: "environment-port", port: devPort, path: "/app" } }),
        )).message,
      ).toContain("Remote Firefox");
      expect(commands.some((q) => q.op === "open")).toBe(false);

      // Drop socket so next connect negotiates hello with devServers:true.
      dropAgentSocket();
      yield* Effect.promise(() => new Promise((r) => setTimeout(r, 20)));
      state.devServers = true;

      // Reject servedPort and HTTPS loopback before opening a remote tab.
      expect(
        (yield* Effect.flip(
          call("open", { target: { kind: "environment-port", port: servedPort } }),
        )).message,
      ).toContain("own port");
      expect(
        (yield* Effect.flip(
          call("open", { target: { kind: "environment-port", port: devPort, protocol: "https" } }),
        )).message,
      ).toContain("HTTP");
      expect(commands.some((q) => q.op === "open")).toBe(false);

      const openDevTab = (
        input: Record<string, unknown> = { target: { kind: "environment-port", port: devPort } },
        tabOrigin = devOrigin,
      ) =>
        Effect.gen(function* () {
          const id = crypto.randomUUID();
          record.tab = id;
          record.controller = "executor";
          record.private = false;
          record.origin = tabOrigin;
          record.title = "Dev App";
          record.generation++;
          const opened = yield* call("open", input);
          const cmd = commands.findLast((q) => q.op === "open")!;
          const sock = cmd.dev!.socket;
          const stream = yield* openPersistent(sock);
          stream.socket.write("ping");
          expect(yield* Effect.promise(() => stream.firstReply)).toBe("echo:ping");
          return { id, opened, cmd, socketPath: sock, stream };
        });

      // Open an HTTPS tab first, then open an HTTP dev server: must open a fresh tab with dev (no url).
      record.origin = "https://example.test";
      yield* call("open", { url });
      const first = yield* openDevTab({
        target: { kind: "environment-port", port: devPort, path: "settings?tab=1#top" },
      });
      const devTabId = first.id;
      expect(first.opened.tabId).toBe(devTabId);
      expect(first.cmd.url).toBeUndefined();
      expect(first.cmd.dev).toMatchObject({ port: devPort, path: "/settings?tab=1#top" });
      expect(first.socketPath.startsWith("/tmp/szd-")).toBe(true);
      expect(first.socketPath.length).toBeLessThan(64);
      expect((yield* Effect.promise(() => stat(first.socketPath))).mode & 0o777).toBe(0o600);
      expect(
        (yield* Effect.promise(() => stat(first.socketPath.replace(/\/[^/]+$/, "")))).mode & 0o777,
      ).toBe(0o700);
      expect((yield* manager.list({ threadId: parent })).sessions).toMatchObject(
        expect.arrayContaining([
          expect.objectContaining({
            tabId: devTabId,
            remoteBrowserState: "live",
            navStatus: { _tag: "Success", url: devOrigin, title: "Dev App" },
          }),
        ]),
      );

      // Raw bytes pump through PreviewTunnel across multiple streams including half-close.
      expect(yield* roundTrip(first.socketPath, "hello CLOSE")).toBe("echo:hello CLOSE");
      expect(yield* roundTrip(first.socketPath, "WAIT")).toBe("after EOF");

      // Same-origin navigate on the dev tab works; environment-port & loopback navigate are rejected.
      yield* call("navigate", { url: `${devOrigin}/other?a=2` }, devTabId);
      expect(commands.at(-1)?.command).toMatchObject({ op: "go", url: `${devOrigin}/other?a=2` });
      for (const badNav of [
        { target: { kind: "environment-port", port: devPort } },
        { url: `http://localhost:${devPort}/x` },
        { url: `http://nostreka-${crypto.randomUUID()}.localhost:43210/` },
      ]) {
        expect((yield* Effect.flip(call("navigate", badNav, devTabId))).message).toContain(
          "preview_open",
        );
      }
      expect(
        (yield* Effect.flip(
          call("open", { target: { kind: "environment-port", port: devPort } }, devTabId),
        )).message,
      ).toContain("new tab");

      // Ordinary owner takeover and end-of-turn keep the dev listener & active stream alive.
      yield* call("requestTakeover", { instruction: "Check dev page" }, devTabId);
      expect(dispatched.at(-1)).toMatchObject({
        type: "page_request.record",
        page: { tabId: devTabId, origin: devOrigin },
      });
      record.controller = "owner";
      record.private = false;
      record.generation++;
      yield* call("status", {}, devTabId);
      state.run = nextRun;
      yield* Queue.offer(events, {
        threadId: child,
        type: "run.updated",
        payload: { id: firstRun, status: "completed" },
      } as OrchestrationV2DomainEvent);
      yield* Effect.promise(() => new Promise((r) => setTimeout(r, 30)));
      expect(yield* roundTrip(first.socketPath, "still-open CLOSE")).toBe("echo:still-open CLOSE");

      // Entering private mode revokes the dev listener & active stream immediately.
      record.private = true;
      record.generation++;
      yield* call("status", {}, devTabId);
      yield* Effect.promise(() => first.stream.closed);
      yield* expectSocketGone(first.socketPath);

      // Revoking PreviewTunnel via settings closes listener & active stream immediately, and blocks new opens.
      const revoked = yield* openDevTab();
      yield* settings.updateSettings({ enablePreviewTunnel: false });
      yield* Effect.promise(() => revoked.stream.closed);
      yield* expectSocketGone(revoked.socketPath);
      const opensBeforeDisabled = commands.filter((q) => q.op === "open").length;
      expect(
        (yield* Effect.flip(call("open", { target: { kind: "environment-port", port: devPort } })))
          .message,
      ).toContain("turned off");
      expect(commands.filter((q) => q.op === "open")).toHaveLength(opensBeforeDisabled);
      yield* settings.updateSettings({ enablePreviewTunnel: true });

      // Implicit loopback URL opens a fresh dev tab; navigating off dev closes its listener.
      const implicit = yield* openDevTab({ url: `http://localhost:${devPort}/implicit?k=v` });
      expect(implicit.cmd.url).toBeUndefined();
      expect(implicit.cmd.dev).toMatchObject({ port: devPort, path: "/implicit?k=v" });
      record.origin = "https://example.test";
      yield* call("navigate", { url: "https://example.test/" }, implicit.id);
      yield* Effect.promise(() => implicit.stream.closed);
      yield* expectSocketGone(implicit.socketPath);

      // Tab closure, tab expiry, and agent.sock disconnect each close listener & stream.
      const closedTab = yield* openDevTab();
      state.live = false;
      state.closed = [closedTab.id];
      yield* manager.beforeList(parent);
      yield* Effect.promise(() => closedTab.stream.closed);
      yield* expectSocketGone(closedTab.socketPath);
      state.closed = [];

      const expiredTab = yield* openDevTab();
      state.live = false;
      yield* manager.beforeList(parent);
      yield* Effect.promise(() => expiredTab.stream.closed);
      yield* expectSocketGone(expiredTab.socketPath);

      const disconnectedTab = yield* openDevTab();
      dropAgentSocket();
      yield* Effect.promise(() => disconnectedTab.stream.closed);
      yield* expectSocketGone(disconnectedTab.socketPath);

      // Browser revoke closes only the refused tab's listener & stream, keeping unrelated dev tunnels open.
      const refusedTab = yield* openDevTab();
      state.otherTabs = [{ ...record, tab: refusedTab.id }];
      const siblingTab = yield* openDevTab(
        undefined,
        `http://nostreka-${crypto.randomUUID()}.localhost:43211`,
      );
      state.refuse = true;
      yield* Effect.flip(call("snapshot", {}, refusedTab.id));
      yield* Effect.promise(() => refusedTab.stream.closed);
      yield* expectSocketGone(refusedTab.socketPath);
      expect(yield* roundTrip(siblingTab.socketPath, "still-alive CLOSE")).toBe(
        "echo:still-alive CLOSE",
      );
      state.refuse = false;
      state.otherTabs = [];
      state.live = false;
      state.closed = [siblingTab.id];
      yield* manager.beforeList(parent);
      yield* Effect.promise(() => siblingTab.stream.closed);
      yield* expectSocketGone(siblingTab.socketPath);
      state.closed = [];

      // Failed open (refused AND LostReply) cleans up socket and never retries open.
      for (const failMode of ["refuse", "lose"] as const) {
        record.tab = crypto.randomUUID();
        record.origin = devOrigin;
        state[failMode] = true;
        const opensBefore = commands.filter((q) => q.op === "open").length;
        yield* Effect.flip(call("open", { target: { kind: "environment-port", port: devPort } }));
        expect(commands.filter((q) => q.op === "open")).toHaveLength(opensBefore + 1);
        yield* expectSocketGone(commands.findLast((q) => q.op === "open")!.dev!.socket);
        state[failMode] = false;
      }
    }).pipe(
      Effect.provide(liveThreadsLayer),
      Effect.provide(NodeServices.layer),
      Effect.provide(NodeCrypto.layer),
    ),
);
