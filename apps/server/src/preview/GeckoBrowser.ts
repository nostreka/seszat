import {
  ThreadId,
  PreviewClearProfileError,
  SERVER_BROWSER_AUTOMATION_CLIENT_ID as clientId,
  truncatePreviewTitle,
  type EnvironmentId,
  type PreviewSessionSnapshot,
  type PreviewAutomationRequest as Request,
  type PreviewAutomationStatus,
  type PreviewAutomationSnapshotMetadata,
} from "@seszat/contracts";
import { normalizePreviewUrl } from "@seszat/shared/preview";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import * as Queue from "effect/Queue";
import * as Option from "effect/Option";
import { authorizeOwnerBrowser } from "../mcp/BrowserTabs.ts";
import { PreviewAutomationBroker } from "../mcp/PreviewAutomationBroker.ts";
import { ThreadManagementService } from "../orchestration-v2/ThreadManagementService.ts";
import { PreviewManager } from "./Manager.ts";
import {
  type ServerBrowser,
  type ServerBrowserViewerOutput,
  ServerBrowserTabNotFoundError,
  ServerBrowserLaunchError,
} from "./ServerBrowser.ts";
import { ServerBrowserOperationError, toOperationError } from "./ServerBrowserPage.ts";
import { BrowserControlInterrupted, SessionControl } from "./SessionControl.ts";
import { sharedServerBrowserAgentId } from "./SharedThreadScope.ts";
import {
  connectGecko,
  viewerCommand,
  type Command,
  type Scene,
  type Target,
} from "./GeckoConnection.ts";

const unsupported = () =>
  new ServerBrowserOperationError({
    tag: "PreviewAutomationUnsupportedClientError",
    message:
      "Unsupported by remote Firefox. Use a public HTTPS URL and aria-ref from the latest viewport snapshot.",
  });
const missing = () =>
  new ServerBrowserOperationError({
    tag: "PreviewAutomationTabNotFoundError",
    message: "Firefox tab no longer available.",
  });
const changed = () =>
  new BrowserControlInterrupted({
    reason: "targetChanged",
    message: "Firefox target changed. Take a fresh snapshot.",
  });
const viewport = { width: 1280, height: 800 };
const key = ({ threadId, tabId }: { threadId: string; tabId?: string | undefined }) =>
  JSON.stringify([threadId, tabId]);
const refused = Buffer.from("\0\0\0\0" + JSON.stringify({ refused: "request" }));
refused.writeUInt32BE(refused.length - 4);
type Viewer = {
  id: string;
  canOperate: boolean;
  push: (output: ServerBrowserViewerOutput) => void;
};

export const makeGeckoBrowser = Effect.fn("GeckoBrowser.make")(function* (
  environmentId: EnvironmentId,
  path: string,
) {
  const manager = yield* PreviewManager;
  const broker = yield* PreviewAutomationBroker;
  const threads = yield* ThreadManagementService;
  const context = yield* Effect.context<never>();
  const run = Effect.runPromiseWith(context);
  const fork = Effect.runForkWith(context);
  let connectionId: string | undefined;
  type Tab = ReturnType<typeof create>;
  const tabs = new Map<string, Tab>();
  function report() {
    if (connectionId)
      fork(
        broker
          .focusHost({
            clientId,
            environmentId,
            connectionId,
            focused: true,
            liveTabs: Array.from(tabs.values(), (t) => ({ ...t.ids, visible: t.viewers.size > 0 })),
          })
          .pipe(Effect.ignore),
      );
  }
  function create(s: PreviewSessionSnapshot) {
    const ids = { threadId: ThreadId.make(s.threadId), tabId: s.tabId };
    const socket = connectGecko(path, environmentId, s.threadId, s.tabId, invalidate);
    const viewers = new Set<Viewer>();
    const scene: Partial<Scene> = {};
    let serial = 0;
    const refs = new Map<string, Target>();
    let focus: Scene["focus"];
    let keyTarget: number | undefined;
    function invalidate() {
      refs.clear();
      focus = undefined;
      keyTarget = undefined;
    }
    const control = new SessionControl(
      s.automationOwner ?? null,
      invalidate,
      sharedServerBrowserAgentId(environmentId, ids.threadId),
    );
    // Include transport loss in the stamp used by queued media commands.
    const generation = () => control.generation + socket.generation;
    function broadcast() {
      for (const v of viewers) {
        const own = control.controller === v.id;
        v.push({
          _tag: "control",
          renderer: "gecko-v1",
          loginScope: scene.loginScope,
          newTabScope: scene.newTabScope,
          canOperate: v.canOperate,
          controller: own
            ? "you"
            : control.controller !== null
              ? "another-viewer"
              : control.isHumanHeld || control.isPrivate
                ? "unclaimed"
                : control.agentId
                  ? "agent"
                  : "unclaimed",
          private: control.isPrivate && own,
          generation: control.generation,
          dialog: null,
        });
      }
    }
    let reported = "";
    async function send(command: Command, deadline = Infinity) {
      const epoch = generation();
      const check = () => {
        if (control.signal.aborted || generation() !== epoch) throw changed();
        if (performance.now() >= deadline)
          throw new DOMException("Gecko command timed out.", "TimeoutError");
      };
      const reply = await socket.send(command, check);
      check();
      const m = reply.meta;
      if (m.refused) return reply;
      const scopeChanged = m.loginScope !== scene.loginScope || m.newTabScope !== scene.newTabScope;
      if (
        (m.rev !== undefined && scene.rev !== m.rev) ||
        (m.y !== undefined && scene.y !== m.y) ||
        (m.url !== undefined && scene.url !== m.url) ||
        command.op === "go"
      )
        invalidate();
      for (const field of [
        "url",
        "title",
        "rev",
        "height",
        "y",
        "loading",
        "back",
        "forward",
        "loginScope",
        "newTabScope",
      ] as const)
        if (m[field] !== undefined) Object.assign(scene, { [field]: m[field] });
      if (scopeChanged) broadcast();
      if (!control.isPrivate && scene.url) {
        const title = truncatePreviewTitle(scene.title ?? "");
        const navStatus = {
          _tag: scene.loading ? ("Loading" as const) : ("Success" as const),
          url: scene.url,
          title,
        };
        const status = {
          ...ids,
          serverControlled: true,
          navStatus,
          canGoBack: !!scene.back,
          canGoForward: !!scene.forward,
        };
        const next = JSON.stringify(status);
        if (next !== reported) {
          reported = next;
          fork(manager.reportStatus(status).pipe(Effect.ignore));
        }
      }
      return reply;
    }
    async function action(req: Request, deadline: number) {
      const input = req.input as Record<string, unknown>;
      const call = async (command: Command) => {
        if (["go", "point", "key", "sync"].includes(command.op)) command.metadataOnly = true;
        const reply = await send(command, deadline);
        if (reply.meta.refused) {
          invalidate();
          throw new Error(
            `Firefox refused the action (${reply.meta.refused}). Refresh the snapshot.`,
          );
        }
        return reply;
      };
      if (req.pageGuard) {
        const { meta } = await call({ op: "inspect" });
        const { url, origin } = req.pageGuard;
        if (
          !meta.url ||
          (url !== undefined && url !== meta.url) ||
          (origin !== undefined && URL.parse(meta.url)?.origin !== origin)
        )
          throw changed();
      }
      switch (req.operation) {
        case "status":
          if (!req.pageGuard) await call({ op: "inspect" });
          return;
        case "open":
        case "navigate": {
          const target = input.target as { kind: string; url?: string } | undefined;
          const url = target?.kind === "url" ? target.url : input.url;
          if (req.operation === "navigate" && typeof url !== "string") throw unsupported();
          if (typeof url === "string")
            await call({ op: "go", url: normalizePreviewUrl(url), thread: true, jxl: false });
          else await call({ op: "inspect" });
          return;
        }
        case "snapshot": {
          const image = input.pixelsRequired !== false;
          const { meta, pixels } = await call({ op: image ? "snapshot" : "inspect" });
          refs.clear();
          const snapshot = ++serial;
          const accessibilityTree = (meta.controls ?? [])
            .map((t) => {
              const ref = `t3-${snapshot}-e${t.id}`;
              refs.set(`aria-ref=${ref}`, t);
              return `- ${t.field ? "textbox" : t.link ? "link" : "button"} ${JSON.stringify(t.name)} [ref=${ref}]`;
            })
            .join("\n");
          const info: PreviewAutomationSnapshotMetadata = {
            tabId: s.tabId,
            url: meta.url ?? "",
            title: meta.title ?? "",
            loading: !!meta.loading,
            visibleText: meta.text ?? "",
            accessibilityTree,
            consoleEntries: [],
            networkEntries: [],
            actionTimeline: [],
            screenshot: viewport,
          };
          if (!image) return info;
          if (pixels.length < 24 || pixels.readUInt32BE() !== 0x89504e47)
            throw new Error("Missing Firefox screenshot.");
          return {
            ...info,
            screenshot: {
              mimeType: "image/png",
              data: pixels.toString("base64"),
              width: pixels.readUInt32BE(16),
              height: pixels.readUInt32BE(20),
            },
          };
        }
        case "scroll": {
          if (input.deltaX || input.selector || input.locator || typeof input.deltaY !== "number")
            throw unsupported();
          const { meta } = await call({ op: "inspect" });
          const y = Math.max(
            0,
            Math.min((meta.height ?? 0) - viewport.height, (meta.y ?? 0) + input.deltaY),
          );
          await call({ op: "sync", rev: meta.rev, y, frame: 0, scroll: true });
          return;
        }
        case "press": {
          const modifiers = input.modifiers as string[] | undefined;
          if (
            modifiers?.length &&
            !(input.key === "Tab" && modifiers.length === 1 && modifiers[0] === "Shift")
          )
            throw unsupported();
          const { meta } = await call({
            op: "key",
            rev: scene.rev,
            key: input.key,
            shift: !!modifiers?.length,
            id: input.key === "Tab" ? undefined : keyTarget,
            frame: 0,
          });
          focus = meta.focus;
          keyTarget = focus?.id ?? meta.tabstop?.id;
          return;
        }
        case "type":
        case "hover":
        case "click": {
          if (
            input.selector ||
            input.x !== undefined ||
            (input.button && input.button !== "left") ||
            (input.clickCount && input.clickCount !== 1)
          )
            throw unsupported();
          if (req.operation !== "type" || input.locator !== undefined) {
            const target = refs.get(String(input.locator));
            if (!target) throw changed();
            const { id, x, v } = target;
            if (req.operation === "type" && !target.field) throw unsupported();
            const { meta } = await call({
              op: req.operation === "hover" ? "hover" : "point",
              rev: scene.rev,
              id,
              x,
              v,
              y: scene.y,
              frame: 0,
            });
            if (req.operation === "hover") return;
            focus = meta.focus;
            keyTarget = focus?.id ?? meta.tabstop?.id;
            if (req.operation === "click") return;
            if (focus?.id !== id) throw changed();
          }
          if (!focus || typeof input.text !== "string") throw changed();
          const prefix = input.clear ? "" : focus.value.slice(0, focus.start);
          const value = prefix + input.text + (input.clear ? "" : focus.value.slice(focus.end));
          const end = prefix.length + input.text.length;
          await call({ op: "edit", rev: scene.rev, id: focus.id, value, start: end, end });
          focus = { ...focus, value, start: end, end };
          return;
        }
        default:
          throw unsupported();
      }
    }
    return {
      ids,
      generation,
      viewers,
      control,
      scene,
      socket,
      broadcast,
      send,
      action,
      hidden: s.reveal === false,
      closed: false,
      initialized: Promise.resolve(),
    };
  }
  const ensure = (s: PreviewSessionSnapshot) => {
    const found = tabs.get(key(s));
    if (found) return found;
    const tab = create(s);
    tabs.set(key(s), tab);
    report();
    if (!s.automationOwner) {
      const command: Command =
        s.navStatus._tag === "Loading"
          ? { op: "go", url: s.navStatus.url, thread: true, jxl: false, metadataOnly: true }
          : { op: "inspect" };
      tab.initialized = tab
        .send(command)
        .then(({ meta }) => {
          if (meta.refused) throw missing();
        })
        .catch(() => {
          if (!tab.control.signal.aborted && !tab.socket.lostBinding)
            return run(manager.close(tab.ids).pipe(Effect.ignore));
        });
    }
    return tab;
  };
  // Agent opens install the binding before catalog publication. UI opens also arrive here.
  const events = yield* manager.subscribeEvents;
  yield* Stream.fromSubscription(events).pipe(
    Stream.runForEach((event) =>
      Effect.sync(() => {
        if (event.type === "closed") {
          const tab = tabs.get(key(event));
          if (tab) void close(tab);
        }
        if (
          event.type === "opened" &&
          event.snapshot.runtime === "server" &&
          !event.snapshot.automationOwner
        )
          ensure(event.snapshot);
      }),
    ),
    Effect.forkScoped,
  );
  const close = async (t: Tab) => {
    tabs.delete(key(t.ids));
    report();
    const drained = t.control.close();
    for (const v of t.viewers) v.push({ _tag: "gone" });
    await drained;
    try {
      const { meta } = await t.socket.send({ op: "close" }, () => {});
      t.closed = meta.closed === true;
    } catch {
      t.closed = false;
    } finally {
      t.socket.destroy();
    }
  };
  yield* manager.registerBeforeClose((snapshots) =>
    Effect.forEach(
      snapshots,
      (s) => {
        const t = tabs.get(key(s));
        return t ? Effect.promise(() => close(t)).pipe(Effect.asVoid) : Effect.void;
      },
      { discard: true, concurrency: "unbounded" },
    ),
  );
  yield* Effect.addFinalizer(() =>
    Effect.sync(() => {
      for (const t of tabs.values()) t.socket.destroy();
    }),
  );
  function status(thread: string, agent: string, tab?: Tab): PreviewAutomationStatus {
    const entry = (t: Tab) => ({
      tabId: t.ids.tabId,
      url: t.control.isPrivate ? null : t.scene.url || null,
      visible: t.viewers.size > 0,
      ownedByCaller: t.control.agentId !== null && t.control.agentMayAct(agent),
      owner:
        t.control.controller !== null || t.control.isHumanHeld || t.control.isPrivate
          ? ("human" as const)
          : t.control.agentId
            ? ("agent" as const)
            : ("unclaimed" as const),
    });
    return {
      available: true,
      visible: !!tab?.viewers.size,
      tabId: tab?.ids.tabId ?? null,
      url: tab?.scene.url || null,
      title: tab?.scene.title || null,
      loading: !!tab?.scene.loading,
      viewport,
      ...(tab
        ? {
            control: {
              owner: entry(tab).owner,
              ownedByCaller: entry(tab).ownedByCaller,
              generation: tab.control.generation,
            },
          }
        : {}),
      tabs: [...tabs.values()]
        .filter((t) => t.ids.threadId === thread && t.control.agentMayRead(agent))
        .map(entry),
    };
  }
  async function execute(req: Request) {
    const deadline = performance.now() + req.timeoutMs;
    const { operation, threadId, agentSessionId: agent } = req;
    if (!agent) throw missing();
    const input = req.input as Record<string, unknown>;
    const open = operation === "open";
    if (open && input.profileId !== undefined) throw unsupported();
    if ((open || operation === "navigate") && input.target !== undefined) {
      const target = input.target as { kind?: string; url?: string } | null;
      if (target?.kind !== "url" || typeof target.url !== "string") throw unsupported();
    }
    const matching = [...tabs.values()].filter(
      (t) => t.ids.threadId === threadId && t.control.agentMayRead(agent),
    );
    const owned = matching.filter((t) => t.control.agentId === agent);
    let tab = req.tabId
      ? tabs.get(key(req))
      : (owned.at(-1) ?? (open ? undefined : matching.at(-1)));
    if (req.tabId && !tab && (!open || req.tabIdExplicit)) throw missing();
    if (
      !req.tabId &&
      operation !== "status" &&
      input.reuseExistingTab !== false &&
      (owned.length > 1 || (!owned.length && !open && matching.length > 1))
    )
      throw new BrowserControlInterrupted({
        reason: "tabRequired",
        message: "Please specify a Firefox tabId.",
      });
    const reveal = input.open ?? input.show;
    if (
      open &&
      (input.reuseExistingTab === false || (!req.tabIdExplicit && tab?.control.agentId !== agent))
    )
      tab = undefined;
    if (open && tab && reveal === false && !tab.hidden) throw unsupported();
    if (!tab && operation === "status") return status(threadId, agent);
    const fresh = !tab;
    if (!tab) {
      if (!open || req.pageGuard) throw missing();
      const snapshot = await run(
        manager.open({
          threadId,
          runtime: "server",
          reveal: false,
          automationOwner: agent,
          beforePublish: ensure,
        }),
      );
      tab = tabs.get(key(snapshot));
      if (!tab) throw missing();
    }
    const t = tab;
    const submitted = t.socket.generation;
    const offline = t.socket.disconnected;
    await t.initialized;
    if (operation === "close") {
      if (!t.control.agentId || !t.control.agentCanActNow(agent) || req.pageGuard)
        throw new BrowserControlInterrupted({
          reason: "humanControl",
          message: "This tab cannot be closed by this agent.",
        });
      await run(manager.close(t.ids));
      if (!t.closed) throw new Error("Firefox did not confirm tab closure.");
      return {};
    }
    const act = async () => {
      if (
        operation !== "status" &&
        operation !== "snapshot" &&
        (offline || submitted !== t.socket.generation)
      )
        throw changed();
      const result = await t.action(req, deadline);
      // Wake watchers without forcing the agent to capture or wait for pixels.
      if (operation !== "status" && operation !== "snapshot") {
        for (const viewer of t.viewers) viewer.push({ _tag: "geckoRefresh" });
      }
      if (open && reveal !== false) {
        t.hidden = false;
        await run(manager.requestReveal({ ...t.ids, force: reveal === true }));
      }
      return open || operation === "navigate" || operation === "status"
        ? status(threadId, agent, t)
        : result;
    };
    try {
      return await (operation === "status" || operation === "snapshot"
        ? t.control.observeAsAgent(agent, act)
        : t.control.agent(agent, act, deadline));
    } catch (error) {
      // A first go may have committed even if the socket died before its reply.
      if (
        fresh &&
        !t.socket.lostBinding &&
        t.control.agentCanActNow(agent) &&
        !t.control.signal.aborted
      )
        await run(manager.close(t.ids));
      throw error;
    }
  }
  const ready = yield* Deferred.make<void>();
  const session = yield* broker.connect(
    {
      clientId,
      environmentId,
      supportedOperations: [
        "open",
        "status",
        "navigate",
        "snapshot",
        "click",
        "hover",
        "scroll",
        "type",
        "press",
        "close",
      ],
    },
    { preferred: true, authorize: authorizeOwnerBrowser(threads.getThreadShell) },
  );
  yield* session.pipe(
    Stream.runForEach((event) => {
      if (event.type === "connected") {
        connectionId = event.connectionId;
        report();
        return Deferred.succeed(ready, undefined).pipe(Effect.asVoid);
      }
      const { request } = event;
      return Effect.tryPromise({ try: () => execute(request), catch: toOperationError }).pipe(
        Effect.match({
          onSuccess: (result) => ({ ok: true as const, result }),
          onFailure: (e) => ({
            ok: false as const,
            error: {
              _tag: e.tag,
              message: e.message,
              ...(e.detail === undefined ? {} : { detail: e.detail }),
            },
          }),
        }),
        Effect.flatMap((outcome) =>
          broker.respond({
            clientId,
            connectionId: event.connectionId,
            requestId: request.requestId,
            ...outcome,
          }),
        ),
        Effect.ignore,
        Effect.forkScoped,
        Effect.asVoid,
      );
    }),
    Effect.forkScoped,
  );
  yield* Deferred.await(ready);
  const attachViewer: ServerBrowser["Service"]["attachViewer"] = Effect.fn(
    "GeckoBrowser.attachViewer",
  )(function* (input) {
    let t = tabs.get(key(input));
    if (!t) {
      const { sessions } = yield* manager.list({ threadId: ThreadId.make(input.threadId) });
      const current = sessions.find(
        (s) => s.tabId === input.tabId && s.runtime === "server" && !s.automationOwner,
      );
      if (!current) return yield* new ServerBrowserTabNotFoundError(input);
      t = ensure(current);
    }
    yield* Effect.promise(() => t.initialized);
    if (t.control.signal.aborted) return yield* new ServerBrowserTabNotFoundError(input);
    if (!input.gecko)
      return yield* new ServerBrowserLaunchError({
        cause: new Error("Firefox requires render=gecko-v1."),
      });
    const output = yield* Queue.make<ServerBrowserViewerOutput>({
      capacity: 64,
      strategy: "dropping",
    });
    const id = crypto.randomUUID();
    const viewer: Viewer = {
      id,
      canOperate: input.canOperate,
      push: (value) => {
        if (!Queue.offerUnsafe(output, value)) fork(Queue.shutdown(output));
      },
    };
    const { control } = t;
    const live = () => t.viewers.has(viewer) && !control.signal.aborted;
    if (
      input.canOperate &&
      control.agentId === null &&
      control.controller === null &&
      !control.isPrivate
    )
      yield* Effect.tryPromise({
        try: () => control.take(id),
        catch: (cause) => new ServerBrowserLaunchError({ cause }),
      });
    t.viewers.add(viewer);
    t.broadcast();
    report();
    yield* Effect.addFinalizer(() =>
      Effect.promise(async () => {
        t.viewers.delete(viewer);
        await control.disconnect(id);
        t.broadcast();
        report();
      }),
    );
    const handle = async (raw: unknown) => {
      if (!live() || !raw || typeof raw !== "object") return;
      const m = raw as Record<string, unknown>;
      if (input.canOperate && (m.type === "takeControl" || m.type === "releaseControl")) {
        const change =
          m.type === "takeControl" ? control.take(id, m.private === true) : control.release(id);
        t.broadcast();
        try {
          await change;
        } finally {
          t.broadcast();
        }
        return;
      }
      if (
        m.type !== "gecko" ||
        typeof m.id !== "number" ||
        !Number.isSafeInteger(m.id) ||
        m.id <= 0
      )
        return;
      const generation = m.receivedGeneration ?? t.generation();
      const valid = () => live() && generation === t.generation();
      const visible = () => valid() && (!control.isPrivate || control.controller === id);
      const controlled = input.canOperate && control.controller === id;
      const command = viewerCommand(m.command, controlled);
      let data: Buffer = refused;
      if (command && visible()) {
        if (!controlled) command.viewportOnly = true;
        const work = async () => {
          if (!visible()) throw changed();
          return (await t.send(command)).packet;
        };
        try {
          data = await (controlled ? control.human(id, work) : control.observe(work));
        } catch {
          data = refused;
        }
      }
      viewer.push({
        _tag: "gecko",
        id: m.id,
        data: visible() ? data : refused,
        valid,
      });
    };
    return {
      output,
      geckoGeneration: (op) => (t.socket.disconnected && op !== "attach" ? -1 : t.generation()),
      input: (raw: unknown) =>
        Effect.tryPromise({ try: () => handle(raw), catch: toOperationError }),
      setPaused: () => Effect.void,
      setFrameCap: () => Effect.void,
    };
  });
  return {
    attachViewer,
    answerFileChooser: () => Effect.succeed(false),
    openDownload: () => Effect.succeed(Option.none()),
    downloadLink: () => Effect.fail(unsupported()),
    clearProfile: (profileId: string) =>
      Effect.fail(new PreviewClearProfileError({ profileId, cause: unsupported() })),
    profileReporter: Effect.succeed(() => Effect.void),
  } satisfies ServerBrowser["Service"];
});
