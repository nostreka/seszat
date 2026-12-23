import {
  ThreadId,
  SERVER_BROWSER_AUTOMATION_CLIENT_ID as clientId,
  truncatePreviewTitle,
  type EnvironmentId,
  type PreviewSessionSnapshot,
  type PreviewAutomationRequest as Request,
  type PreviewAutomationStatus,
} from "@seszat/contracts";
import { normalizePreviewUrl } from "@seszat/shared/preview";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import * as Queue from "effect/Queue";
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
import { toOperationError } from "./ServerBrowserPage.ts";
import { BrowserControlInterrupted, SessionControl } from "./SessionControl.ts";
import { sharedServerBrowserAgentId } from "./SharedThreadScope.ts";
import type { Command } from "@seszat/sdk/gecko";
import { connectGecko, viewerCommand } from "./GeckoConnection.ts";

import {
  unsupported,
  missing,
  changed,
  viewport,
  geckoAutomation,
  serveGeckoAutomation,
  geckoFeatures,
} from "./GeckoAutomation.ts";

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
    const viewers = new Set<Viewer>();
    const { scene, invalidate, update, action } = geckoAutomation(s.tabId);
    const socket = connectGecko(path, environmentId, s.threadId, s.tabId, invalidate);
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
      update(command, m);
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
    return {
      ids,
      generation,
      viewers,
      control,
      scene,
      socket,
      broadcast,
      send,
      action: (req: Request, deadline: number) => action(req, (command) => send(command, deadline)),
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
      viewport: viewport(tab?.scene),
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
  yield* serveGeckoAutomation(
    environmentId,
    { authorize: authorizeOwnerBrowser(threads.getThreadShell) },
    execute,
    (id) => {
      connectionId = id;
      report();
    },
  );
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
    ...geckoFeatures,
  } satisfies ServerBrowser["Service"];
});
