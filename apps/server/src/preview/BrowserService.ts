import {
  CommandId,
  EnvironmentPortTarget,
  isLiveSubagentShell,
  type OrchestrationV2ThreadShell,
  type PreviewRequestTakeoverInput,
  type RemoteBrowserDescriptor,
  RunId,
  SERVER_BROWSER_AUTOMATION_CLIENT_ID as clientId,
  ThreadId,
  type EnvironmentId,
  type PreviewAutomationRequest as Request,
  type PreviewAutomationStatus,
} from "@seszat/contracts";
import { isLoopbackUrl, normalizePreviewUrl } from "@seszat/shared/preview";
import { Effect, Schema, Stream } from "effect";
import { authorizeOwnerBrowser } from "../mcp/BrowserTabs.ts";
import type { McpThreadInvocationScope } from "../mcp/McpInvocationContext.ts";
import { PreviewAutomationBroker } from "../mcp/PreviewAutomationBroker.ts";
import { ThreadManagementService } from "../orchestration-v2/ThreadManagementService.ts";
import {
  browserCatalog,
  browserOrigin,
  controls,
  isDevOrigin,
  origin,
  navStatus,
  type Tab,
} from "./BrowserCatalog.ts";
import { BrowserRefused, connectBrowser, LostReply, TabClosed } from "./BrowserConnection.ts";
import {
  type BrowserDevTunnel,
  normalizeDevServerPath,
  openBrowserDevTunnel,
} from "./BrowserDevTunnel.ts";
import { browserDownloads } from "./BrowserDownloads.ts";
import {
  changed,
  geckoAutomation,
  geckoFeatures,
  missing,
  serveGeckoAutomation,
  unsupported,
  viewport,
} from "./GeckoAutomation.ts";
import { pageRequests, type Command } from "@seszat/sdk/gecko";
import { PreviewManager } from "./Manager.ts";
import { PreviewTunnel } from "./PreviewTunnel.ts";
import { type ServerBrowser, ServerBrowserTabNotFoundError } from "./ServerBrowser.ts";
import { BrowserControlInterrupted } from "./SessionControl.ts";
import { isWalkableSubagent, resolveSharedPreviewThreadId } from "./SharedThreadScope.ts";

type Channel = ReturnType<typeof connectBrowser>;
type Binding = { run: RunId; channel: Channel };
const MAX_DEV_TUNNELS = 36;
const isPortTarget = Schema.is(EnvironmentPortTarget);
const offline = () => new Error("Browser is offline. Reconnect and check preview_status.");
const inactive = () => new BrowserControlInterrupted({ reason: "interrupted" });
const publicOnly = () =>
  unsupported(
    "Remote Firefox opens public HTTPS pages, or HTTP dev servers on a new tab when supported. For a development server on this host, call preview_open with target:{kind:'environment-port',port} and no tabId.",
  );
const devNavigateUnsupported = () =>
  unsupported(
    "Remote Firefox cannot navigate a tab to an environment-port or loopback URL. Call preview_open without tabId to open a dev server in a new tab, or navigate within a dev-server tab using its http://nostreka-....localhost:<port> URL.",
  );
const devExistingTabUnsupported = () =>
  unsupported(
    "Remote Firefox opens a development server only in a new tab. Call preview_open without tabId.",
  );
const devHttpsUnsupported = () =>
  unsupported("Remote Firefox tunnels only HTTP development servers, not HTTPS loopback.");
const held = () => new BrowserControlInterrupted({ reason: "humanControl" });

function passkeyStatus(tab?: Tab) {
  const passkey = tab && controls(tab) ? tab.automation?.scene.passkey : undefined;
  const message =
    "This page waits for the owner's passkey or security key. Ask them to take over this tab in Nostreka on their computer. You cannot answer it.";
  return passkey ? { passkey: { url: passkey.url, message } } : {};
}

// A tab that a page has just opened belongs to the agent before it can act there.
const agentTab = (t: Tab) => controls(t.state === "opening" ? { ...t, state: "live" } : t);

function status(tabs: Tab[], selected?: Tab): PreviewAutomationStatus {
  const entry = (t: Tab) => ({
    tabId: t.descriptor.tab,
    visible: false,
    url: t.record && !t.record.private ? (t.automation?.scene.url ?? origin(t)) : null,
    ownedByCaller: agentTab(t),
    owner: agentTab(t) ? ("agent" as const) : ("human" as const),
    ...(t.record?.opener ? { openerTabId: t.record.opener } : {}),
  });
  return {
    available: true,
    visible: false,
    viewport: viewport(selected?.automation?.scene),
    tabId: selected?.descriptor.tab ?? null,
    url: selected ? entry(selected).url : null,
    title:
      selected?.record && !selected.record.private
        ? (selected.automation?.scene.title ?? selected.record.title)
        : null,
    loading: !!selected?.automation?.scene.loading || selected?.state === "opening",
    ...(selected && controls(selected) ? pageRequests(selected.automation?.scene ?? {}) : {}),
    ...passkeyStatus(selected),
    ...(selected?.record
      ? {
          control: {
            owner: entry(selected).owner,
            ownedByCaller: agentTab(selected),
            generation: selected.record.generation,
          },
        }
      : {}),
    tabs: tabs.filter((t) => t.record).map(entry),
  };
}

export const makeBrowserService = Effect.fn("BrowserService.make")(function* (
  environment: EnvironmentId,
  path: string,
  dir: string,
  servedPort?: number,
) {
  const broker = yield* PreviewAutomationBroker;
  const manager = yield* PreviewManager;
  const threads = yield* ThreadManagementService;
  const tunnel = yield* PreviewTunnel;
  const serviceScope = yield* Effect.scope;
  const run = Effect.runPromiseWith(yield* Effect.context<never>());
  const catalog = yield* Effect.promise(() => browserCatalog(dir, environment));
  const downloads = yield* browserDownloads;
  let channel: Channel | undefined;
  let connectionId: string;
  let stopped = false;
  const active = new Map<ThreadId, Binding>();
  const cancelling = new Map<ThreadId, Promise<void>>();
  const queue = new Map<ThreadId, Promise<void>>();
  const devTunnels = new Map<string, BrowserDevTunnel>();
  const inFlightDevTunnels = new Set<BrowserDevTunnel>();

  function closeDevTunnel(tabId: string) {
    const entry = devTunnels.get(tabId);
    if (!entry) return;
    devTunnels.delete(tabId);
    void entry.close();
  }
  function closeThreadDevTunnels(thread: ThreadId) {
    for (const [tabId, entry] of devTunnels) {
      if (entry.threadId === thread) closeDevTunnel(tabId);
    }
  }
  function closeAllDevTunnels() {
    for (const entry of inFlightDevTunnels) void entry.close();
    inFlightDevTunnels.clear();
    for (const tabId of devTunnels.keys()) closeDevTunnel(tabId);
  }
  function checkDevTab(tab: Tab, sceneUrl?: string) {
    const tabId = tab.descriptor.tab;
    const entry = devTunnels.get(tabId);
    if (!entry) return;
    const record = tab.record;
    if (entry.isClosed() || tab.state === "expired" || record?.private) {
      closeDevTunnel(tabId);
      return;
    }
    if (!record) return;
    const matchOrigin = (reported: string) => {
      if (!isDevOrigin(reported)) return false;
      const parsed = browserOrigin(reported)!;
      if (entry.origin === null) entry.origin = parsed;
      return entry.origin === parsed;
    };
    if (record.origin !== null) {
      if (!matchOrigin(record.origin)) {
        closeDevTunnel(tabId);
        return;
      }
    } else if (tab.state === "live" && entry.origin !== null) {
      closeDevTunnel(tabId);
      return;
    }
    if (typeof sceneUrl === "string" && sceneUrl.length > 0 && !matchOrigin(sceneUrl)) {
      closeDevTunnel(tabId);
    }
  }
  function syncDevTunnels() {
    for (const tabId of devTunnels.keys()) {
      const tab = catalog.tabs.get(tabId);
      if (!tab || tab.state === "expired") {
        closeDevTunnel(tabId);
        continue;
      }
      checkDevTab(tab, tab.automation?.scene.url);
    }
  }

  // A tab can outlive a provider run and even the server. Look up its question on the
  // owning thread, never the parent where the tab happens to be displayed.
  const refreshExpired = new Set<ThreadId>();
  const ownerHoldingPage = new Set<ThreadId>();
  async function readWaitingPages(thread: ThreadId) {
    const shell = await run(threads.getThreadShell(thread));
    if (!shell?.pendingRuntimeRequest) return [];
    const { turnItems } = await run(
      threads.getThreadRecords(thread, ["turnItems"], {
        turnItemTypes: ["user_input_request"],
        turnItemStatuses: ["waiting"],
      }),
    );
    return turnItems.flatMap((item) =>
      item.type === "user_input_request" && item.page
        ? [{ requestId: item.requestId, tabId: item.page.tabId }]
        : [],
    );
  }

  // A transient store failure must not stop Browser actions or keep a closed row around.
  // Never log the exception, which can include the question.
  async function waitingPages(thread: ThreadId) {
    try {
      return await readWaitingPages(thread);
    } catch {
      await run(Effect.logWarning("Could not read waiting Browser questions", { thread }));
      return undefined;
    }
  }

  async function reconcilePages(thread: ThreadId, tabs: Tab[]) {
    // Once only expired rows remain, remember which threads still need polling. On
    // restart the first refresh of the saved descriptors rebuilds this set.
    if (tabs.length && tabs.every((tab) => tab.state === "expired")) {
      if ((await waitingPages(thread))?.length !== 0) refreshExpired.add(thread);
      else refreshExpired.delete(thread);
      return;
    }
    refreshExpired.delete(thread);
    const replacements = new Map<string, RemoteBrowserDescriptor>();
    for (const tab of tabs) {
      if (tab.state === "live" && tab.record?.replaces)
        replacements.set(tab.record.replaces, tab.descriptor);
    }
    if (
      !replacements.size &&
      !tabs.some((tab) => tab.record?.controller === "owner" || tab.record?.returned)
    )
      return;
    const pages = await waitingPages(thread);
    if (!pages) return;
    for (const page of pages) {
      const { requestId, tabId } = page;
      // A single catalog can contain several generations in any order.
      const seen = new Set([tabId]);
      let target = replacements.get(tabId);
      while (target && replacements.has(target.tab) && !seen.has(target.tab)) {
        seen.add(target.tab);
        target = replacements.get(target.tab);
      }
      if (!target || seen.has(target.tab)) continue;
      try {
        await run(
          threads.dispatch({
            type: "page_request.move",
            commandId: CommandId.make(crypto.randomUUID()),
            threadId: thread,
            requestId,
            fromTabId: tabId,
            remoteBrowser: target,
          }),
        );
        page.tabId = target.tab;
      } catch {
        await run(Effect.logWarning("Could not move a reopened tab’s page request", { requestId }));
      }
    }
    for (const { requestId, tabId } of pages) {
      const tab = tabs.find((t) => t.descriptor.tab === tabId);
      if (tab?.state !== "live" || !tab.record) continue;
      if (tab.record.controller === "owner") {
        ownerHoldingPage.add(thread);
        continue;
      }
      if (!controls(tab) || tab.record.returned !== requestId) continue;
      // Browser authenticates this hand-back and keeps the receipt across reconnects.
      // Retry with a fresh command id: dispatch also remembers rejected commands.
      await run(
        threads.dispatch({
          type: "page_request.return",
          commandId: CommandId.make(crypto.randomUUID()),
          threadId: thread,
          requestId,
          tabId,
        }),
      ).catch(() =>
        run(Effect.logWarning("Could not answer a returned page request", { requestId })),
      );
    }
  }

  async function dismissPage({ thread, tab }: RemoteBrowserDescriptor) {
    for (const item of (await waitingPages(thread)) ?? []) {
      if (item.tabId !== tab) continue;
      await run(
        threads.dispatch({
          type: "thread.user-input.dismiss",
          commandId: CommandId.make(`close:${item.requestId}`),
          threadId: thread,
          requestId: item.requestId,
        }),
      ).catch(() =>
        run(
          Effect.logWarning("Could not dismiss a closed tab’s page request", {
            requestId: item.requestId,
          }),
        ),
      );
    }
  }

  // The parent of a deleted subagent can no longer be looked up, so find the row by its tab.
  async function dropRow(descriptor: RemoteBrowserDescriptor) {
    const { tab: tabId, thread } = descriptor;
    closeDevTunnel(tabId);
    await dismissPage(descriptor);
    await downloads.discard(tabId);
    const { sessions } = await run(manager.list({}));
    const row = sessions.find(({ remoteBrowser: r }) => r?.tab === tabId && r.thread === thread);
    if (row) await run(manager.close({ threadId: ThreadId.make(row.threadId), tabId }));
  }
  const projected = new Set<ThreadId>();
  async function project(thread: ThreadId, hasPendingRequest?: boolean) {
    const tabs = catalog.owned(thread);
    if (tabs.length) projected.add(thread);
    else projected.delete(thread);
    const threadId = await run(resolveSharedPreviewThreadId(thread, threads.getThreadShell));
    ownerHoldingPage.delete(thread);
    if (hasPendingRequest === false) refreshExpired.delete(thread);
    else await reconcilePages(thread, tabs);
    for (const descriptor of catalog.takeClosed(thread)) await dropRow(descriptor);
    for (const tab of tabs) {
      // Late work must not bring back tabs that a switch to Chromium has removed.
      if (stopped) return threadId;
      // The page left this thread while an earlier row was written.
      if (catalog.tabs.get(tab.descriptor.tab) !== tab) continue;
      await run(
        manager.projectRemote({
          threadId,
          remoteBrowser: tab.descriptor,
          remoteBrowserState: tab.state,
          remoteController: tab.record?.controller,
          navStatus: navStatus(tab),
        }),
      );
    }
    await run(
      broker.focusHost({
        clientId,
        environmentId: environment,
        connectionId,
        focused: true,
        liveTabs: Array.from(catalog.tabs.values(), ({ descriptor: d }) => ({
          threadId: d.thread,
          tabId: d.tab,
          visible: false,
        })),
      }),
    );
    return threadId;
  }
  const knownThreads = () => new Set(Array.from(catalog.tabs.values(), (t) => t.descriptor.thread));
  function connect(thread: ThreadId, run: RunId | null) {
    if (stopped) throw offline();
    if (!channel)
      channel = connectBrowser(path, environment, { thread, run }, () => {
        channel = undefined;
        active.clear();
        closeAllDevTunnels();
        catalog.offline();
        if (!stopped) for (const id of projected) void project(id).catch(() => {});
      });
    return channel;
  }
  const probeDevServers = (scope: McpThreadInvocationScope) =>
    Effect.promise(async () => {
      if (stopped) return false;
      const existing = channel;
      if (existing) {
        try {
          await existing.ready;
          return existing === channel && existing.devServers;
        } catch {
          return false;
        }
      }
      const thread = scope.thread.threadId;
      const runId = scope.thread.previewExecutor?.runId ?? null;
      try {
        const socket = connect(thread, runId);
        await socket.ready;
        return socket === channel && socket.devServers;
      } catch {
        return false;
      }
    });

  // Retire authority immediately, independently of any in-flight Gecko command.
  // A successor waits for the host's ordered cancellation or a dead channel.
  function end(thread: ThreadId, previousRun?: RunId) {
    const binding = active.get(thread);
    if (!binding || (previousRun && binding.run !== previousRun)) return cancelling.get(thread);
    active.delete(thread);
    for (const t of catalog.owned(thread)) t.automation = undefined;
    const pending = binding.channel
      .send({ op: "run", thread, run: null, previousRun: binding.run })
      .then(
        () => {},
        () => binding.channel.close(),
      )
      .finally(() => cancelling.delete(thread));
    cancelling.set(thread, pending);
    return pending;
  }
  yield* threads.streamDomainEvents.pipe(
    Stream.runForEach((event) =>
      Effect.sync(() => {
        if (
          event.type === "run.updated" &&
          ["completed", "failed", "cancelled", "interrupted", "rolled_back"].includes(
            event.payload.status,
          )
        )
          void end(event.threadId, event.payload.id);
        if (
          event.type === "thread.deleted" ||
          event.type === "thread.archived" ||
          event.type === "thread.settled"
        )
          void end(event.threadId);
      }),
    ),
    Effect.catch(() =>
      Effect.sync(() => {
        stopped = true;
        closeAllDevTunnels();
        channel?.close();
      }),
    ),
    Effect.forkScoped,
  );
  yield* Effect.addFinalizer(() =>
    Effect.sync(() => {
      stopped = true;
      closeAllDevTunnels();
      channel?.close();
    }),
  );

  let queued = 0;
  function enqueue<A>(thread: ThreadId, task: () => Promise<A>) {
    if (queued >= 64) return Promise.reject<A>(new Error("Browser is busy."));
    queued++;
    const operation = (queue.get(thread) ?? Promise.resolve()).then(task);
    const tail = operation
      .then(
        () => {},
        () => {},
      )
      .finally(() => {
        queued--;
        if (queue.get(thread) === tail) queue.delete(thread);
      });
    queue.set(thread, tail);
    return operation;
  }
  async function check(req: Request) {
    if (stopped || !(await run(broker.isBrowserRequestCurrent(req.requestId)))) throw inactive();
  }
  async function bind(req: Request) {
    const { threadId: thread, runId: run } = req;
    if (!run) throw inactive();
    await check(req);
    const old = active.get(thread);
    if (old?.run === run) return old;
    await end(thread);
    const socket = connect(thread, run);
    await socket.ready;
    await check(req);
    const binding = { run, channel: socket };
    active.set(thread, binding);
    try {
      await socket.send({ op: "run", thread, run });
    } catch (error) {
      if (active.get(thread) === binding) active.delete(thread);
      throw error;
    }
    return binding;
  }

  async function execute(req: Request) {
    const { operation, threadId: thread } = req;
    const deadline = performance.now() + req.timeoutMs;
    const input = req.input as Record<string, unknown>;
    const open = operation === "open";
    const read = operation === "status" || operation === "snapshot";
    if (open && input.profileId !== undefined)
      throw unsupported("Remote Firefox has no server profiles. Omit profileId.");
    const target = input.target as { kind?: string; url?: string } | undefined;
    let devRequest: { readonly port: number; readonly path: string } | undefined;
    let url: string | undefined;
    if (open || operation === "navigate") {
      if (target !== undefined) {
        if (target.kind === "url" && typeof target.url === "string") {
          url = normalizePreviewUrl(target.url);
        } else if (isPortTarget(target)) {
          if (operation === "navigate") throw devNavigateUnsupported();
          if (target.protocol !== undefined && target.protocol !== "http")
            throw devHttpsUnsupported();
          if (req.tabIdExplicit === true) throw devExistingTabUnsupported();
          const devPath = normalizeDevServerPath(target.path);
          if (devPath === null) throw unsupported("Invalid development server path.");
          devRequest = { port: target.port, path: devPath };
        } else {
          throw operation === "navigate" ? devNavigateUnsupported() : publicOnly();
        }
      } else if (typeof input.url === "string") {
        url = normalizePreviewUrl(input.url);
      }
      if (url !== undefined) {
        const parsed = URL.parse(url);
        if (parsed?.protocol === "https:") {
          // Public HTTPS page.
        } else if (isDevOrigin(url)) {
          // Allowed only when targeting an existing tab with the exact same dev origin.
        } else if (
          parsed?.protocol === "http:" &&
          isLoopbackUrl(parsed) &&
          !parsed.hostname.endsWith(".localhost")
        ) {
          if (operation === "navigate") throw devNavigateUnsupported();
          if (req.tabIdExplicit === true) throw devExistingTabUnsupported();
          if (parsed.username !== "" || parsed.password !== "") throw publicOnly();
          const devPort = Number(parsed.port) || 80;
          const devPath = normalizeDevServerPath(parsed.pathname + parsed.search + parsed.hash);
          if (devPath === null) throw unsupported("Invalid development server path.");
          devRequest = { port: devPort, path: devPath };
          url = undefined;
        } else {
          throw publicOnly();
        }
      }
    }
    const freshDevOpen = devRequest !== undefined;
    const submitted = channel;
    // Opening an address must not navigate the person's own page unless the agent names it.
    const reusable = (t: Tab) => !open || !t.personal || req.tabIdExplicit === true;
    const requested = (tabs: Tab[]) =>
      freshDevOpen
        ? undefined
        : tabs.some((t) => t.descriptor.tab === req.tabId && !reusable(t))
          ? undefined
          : req.tabId;
    const previouslyAvailable = catalog.owned(thread).filter((t) => t.state !== "expired");
    const priorId = requested(previouslyAvailable);
    const candidates = previouslyAvailable.filter(reusable);
    const prior = freshDevOpen
      ? undefined
      : priorId
        ? candidates.find((t) => t.descriptor.tab === priorId)
        : candidates.length === 1 && !(open && input.reuseExistingTab === false)
          ? candidates[0]
          : undefined;
    const generation = prior?.record?.generation;
    return enqueue(thread, async () => {
      const binding = await bind(req);
      const { channel: socket, run: runId } = binding;
      const scope = { thread, run: runId };
      const current = async () => {
        await check(req);
        if (active.get(thread) !== binding || socket !== channel) throw inactive();
      };
      const send = async (request: Omit<Parameters<Channel["send"]>[0], "thread" | "run">) => {
        await current();
        const reply = await socket.send({ ...request, ...scope }, deadline - performance.now());
        await current();
        return reply;
      };
      try {
        if (freshDevOpen && !socket.devServers) throw publicOnly();
        const { meta } = await send({ op: "catalog" });
        const online = catalog.reconcile(thread, meta);
        syncDevTunnels();
        for (const t of previouslyAvailable) {
          if (t.state === "expired") await downloads.discard(t.descriptor.tab);
        }
        const group = await project(thread);
        await catalog.flush();
        const all = catalog.owned(thread);
        const available = all.filter((t) => t.state !== "expired" && reusable(t));
        const wanted = requested(all);
        let tab = wanted ? all.find((t) => t.descriptor.tab === wanted) : undefined;
        if (wanted && (!tab || tab.state === "expired")) throw missing();
        if (!freshDevOpen && !wanted && (!open || input.reuseExistingTab !== false)) {
          if (available.length > 1 && operation !== "status")
            throw new BrowserControlInterrupted({ reason: "tabRequired" });
          tab = available.find(controls) ?? available.find((t) => t.record) ?? available[0];
        }
        if (tab?.state === "offline") throw offline();
        if (!tab) {
          if (operation === "status") return { ...status(all), available: online };
          if (!open || req.pageGuard) throw missing();
          if (prior || (submitted && submitted !== socket)) throw changed();
          if (url !== undefined && isDevOrigin(url)) throw devNavigateUnsupported();
          let devTunnel: BrowserDevTunnel | undefined;
          if (devRequest) {
            if (devTunnels.size + inFlightDevTunnels.size >= MAX_DEV_TUNNELS)
              throw new Error("Too many open development server tabs.");
            devTunnel = await run(
              openBrowserDevTunnel({
                tunnel,
                port: devRequest.port,
                servedPort,
                threadId: thread,
                parentScope: serviceScope,
              }),
            );
            inFlightDevTunnels.add(devTunnel);
          }
          let reply: Awaited<ReturnType<typeof send>>;
          try {
            reply = await send({
              op: "open",
              ...(devTunnel && devRequest
                ? { dev: { ...devRequest, socket: devTunnel.socketPath } }
                : url
                  ? { url }
                  : {}),
            });
            tab = catalog.accept(thread, reply.meta.record);
          } catch (error) {
            await devTunnel?.close();
            throw error;
          } finally {
            if (devTunnel) inFlightDevTunnels.delete(devTunnel);
          }
          if (devTunnel && !devTunnel.isClosed()) {
            devTunnels.set(tab.descriptor.tab, devTunnel);
            checkDevTab(tab, reply.meta.url);
          }
          await catalog.flush();
          if (controls(tab)) {
            tab.automation = geckoAutomation(tab.descriptor.tab, crypto.randomUUID() + "-");
            tab.automation.update({ op: "go" }, reply.meta);
          }
        } else {
          const t = tab;
          if (url !== undefined && isDevOrigin(url)) {
            const activeDevOrigin =
              devTunnels.get(t.descriptor.tab)?.origin ??
              (isDevOrigin(origin(t)) ? origin(t) : null);
            if (!activeDevOrigin || browserOrigin(url) !== activeDevOrigin)
              throw devNavigateUnsupported();
          }
          if (
            !read &&
            (submitted !== socket || !prior || prior !== t || t.record?.generation !== generation)
          )
            throw changed();
          if (t.state === "opening" && operation !== "status")
            throw new Error("Browser tab is opening.");
          if (!controls(t) && (operation !== "status" || req.pageGuard)) throw held();
          const { browser, worker, tab: tabId } = t.descriptor;
          const identity = { browser, worker, tab: tabId, generation: t.record!.generation };
          if (operation === "close") {
            if (req.pageGuard) throw unsupported();
            if (t.personal)
              throw unsupported("This is the owner's own page. Leave it open for them.");
            const { meta } = await send({ op: "close", ...identity });
            if (meta.closed !== true || meta.tab !== tabId)
              throw new Error("Browser did not confirm closure.");
            closeDevTunnel(tabId);
            await dismissPage(t.descriptor);
            catalog.discard(t);
            await downloads.discard(tabId);
            await catalog.flush();
            await run(manager.close({ threadId: group, tabId }));
            await project(thread);
            return {};
          }
          if (controls(t)) {
            const automation = (t.automation ??= geckoAutomation(tabId, crypto.randomUUID() + "-"));
            const commandReply = async (command: Command) => {
              const reply = await send({ op: "command", ...identity, command });
              catalog.accept(thread, reply.meta.record, t);
              checkDevTab(t, reply.meta.url);
              if (!controls(t) || t.record?.generation !== identity.generation) {
                await project(thread);
                throw inactive();
              }
              return reply;
            };
            if (operation === "requestTakeover") {
              const {
                instruction,
                locator,
                kind,
                private: privacy,
              } = req.input as PreviewRequestTakeoverInput;
              const target =
                locator === undefined ? undefined : automation.snapshotTarget(locator, runId);
              let site = origin(t);
              let field: string | undefined;
              if (target || kind) {
                // A broker can hide the worker's hello. Only an unsupported command
                // falls back to the catalog origin, without an outline.
                try {
                  const { meta } = await commandReply(
                    target ? { op: "keep", ...target } : { op: "keep", kind },
                  );
                  site = browserOrigin(meta.origin);
                  if (typeof meta.kept === "string") field = meta.kept.trim() || undefined;
                } catch (error) {
                  if (!(error instanceof BrowserRefused)) throw error;
                  if (error.code === "moved" || error.code === "changed") {
                    if (target) throw changed();
                    throw unsupported("Browser could not prepare the page request.");
                  }
                  if (error.code !== "request") throw error;
                }
              }
              if (!site) throw unsupported("Open a page in remote Firefox before asking for help.");
              await current();
              await run(
                threads.dispatch({
                  type: "page_request.record",
                  commandId: CommandId.make(crypto.randomUUID()),
                  threadId: thread,
                  runId,
                  instruction,
                  page: {
                    tabId,
                    remoteBrowser: t.descriptor,
                    origin: site,
                    step: kind ?? (target ? "field" : "page"),
                    ...(field && { field }),
                    private: privacy ?? kind !== undefined,
                  },
                }),
              );
              // Do not return Browser's keep result or reveal whether a field matched.
              return {};
            }
            let entries: unknown;
            const result = await automation.action(
              operation === "snapshot"
                ? { ...req, input: { ...input, pixelsRequired: input.pixelsRequired === true } }
                : req,
              async (command) => {
                const list = operation === "status" && command.op === "inspect";
                const reply = await commandReply(
                  list ? { ...command, includeDownloads: true } : command,
                );
                if (list) entries = reply.meta.downloads;
                automation.update(command, reply.meta);
                checkDevTab(t, reply.meta.url);
                return reply;
              },
            );
            if (entries !== undefined) {
              const saved = await downloads.sync(
                tabId,
                entries,
                deadline,
                async (download, offset) =>
                  (await commandReply({ op: "download", download, offset })).pixels,
              );
              await project(thread);
              await current();
              return { ...status(all, t), downloads: saved };
            }
            if (!open && !["navigate", "status", "dialog"].includes(operation)) {
              await project(thread);
              await current();
              return result;
            }
          }
        }
        await project(thread);
        await current();
        if (open && (input.open ?? input.show) !== false)
          await run(
            manager.requestReveal({
              threadId: group,
              tabId: tab.descriptor.tab,
              force: (input.open ?? input.show) === true,
            }),
          );
        return status(catalog.owned(thread), tab);
      } catch (error) {
        if (prior) prior.automation = undefined;
        // Only this tab is gone. The others stay as they are.
        // The person can also end an invitation during an action.
        const refused = error instanceof BrowserRefused;
        if (refused && (error.code === "revoked" || error.code === "expired") && prior)
          closeDevTunnel(prior.descriptor.tab);
        if (error instanceof TabClosed || (refused && prior?.personal)) await refresh(thread);
        else if (refused) {
          catalog.offline(thread);
          await project(thread);
        }
        if (error instanceof LostReply) {
          // Recover disposition only. An unknown write is never retried.
          const replacement = await bind(req).catch(() => undefined);
          if (!replacement || replacement !== active.get(thread)) throw error;
          const outcome = await replacement.channel
            .send({
              ...scope,
              op: "outcome",
              ref: error.id,
              ...(prior
                ? {
                    browser: prior.descriptor.browser,
                    worker: prior.descriptor.worker,
                    tab: prior.descriptor.tab,
                  }
                : {}),
            })
            .catch(() => undefined);
          await check(req);
          if (replacement !== active.get(thread)) throw error;
          const snapshot = await replacement.channel
            .send({ ...scope, op: "catalog" })
            .catch(() => undefined);
          if (!snapshot || replacement !== active.get(thread)) throw error;
          await check(req);
          catalog.reconcile(thread, snapshot.meta);
          syncDevTunnels();
          await catalog.flush();
          await project(thread);
          if (outcome?.meta.disposition === "completed")
            throw new Error(
              "Browser dispatched the request but its reply was lost. Inspect the page before trying again.",
            );
        }
        throw error;
      }
    });
  }

  yield* serveGeckoAutomation(
    environment,
    {
      personalBrowser: true,
      authorize: authorizeOwnerBrowser(threads.getThreadShell, "browser"),
      devServers: () => channel?.devServers === true,
      probeDevServers,
    },
    execute,
    (id) => {
      connectionId = id;
    },
  );

  // How to close the tabs of an idle thread, if at all. A deleted thread has no shell.
  // A subagent's tabs belong to its parent's conversation. Settling keeps the tabs of a
  // thread that still works or waits for an answer, or whose parent below the settled one does.
  async function cleanup(shell: OrchestrationV2ThreadShell | null) {
    if (shell?.activeRunId) return undefined;
    let busy = false;
    let op: "closeUnused" | undefined;
    for (let depth = 0; depth < 16; depth++) {
      if (!shell || shell.deletedAt !== null || shell.archivedAt !== null) return "close";
      busy ||= isLiveSubagentShell(shell);
      if (shell.settledAt !== null && !busy) op = "closeUnused";
      if (!isWalkableSubagent(shell)) return op;
      shell = await run(threads.getThreadShell(shell.lineage.parentThreadId!));
    }
    return undefined;
  }
  // Browser may refuse closeUnused because the page is in use or because it is too old to
  // know it. Ask again after ten minutes, or once the tab changed hands or Browser restarted.
  let tick = 0; // Every five seconds.
  const UNUSED_RETRY_TICKS = 120;
  const refusedUnused = new WeakMap<Tab, { generation: number; retryAt: number }>();
  // Browser closes a tab only for a current run, and never one the owner took over
  // or one of their own pages. With closeUnused it also keeps a page with unsaved work.
  async function closeTabs(thread: ThreadId, socket: Channel, op: "close" | "closeUnused") {
    const tabs = catalog.owned(thread).filter((t) => {
      if (!controls(t) || t.personal) return false;
      const refused = op === "closeUnused" ? refusedUnused.get(t) : undefined;
      return !refused || refused.generation !== t.record!.generation || tick >= refused.retryAt;
    });
    if (!tabs.length) return;
    const runId = RunId.make(`close:${crypto.randomUUID()}`);
    await socket.send({ op: "run", thread, run: runId });
    active.set(thread, { run: runId, channel: socket });
    try {
      for (const t of tabs) {
        // The person can come back to a settled thread at any moment.
        if (
          op === "closeUnused" &&
          (await cleanup(await run(threads.getThreadShell(thread)))) !== op
        )
          return;
        const { browser, worker, tab: tabId } = t.descriptor;
        const { generation } = t.record!;
        const identity = { browser, worker, tab: tabId, generation };
        const reply = await socket.send({ op, thread, run: runId, ...identity }).catch((error) => {
          if (op === "closeUnused" && error instanceof BrowserRefused) return undefined;
          throw error;
        });
        if (reply?.meta.closed !== true || reply.meta.tab !== tabId) {
          if (op === "closeUnused")
            refusedUnused.set(t, { generation, retryAt: tick + UNUSED_RETRY_TICKS });
          continue;
        }
        closeDevTunnel(tabId);
        catalog.discard(t);
        await dropRow(t.descriptor);
      }
    } finally {
      await end(thread);
    }
  }

  // The host currently has no push events. Refresh owner rows without capturing a frame.
  async function refresh(thread: ThreadId) {
    const shell = await run(threads.getThreadShell(thread));
    if (
      !shell ||
      shell.ownerSubject != null ||
      shell.linkOrigin !== undefined ||
      shell.delegatedFrom != null
    ) {
      ownerHoldingPage.delete(thread);
      closeThreadDevTunnels(thread);
      if (shell) return;
    }
    const closing = await cleanup(shell);
    const known = catalog.owned(thread).length > 0;
    // The person can still invite a settled thread to a page.
    if (closing === "close" && !known) return;
    let binding = active.get(thread);
    if (
      binding &&
      (binding.run !== shell?.activeRunId || shell.settledAt !== null || shell.archivedAt !== null)
    ) {
      await end(thread);
      binding = undefined;
    }
    const runId = binding?.run ?? null;
    const socket = connect(thread, runId);
    try {
      await socket.ready;
      const { meta } = await socket.send({ op: "catalog", thread, run: runId });
      if (socket !== channel || binding !== active.get(thread)) return;
      catalog.reconcile(thread, meta);
      syncDevTunnels();
      if (closing) await closeTabs(thread, socket, closing);
      await catalog.flush();
    } catch {
      catalog.offline(thread);
    }
    if (!known && !catalog.owned(thread).length) return;
    if (shell) await project(thread, !!shell.pendingRuntimeRequest);
    else for (const descriptor of catalog.takeClosed(thread)) await dropRow(descriptor);
  }
  // Only a question on a tab in the person's hands needs the shorter interval.
  yield* Effect.promise(async () => {
    const regular = tick++ % 3 === 0;
    for (const thread of regular ? knownThreads() : [...ownerHoldingPage])
      if (
        !queue.has(thread) &&
        (refreshExpired.has(thread) || catalog.owned(thread).some((t) => t.state !== "expired"))
      )
        await enqueue(thread, () => refresh(thread)).catch(() => {});
  }).pipe(Effect.andThen(Effect.sleep("5 seconds")), Effect.forever, Effect.forkScoped);
  // A client asks right after a page opened a tab, so the person need not wait for the next look.
  // Look for the asked thread even without a tab. The person can have invited it to a page.
  yield* manager.registerBeforeList((threadId) =>
    Effect.promise(async () => {
      for (const thread of new Set([ThreadId.make(threadId), ...knownThreads()])) {
        const shared = await run(resolveSharedPreviewThreadId(thread, threads.getThreadShell));
        if (shared === threadId) await enqueue(thread, () => refresh(thread)).catch(() => {});
      }
    }).pipe(Effect.timeoutOption("5 seconds"), Effect.asVoid),
  );
  // Refresh first to move any waiting question. Forgetting an expired row never ends
  // the wait, even when an older Browser cannot identify the replacement.
  yield* manager.registerBeforeClose((snapshots) =>
    Effect.promise(async () => {
      for (const { remoteBrowser } of snapshots) {
        const tab = remoteBrowser && catalog.tabs.get(remoteBrowser.tab);
        // An invited page can already belong to the thread that is dropping this row.
        if (!tab || tab.descriptor.thread !== remoteBrowser.thread) continue;
        await enqueue(tab.descriptor.thread, async () => {
          await refresh(tab.descriptor.thread);
          if (tab.state !== "expired") return;
          closeDevTunnel(tab.descriptor.tab);
          catalog.discard(tab);
          if (!catalog.owned(tab.descriptor.thread).length)
            refreshExpired.delete(tab.descriptor.thread);
          await catalog.flush();
        }).catch(() => {});
      }
    }),
  );
  return {
    ...geckoFeatures,
    attachViewer: (input) => Effect.fail(new ServerBrowserTabNotFoundError(input)),
  } satisfies ServerBrowser["Service"];
});
