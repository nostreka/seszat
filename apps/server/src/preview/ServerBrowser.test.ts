// oxlint-disable effecttsgo/node-builtin-import -- Temporary directories for ServerBrowser test isolation.
import { mkdtemp, rm } from "node:fs/promises";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  EnvironmentId,
  ThreadId,
  type PreviewAutomationError,
  type PreviewAutomationOperation,
  type PreviewAutomationStatus,
  type PreviewTabId,
} from "@seszat/contracts";
import { Context, Effect, Layer } from "effect";
import type { BrowserContext, CDPSession, Page } from "playwright-core";

import { layerTest } from "../config.ts";
import { ServerEnvironment } from "../environment/ServerEnvironment.ts";
import { liveThreadShell, liveThreadsLayer } from "../mcp/McpToolAccess.testkit.ts";
import * as Broker from "../mcp/PreviewAutomationBroker.ts";
import * as DesktopBrowserChannel from "./DesktopBrowserChannel.ts";
import { sharedServerBrowserAgentId } from "./SharedThreadScope.ts";
import * as Manager from "./Manager.ts";
import * as PreviewAgentActivity from "./PreviewAgentActivity.ts";
import { PreviewBrowser } from "./PreviewBrowser.ts";
import * as PreviewTunnel from "./PreviewTunnel.ts";
import { layer, ServerBrowser, ServerBrowserContextsProvider } from "./ServerBrowser.ts";
import * as ServerSettings from "../serverSettings.ts";

const environmentId = EnvironmentId.make("environment");
const threadId = ThreadId.make("thread-1");
const shell = liveThreadShell(threadId);
const runId = shell.activeRunId!;

interface FakePageRecord {
  readonly contextKey: string;
  readonly profileId: string;
  readonly isolationKey: string | undefined;
  readonly navigations: string[];
  readonly emitPopup: (popupUrl: string) => void;
  url: string;
  closed: boolean;
}

const makeFakeContexts = () => {
  const contexts = new Map<
    string,
    {
      readonly key: string;
      readonly profileId: string;
      readonly isolationKey: string | undefined;
      sessionUser: string;
      readonly pages: FakePageRecord[];
      readonly context: BrowserContext;
    }
  >();
  const allPages: FakePageRecord[] = [];

  const getOrCreate = (profileId: string, isolationKey?: string) => {
    const key = JSON.stringify([profileId, isolationKey ?? null]);
    const existing = contexts.get(key);
    if (existing) return existing;

    const state = {
      key,
      profileId,
      isolationKey,
      sessionUser: "anonymous",
      pages: [] as FakePageRecord[],
      context: null as unknown as BrowserContext,
    };

    const makeCdp = (): CDPSession =>
      ({
        on: () => {},
        off: () => {},
        send: async (method: string) =>
          method === "Page.getNavigationHistory" ? { currentIndex: 0, entries: [] } : {},
        detach: async () => {},
      }) as unknown as CDPSession;

    const makePage = (initialUrl = "about:blank"): Page => {
      const listeners = new Map<string, Set<(...args: unknown[]) => void>>();
      const mainFrame = {};
      const record: FakePageRecord = {
        contextKey: key,
        profileId,
        isolationKey,
        navigations: [],
        emitPopup: (popupUrl: string) => {
          const popupPage = makePage(popupUrl);
          for (const fn of listeners.get("popup") ?? []) fn(popupPage);
        },
        url: initialUrl,
        closed: false,
      };
      state.pages.push(record);
      allPages.push(record);

      const page = {
        on: (event: string, fn: (...args: unknown[]) => void) => {
          const set = listeners.get(event) ?? new Set();
          set.add(fn);
          listeners.set(event, set);
        },
        off: (event: string, fn: (...args: unknown[]) => void) => {
          listeners.get(event)?.delete(fn);
        },
        once: (event: string, fn: (...args: unknown[]) => void) => {
          const wrapped = (...args: unknown[]) => {
            listeners.get(event)?.delete(wrapped);
            fn(...args);
          };
          const set = listeners.get(event) ?? new Set();
          set.add(wrapped);
          listeners.set(event, set);
        },
        context: () => state.context,
        mainFrame: () => mainFrame,
        frames: () => [mainFrame],
        url: () => record.url,
        title: async () => {
          const parsed = URL.parse(record.url);
          return `user=${state.sessionUser} @ ${parsed?.pathname ?? record.url}`;
        },
        isClosed: () => record.closed,
        setDefaultTimeout: () => {},
        setDefaultNavigationTimeout: () => {},
        setViewportSize: async () => {},
        emulateMedia: async () => {},
        viewportSize: () => ({ width: 1280, height: 800 }),
        waitForLoadState: async () => {},
        goto: async (targetUrl: string) => {
          record.url = targetUrl;
          record.navigations.push(targetUrl);
          const parsed = URL.parse(targetUrl);
          if (parsed?.pathname === "/login") {
            const user = parsed.searchParams.get("user");
            if (user) state.sessionUser = user;
          }
          return null;
        },
        close: async () => {
          record.closed = true;
          for (const fn of listeners.get("close") ?? []) fn();
        },
      } as unknown as Page;
      return page;
    };

    state.context = {
      on: () => {},
      off: () => {},
      grantPermissions: async () => {},
      newPage: async () => makePage(),
      newCDPSession: async () => makeCdp(),
      pages: () => [],
      close: async () => {
        contexts.delete(key);
      },
    } as unknown as BrowserContext;

    contexts.set(key, state);
    return state;
  };

  return {
    contexts,
    allPages,
    provider: {
      presentAsChrome: () => Promise.resolve(),
      create: () => ({
        contextFor: (profileId: string, isolationKey?: string) =>
          Promise.resolve(getOrCreate(profileId, isolationKey).context),
        scratchPage: () => Promise.reject(new Error("unused")),
        connectDesktopPage: () => Promise.reject(new Error("unused")),
        clearProfile: () => Promise.resolve(),
        close: () => Promise.resolve(),
      }),
    },
  };
};

const setupHarness = Effect.gen(function* () {
  const dir = yield* Effect.acquireRelease(
    Effect.promise(() => mkdtemp("/tmp/sb-profile-")),
    (d) => Effect.promise(() => rm(d, { recursive: true, force: true })),
  );
  const fake = makeFakeContexts();
  const infra = Layer.mergeAll(
    NodeServices.layer,
    NodeCrypto.layer,
    liveThreadsLayer,
    Layer.succeed(PreviewBrowser, {
      executable: Effect.die("unused"),
      installed: Effect.succeedNone,
    }),
    Layer.succeed(ServerEnvironment, {
      getEnvironmentId: Effect.succeed(environmentId),
      getDescriptor: Effect.die("unused"),
    }),
    Layer.succeed(ServerBrowserContextsProvider, fake.provider),
  );
  const configLayer = layerTest(dir, dir).pipe(Layer.provideMerge(infra));
  const deps = Layer.mergeAll(
    Manager.layer,
    Broker.layer,
    DesktopBrowserChannel.layer,
    PreviewAgentActivity.layer,
    PreviewTunnel.layer.pipe(Layer.provide(ServerSettings.layerTest())),
  ).pipe(Layer.provideMerge(configLayer));
  const full = layer.pipe(Layer.provideMerge(deps));
  const services = yield* Layer.build(full);
  const browser = Context.get(services, ServerBrowser);
  const broker = Context.get(services, Broker.PreviewAutomationBroker);

  const reportProfiles = yield* browser.profileReporter;
  yield* reportProfiles({
    profiles: [
      { id: "default", name: "Default", kind: "persistent" },
      { id: "incognito", name: "Incognito", kind: "incognito" },
      { id: "profile-a", name: "Work", kind: "persistent" },
      { id: "profile-b", name: "Personal", kind: "persistent" },
    ],
    defaultProfileId: "default",
  });

  const invoke = <A = PreviewAutomationStatus>(
    operation: PreviewAutomationOperation,
    input: unknown,
    tabId?: PreviewTabId,
    options?: { readonly callerThreadId?: ThreadId; readonly subagent?: boolean },
  ): Effect.Effect<A, PreviewAutomationError> =>
    broker.invoke<A>({
      scope: {
        environmentId,
        thread: {
          threadId: options?.callerThreadId ?? threadId,
          providerSessionId: `ps-${options?.callerThreadId ?? threadId}`,
          providerInstanceId: shell.providerInstanceId,
          subagent: options?.subagent ?? false,
          previewExecutor: { id: runId, runId, isCurrent: Effect.succeed(true) },
        },
        client: undefined,
        issuedAt: 1,
        requestNamespace: "test",
        capabilities: new Set(["preview"] as const),
      },
      sharedThreadId: threadId,
      operation,
      input,
      ...(tabId === undefined ? {} : { tabId }),
    });

  // A client opens the tab. An owner makes it one that an agent already holds.
  const manager = Context.get(services, Manager.PreviewManager);
  const openTab = Effect.fnUntraced(function* (url: string, profileId?: string, owner?: ThreadId) {
    const { tabId } = yield* manager.open({
      threadId,
      url,
      runtime: "server",
      ...(profileId === undefined ? {} : { profileId }),
      ...(owner === undefined
        ? {}
        : { automationOwner: sharedServerBrowserAgentId(environmentId, owner) }),
    });
    // The page of a client's tab loads at once, an agent's when the agent first uses it.
    for (let i = 0; i < 100 && owner === undefined; i++) {
      if (fake.allPages.some((page) => page.navigations.includes(url))) break;
      yield* Effect.promise(() => new Promise((resolve) => setTimeout(resolve, 10)));
    }
    return tabId;
  });

  return { invoke, fake, openTab };
});

it.effect("lets an agent work in a client's tab and its profile, never in a new one", () =>
  Effect.gen(function* () {
    const { invoke, fake, openTab } = yield* setupHarness;
    const login = "https://app.test/login?user=alice";
    const tab = yield* openTab(login, "profile-a");
    const pages = fake.allPages.length;

    for (const input of [{ url: "https://app.test/new" }, { url: login, profileId: "profile-a" }])
      expect(yield* Effect.flip(invoke("open", input))).toMatchObject({
        browserReason: "noBrowser",
      });

    // Another profile is refused before the page moves. The id and the name of its own both work.
    const conflict = yield* Effect.flip(
      invoke("open", { url: "https://app.test/secret", profileId: "profile-b" }, tab),
    );
    expect(conflict.message).toContain('uses profile "profile-a", not profile "profile-b"');
    expect((yield* invoke("status", {}, tab)).url).toBe(login);
    for (const [path, profileId] of [
      ["/work-1", "profile-a"],
      ["/work-2", "Work"],
      ["/work-3", undefined],
    ] as const) {
      const input = { url: `https://app.test${path}`, ...(profileId && { profileId }) };
      expect(yield* invoke("open", input, tab)).toMatchObject({
        tabId: tab,
        title: `user=alice @ ${path}`,
      });
    }
    const unknown = yield* Effect.flip(invoke("open", { profileId: "does-not-exist" }, tab));
    expect(unknown.message).toContain("does-not-exist");
    expect(fake.allPages).toHaveLength(pages);
  }),
);

it.effect("keeps an adopted popup isolated and another agent's tab private", () =>
  Effect.gen(function* () {
    const { invoke, fake, openTab } = yield* setupHarness;

    const isolated = yield* openTab("https://app.test/opener", undefined, threadId);
    yield* invoke("open", {}, isolated);
    fake.allPages[0]!.emitPopup("https://app.test/popup");
    let popup: PreviewTabId | undefined;
    for (let i = 0; i < 40 && popup === undefined; i++) {
      yield* Effect.promise(() => new Promise((resolve) => setTimeout(resolve, 10)));
      const status = yield* invoke("status", {}, isolated);
      popup = status.tabs?.find((tab) => tab.openerTabId === isolated)?.tabId;
    }
    const conflict = yield* Effect.flip(
      invoke("open", { url: "https://app.test/default", profileId: "default" }, popup!),
    );
    expect(conflict.message).toContain("isolated profile");
    expect((yield* invoke("status", {}, popup!)).url).toBe("https://app.test/popup");

    // The profile of another agent's tab stays out of the refusal.
    const foreign = yield* openTab("https://app.test/sub", "profile-a", ThreadId.make("sub-1"));
    const refused = yield* Effect.flip(
      invoke("open", { url: "https://app.test/hijack", profileId: "profile-b" }, foreign, {
        callerThreadId: ThreadId.make("sub-2"),
        subagent: true,
      }),
    );
    expect(refused._tag).toBe("PreviewAutomationControlInterruptedError");
    expect(refused.message).not.toContain("profile-a");
  }),
);
