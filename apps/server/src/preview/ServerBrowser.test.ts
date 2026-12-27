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

  return { invoke, fake };
});

it.effect(
  "opens a new tab in the requested profile instead of implicitly reusing a tab from another profile",
  () =>
    Effect.gen(function* () {
      const { invoke, fake } = yield* setupHarness;

      // Seed distinct login state in two persistent profiles.
      const tabA = yield* invoke("open", {
        url: "https://app.test/login?user=alice",
        profileId: "profile-a",
      });
      expect(tabA.tabId).toBeTruthy();
      expect(tabA.title).toBe("user=alice @ /login");
      expect(tabA.tabs?.find((tab) => tab.tabId === tabA.tabId)?.profileId).toBe("profile-a");

      // Implicitly opening with a different profile must NOT reuse tabA; it opens a new tab in profile-b.
      const tabB = yield* invoke("open", {
        url: "https://app.test/login?user=bob",
        profileId: "profile-b",
      });
      expect(tabB.tabId).toBeTruthy();
      expect(tabB.tabId).not.toBe(tabA.tabId);
      expect(tabB.title).toBe("user=bob @ /login");
      expect(tabB.tabs?.find((tab) => tab.tabId === tabB.tabId)?.profileId).toBe("profile-b");

      // tabA must remain untouched on its original URL and login state.
      const statusA = yield* invoke("status", {}, tabA.tabId!);
      expect(statusA.url).toBe("https://app.test/login?user=alice");
      expect(statusA.title).toBe("user=alice @ /login");

      const pageA = fake.allPages.find((page) => page.profileId === "profile-a");
      expect(pageA?.navigations).toEqual(["https://app.test/login?user=alice"]);

      // Navigating each tab confirms each profile kept its own login state.
      const checkA = yield* invoke(
        "open",
        { url: "https://app.test/whoami", profileId: "profile-a" },
        tabA.tabId!,
      );
      expect(checkA.tabId).toBe(tabA.tabId);
      expect(checkA.title).toBe("user=alice @ /whoami");

      const checkB = yield* invoke(
        "open",
        { url: "https://app.test/whoami", profileId: "profile-b" },
        tabB.tabId!,
      );
      expect(checkB.tabId).toBe(tabB.tabId);
      expect(checkB.title).toBe("user=bob @ /whoami");
    }),
);

it.effect(
  "returns a conflict error without navigating when explicit tabId has a mismatched profile",
  () =>
    Effect.gen(function* () {
      const { invoke, fake } = yield* setupHarness;

      const tabA = yield* invoke("open", {
        url: "https://app.test/login?user=alice",
        profileId: "profile-a",
      });
      const pageCountBefore = fake.allPages.length;

      const error = yield* Effect.flip(
        invoke(
          "open",
          {
            url: "https://app.test/secret",
            profileId: "profile-b",
          },
          tabA.tabId!,
        ),
      );
      expect(error._tag).toBe("PreviewAutomationExecutionError");
      expect(error.message).toContain("profile-a");
      expect(error.message).toContain("profile-b");
      expect(error.message).toContain("Omit tabId and pass reuseExistingTab=false");
      expect(fake.allPages.length).toBe(pageCountBefore);

      // tabA must not have navigated.
      const statusA = yield* invoke("status", {}, tabA.tabId!);
      expect(statusA.url).toBe("https://app.test/login?user=alice");
      expect(fake.allPages[0]?.navigations).toEqual(["https://app.test/login?user=alice"]);
    }),
);

it.effect(
  "preserves same-profile reuse, profile-omitted reuse, reuseExistingTab=false, and isolated-tab conflict checks",
  () =>
    Effect.gen(function* () {
      const { invoke, fake } = yield* setupHarness;

      // Open an isolated tab (no profileId).
      const isolated = yield* invoke("open", {
        url: "https://app.test/isolated-start",
      });
      expect(isolated.tabId).toBeTruthy();

      // Call without profileId reuses the isolated tab.
      const reusedIsolated = yield* invoke("open", {
        url: "https://app.test/isolated-next",
      });
      expect(reusedIsolated.tabId).toBe(isolated.tabId);
      expect(reusedIsolated.url).toBe("https://app.test/isolated-next");

      // Explicit tabId on isolated tab with persistent profile returns conflict without navigating.
      const isolatedConflict = yield* Effect.flip(
        invoke("open", { url: "https://app.test/default-only", profileId: "default" }, isolated.tabId!),
      );
      expect(isolatedConflict._tag).toBe("PreviewAutomationExecutionError");
      expect(isolatedConflict.message).toContain("isolated profile");
      expect(isolatedConflict.message).toContain("default");
      expect((yield* invoke("status", {}, isolated.tabId!)).url).toBe(
        "https://app.test/isolated-next",
      );

      // Implicit open with a persistent profile does not reuse the isolated tab.
      const workTab = yield* invoke("open", {
        url: "https://app.test/login?user=alice",
        profileId: "profile-a",
      });
      expect(workTab.tabId).not.toBe(isolated.tabId);
      expect(workTab.title).toBe("user=alice @ /login");
      expect((yield* invoke("status", {}, isolated.tabId!)).url).toBe(
        "https://app.test/isolated-next",
      );

      // Close isolated tab so workTab is the single agent tab for implicit reuse checks.
      yield* invoke("close", {}, isolated.tabId!);

      // Same-profile implicit reuse works with both profile id and display name.
      const reusedById = yield* invoke("open", {
        url: "https://app.test/work-1",
        profileId: "profile-a",
      });
      expect(reusedById.tabId).toBe(workTab.tabId);
      expect(reusedById.title).toBe("user=alice @ /work-1");

      const reusedByName = yield* invoke("open", {
        url: "https://app.test/work-2",
        profileId: "Work",
      });
      expect(reusedByName.tabId).toBe(workTab.tabId);
      expect(reusedByName.title).toBe("user=alice @ /work-2");

      // Call without profileId still reuses the current tab in its profile.
      const reusedWithoutProfile = yield* invoke("open", {
        url: "https://app.test/work-3",
      });
      expect(reusedWithoutProfile.tabId).toBe(workTab.tabId);
      expect(reusedWithoutProfile.title).toBe("user=alice @ /work-3");

      // Unknown profileId fails even when an existing tab could otherwise be reused.
      const unknownProfile = yield* Effect.flip(
        invoke("open", {
          url: "https://app.test/unknown",
          profileId: "does-not-exist",
        }),
      );
      expect(unknownProfile._tag).toBe("PreviewAutomationExecutionError");
      expect(unknownProfile.message).toContain("does-not-exist");
      expect((yield* invoke("status", {}, workTab.tabId!)).url).toBe("https://app.test/work-3");

      // reuseExistingTab=false opens a new tab even for the same profile without touching workTab.
      const secondWorkTab = yield* invoke("open", {
        url: "https://app.test/work-second",
        profileId: "profile-a",
        reuseExistingTab: false,
      });
      expect(secondWorkTab.tabId).not.toBe(workTab.tabId);
      expect(secondWorkTab.title).toBe("user=alice @ /work-second");
      expect((yield* invoke("status", {}, workTab.tabId!)).url).toBe("https://app.test/work-3");
      expect(fake.allPages.filter((page) => !page.closed).length).toBe(2);
    }),
);

it.effect(
  "preserves isolated profile identity on adopted popups, enforces agentMismatch before profile conflict, and isolates incognito tabs",
  () =>
    Effect.gen(function* () {
      const { invoke, fake } = yield* setupHarness;

      // 1. Adopted popup from an isolated tab must still be treated as isolated, not "default".
      const isolated = yield* invoke("open", {
        url: "https://app.test/isolated-opener",
      });
      const openerPage = fake.allPages[0]!;
      openerPage.emitPopup("https://app.test/isolated-popup");

      let popupTabId: PreviewTabId | undefined;
      for (let i = 0; i < 40 && popupTabId === undefined; i++) {
        yield* Effect.promise(() => new Promise((resolve) => setTimeout(resolve, 10)));
        const status = yield* invoke("status", {}, isolated.tabId!);
        popupTabId = status.tabs?.find((tab) => tab.openerTabId === isolated.tabId)?.tabId;
      }
      expect(popupTabId).toBeTruthy();

      const popupConflict = yield* Effect.flip(
        invoke("open", { url: "https://app.test/default-only", profileId: "default" }, popupTabId!),
      );
      expect(popupConflict._tag).toBe("PreviewAutomationExecutionError");
      expect(popupConflict.message).toContain("isolated profile");
      expect(popupConflict.message).toContain("default");
      expect((yield* invoke("status", {}, popupTabId!)).url).toBe(
        "https://app.test/isolated-popup",
      );

      yield* invoke("close", {}, popupTabId!);
      yield* invoke("close", {}, isolated.tabId!);

      // 2. Foreign tab: another agent session requesting an explicit tabId with a mismatched profile
      // must get agentMismatch without leaking the foreign tab's profileId.
      const sub1 = ThreadId.make("sub-1");
      const sub2 = ThreadId.make("sub-2");
      const subagentTab = yield* invoke(
        "open",
        { url: "https://app.test/subagent", profileId: "profile-a" },
        undefined,
        { callerThreadId: sub1, subagent: true },
      );
      const foreignError = yield* Effect.flip(
        invoke(
          "open",
          { url: "https://app.test/hijack", profileId: "profile-b" },
          subagentTab.tabId!,
          { callerThreadId: sub2, subagent: true },
        ),
      );
      expect(foreignError._tag).toBe("PreviewAutomationControlInterruptedError");
      expect(foreignError.message).not.toContain("profile-a");
      expect(
        (
          yield* invoke("status", {}, subagentTab.tabId!, {
            callerThreadId: sub1,
            subagent: true,
          })
        ).url,
      ).toBe("https://app.test/subagent");
      yield* invoke("close", {}, subagentTab.tabId!, {
        callerThreadId: sub1,
        subagent: true,
      });

      // 3. Incognito profile: same-profile reuse works, different profile opens a new tab,
      // and explicit mismatch returns a conflict without navigating.
      const incognitoTab = yield* invoke("open", {
        url: "https://app.test/incognito-1",
        profileId: "incognito",
      });
      const reusedIncognito = yield* invoke("open", {
        url: "https://app.test/incognito-2",
        profileId: "incognito",
      });
      expect(reusedIncognito.tabId).toBe(incognitoTab.tabId);
      expect(reusedIncognito.url).toBe("https://app.test/incognito-2");

      const incognitoConflict = yield* Effect.flip(
        invoke(
          "open",
          { url: "https://app.test/default-fail", profileId: "default" },
          incognitoTab.tabId!,
        ),
      );
      expect(incognitoConflict._tag).toBe("PreviewAutomationExecutionError");
      expect(incognitoConflict.message).toContain("incognito");
      expect(incognitoConflict.message).toContain("default");
      expect((yield* invoke("status", {}, incognitoTab.tabId!)).url).toBe(
        "https://app.test/incognito-2",
      );

      const defaultTab = yield* invoke("open", {
        url: "https://app.test/default-ok",
        profileId: "default",
      });
      expect(defaultTab.tabId).not.toBe(incognitoTab.tabId);
      expect((yield* invoke("status", {}, incognitoTab.tabId!)).url).toBe(
        "https://app.test/incognito-2",
      );
    }),
);
