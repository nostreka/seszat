// @effect-diagnostics nodeBuiltinImport:off - The agent's files are on this host's own disk.
import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { expect, it } from "@effect/vitest";
import { NodeHttpServer } from "@effect/platform-node";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  DevLinkError,
  AuthPersonClientScopes,
  AuthSessionId,
  DeviceId,
  EnvironmentId,
  EventId,
  OrchestratorMcpFailure,
  PreviewTabId,
  ProjectId,
  ProviderInstanceId,
  ProviderInteractionMode,
  ProviderSessionId,
  RunId,
  RuntimeMode,
  PREVIEW_AUTOMATION_DESKTOP_OPERATIONS,
  PREVIEW_AUTOMATION_SERVER_OPERATIONS,
  SERVER_BROWSER_AUTOMATION_CLIENT_ID,
  ThreadId,
} from "@seszat/contracts";
import { makeAcpMcpOverAcpBridge } from "@seszat/provider-acp/server/mcpOverAcpBridge";
import * as McpProviderSessions from "@seszat/provider-core/server/McpProviderSessions";
import * as NetService from "@seszat/shared/Net";
import * as SourceControlRateLimit from "@seszat/source-control-core/server/SourceControlRateLimit";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Logger from "effect/Logger";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as Tracer from "effect/Tracer";
import { TestClock } from "effect/testing";
import { McpSchema, McpServer, Tool, Toolkit } from "effect/ai";
import { HttpBody, HttpClient, HttpClientRequest, HttpRouter, HttpServer } from "effect/http";
import * as NetAddress from "effect/net/NetAddress";

import * as McpToolkitSupport from "../../testkit/McpToolkitSupport.ts";
import * as AssetSigner from "../assets/AssetSigner.ts";
import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as McpOAuth from "../auth/McpOAuth.ts";
import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as ServerConfig from "../config.ts";
import * as DeviceService from "../device/DeviceService.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as GitManager from "../git/GitManager.ts";
import * as ServerHttp from "../http.ts";
import * as ApplicationAgents from "../orchestration-v2/ApplicationAgents.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as ThreadLaunchService from "../orchestration-v2/ThreadLaunchService.ts";
import * as PullRequestSyncReactor from "../orchestration-v2/PullRequestSyncReactor.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import { descriptorOf } from "../peer/PeerLinks.testkit.ts";
import * as PullRequestFilesViewed from "../persistence/PullRequestFilesViewed.ts";
import * as PullRequestReviewGuides from "../persistence/PullRequestReviewGuides.ts";
import * as Sqlite from "../persistence/Sqlite.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as ManagedProjectFolders from "../project/ManagedProjectFolders.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as PreviewManager from "../preview/Manager.ts";
import * as DocumentText from "../provider/DocumentText.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as PullRequestProviderRegistry from "../pullRequest/PullRequestProviderRegistry.ts";
import * as PullRequestReadCache from "../pullRequest/PullRequestReadCache.ts";
import * as PullRequestReviewGuideService from "../pullRequest/PullRequestReviewGuideService.ts";
import * as PullRequestService from "../pullRequest/PullRequestService.ts";
import { ConversationLocationService } from "../conversationLocations/ConversationLocationService.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as WorkspaceFolders from "../workspace/WorkspaceFolders.ts";
import { advertisedJsonSchema } from "./advertisedJsonSchema.ts";
import { browserTabSession, previewTurnContext } from "./BrowserTabs.ts";
import * as McpClientInput from "./McpClientInput.ts";
import * as McpHttpServer from "./McpHttpServer.ts";
import * as McpInvocationContext from "./McpInvocationContext.ts";
import * as McpSessionRegistry from "./McpSessionRegistry.ts";
import * as McpToolAccess from "./McpToolAccess.ts";
import * as McpToolAccessTestkit from "./McpToolAccess.testkit.ts";
import * as OrchestratorMcpService from "./OrchestratorMcpService.ts";
import * as PreviewAutomationBroker from "./PreviewAutomationBroker.ts";
import { OrchestratorToolkit } from "./toolkits/orchestrator/tools.ts";
import { HostDevLinks } from "../HostExtension.ts";
import * as DevLinks from "../preview/DevLinks.ts";
import { PreviewToolkit } from "./toolkits/preview/tools.ts";
import { PreviewControlsToolkit } from "./toolkits/previewControls/tools.ts";
import { ProjectToolkit } from "./toolkits/project/tools.ts";
import { ThreadToolkit } from "./toolkits/thread/tools.ts";

const environmentId = EnvironmentId.make("environment-mcp-test");
const environmentDescriptor = descriptorOf(environmentId, "MCP HTTP server test");
const layerEnvironment = Layer.succeed(ServerEnvironment.ServerEnvironment, {
  getEnvironmentId: Effect.succeed(environmentDescriptor.environmentId),
  getDescriptor: Effect.succeed(environmentDescriptor),
});
const layerSessionRegistry = McpSessionRegistry.layer.pipe(
  Layer.provide(layerEnvironment),
  Layer.provide(NodeCrypto.layer),
);

const makeLayerMcpSupport = (prefix: string) =>
  Layer.mergeAll(
    OrchestratorMcpService.layer,
    PreviewManager.layer,
    PreviewAutomationBroker.layer,
    DocumentText.layer,
  ).pipe(
    Layer.provideMerge(
      McpToolkitSupport.makeMcpTestBaseLayer({
        prefix,
        name: prefix,
        environmentDescriptor,
      }),
    ),
  );

const layerLiveThreadShell = Layer.effect(
  ThreadManagementService.ThreadManagementService,
  Effect.map(ThreadManagementService.ThreadManagementService, (real) =>
    ThreadManagementService.ThreadManagementService.of({
      ...real,
      getThreadShell: (id) => Effect.succeed(McpToolAccessTestkit.liveThreadShell(id)),
    }),
  ),
);

const makeLayerPullRequestsSupport = (
  prefix: string,
  servesProject: PullRequestService.PullRequestService["Service"]["servesProject"],
) => {
  const layerSupport = makeLayerMcpSupport(prefix);
  const layerPullRequests = PullRequestService.layer.pipe(
    Layer.provide(PullRequestProviderRegistry.layer),
    Layer.provide(PullRequestFilesViewed.layer),
    Layer.provide(PullRequestReadCache.layer),
    Layer.provide(SourceControlRateLimit.layer),
  );
  const layerPullRequestsOverride = Layer.effect(
    PullRequestService.PullRequestService,
    Effect.map(PullRequestService.PullRequestService, (real) =>
      PullRequestService.PullRequestService.of({
        ...real,
        servesProject,
      }),
    ),
  ).pipe(Layer.provide(layerPullRequests));
  const layerGitManager = GitManager.layer.pipe(Layer.provide(layerPullRequestsOverride));
  return Layer.mergeAll(
    layerPullRequestsOverride,
    PullRequestReviewGuideService.layer.pipe(
      Layer.provide(PullRequestReviewGuides.layer),
      Layer.provide(layerPullRequestsOverride),
    ),
    layerGitManager,
    PullRequestSyncReactor.layer.pipe(
      Layer.provide(layerGitManager),
      Layer.provide(layerPullRequestsOverride),
    ),
    WorkspaceFolders.layer,
  ).pipe(Layer.provideMerge(layerSupport));
};

const seedThread = (
  eventSink: EventSink.EventSinkV2["Service"],
  threadId: ThreadId,
  projectId: ProjectId,
) =>
  eventSink.write({
    events: [
      {
        id: EventId.make(`seed:${threadId}`),
        type: "thread.created",
        threadId,
        occurredAt: DateTime.makeUnsafe(0),
        payload: McpToolAccessTestkit.idleThreadProjection({
          ...McpToolAccessTestkit.liveThreadShell(threadId),
          projectId,
        }).thread,
      },
    ],
  });
const threadId = ThreadId.make("thread-mcp-test");
const alternateTabId = PreviewTabId.make("tab-mcp-alternate");
const decodeJsonText = Schema.decodeUnknownSync(Schema.fromJsonString(Schema.Unknown));
const invocation = {
  environmentId,
  requestNamespace: "provider-session-mcp-test",
  // Exercise invocation checks even when Browser disconnected after discovery.
  ownerBrowser: true,
  thread: {
    threadId,
    providerSessionId: "provider-session-mcp-test",
    providerInstanceId: ProviderInstanceId.make("codex"),
  },
  client: undefined,
  capabilities: new Set(["preview"] as const),
  issuedAt: 1,
};
const client = McpSchema.McpServerClient.of({
  clientId: 1,
  clientCapabilities: {},
  clientInfo: { name: "mcp-test", version: "1.0.0" },
  protocolVersion: "2025-06-18",
  initializePayload: {
    protocolVersion: "2025-06-18",
    capabilities: {},
    clientInfo: { name: "mcp-test", version: "1.0.0" },
  },
  getClient: Effect.die("unused"),
});
const makeLayerTest = (threads: typeof McpToolAccessTestkit.liveThreadsLayer) =>
  McpHttpServer.layerPreviewToolkit.pipe(
    Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
    Layer.provideMerge(threads),
    Layer.provideMerge(PreviewAutomationBroker.layer),
    Layer.provideMerge(
      ServerConfig.layerTest(process.cwd(), { prefix: "t3-mcp-http-server-test-" }),
    ),
    Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
  );
const layerTest = makeLayerTest(McpToolAccessTestkit.liveThreadsLayer);

const snapshotResult = {
  url: "http://example.test/",
  title: "Example",
  loading: false,
  visibleText: "Example",
  accessibilityTree: {},
  consoleEntries: [],
  networkEntries: [],
  actionTimeline: [],
  screenshot: {
    mimeType: "image/png",
    data: Buffer.from("png").toString("base64"),
    width: 10,
    height: 5,
  },
};

const serveSnapshots = (
  clientId: string,
  result: unknown,
  personalBrowser = false,
  options: PreviewAutomationBroker.PreviewAutomationConnectOptions = {},
) =>
  Effect.gen(function* () {
    const broker = yield* PreviewAutomationBroker.PreviewAutomationBroker;
    const connected = yield* Deferred.make<void>();
    const inputs: Array<unknown> = [];
    const events = yield* broker.connect(
      {
        clientId,
        environmentId,
        ...(clientId === SERVER_BROWSER_AUTOMATION_CLIENT_ID
          ? {
              supportedOperations: [
                ...PREVIEW_AUTOMATION_SERVER_OPERATIONS,
                "requestTakeover" as const,
              ],
            }
          : {}),
      },
      { personalBrowser, remoteFirefox: personalBrowser, ...options },
    );
    yield* Stream.runForEach(events, (event) => {
      if (event.type === "connected") return Deferred.succeed(connected, undefined);
      inputs.push(event.request.input);
      return broker.respond({
        clientId,
        connectionId: event.connectionId,
        requestId: event.request.requestId,
        ok: true,
        result,
      });
    }).pipe(Effect.forkScoped);
    yield* Deferred.await(connected);
    return inputs;
  });

/** Records every span and the order spans start and end in, by span ID. */
const recordSpans = () => {
  const spans: Array<Tracer.NativeSpan> = [];
  const order: Array<string> = [];
  const tracer = Tracer.make({
    span: (options) => {
      const span = new Tracer.NativeSpan(options);
      spans.push(span);
      order.push(`start ${span.spanId}`);
      const end = span.end.bind(span);
      span.end = (endTime, exit) => {
        end(endTime, exit);
        order.push(`end ${span.spanId}`);
      };
      return span;
    },
  });
  return { tracer, spans, order };
};

const callTool = (name: string, args: Record<string, unknown>) =>
  Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    return yield* server
      .callTool({ name, arguments: args })
      .pipe(
        Effect.provideService(McpInvocationContext.McpInvocationContext, invocation),
        Effect.provideService(McpSchema.McpServerClient, client),
      );
  });

const callSnapshot = (args: Record<string, unknown>) => callTool("preview_snapshot", args);

it.effect("only sends page requests to the owner's Browser and returns a fixed handoff", () =>
  Effect.gen(function* () {
    const ask = (args: object) =>
      callTool("preview_request_takeover", { instruction: "Sign in", ...args });
    const chromium = yield* serveSnapshots(SERVER_BROWSER_AUTOMATION_CLIENT_ID, {});
    const refused = yield* ask({ kind: "code" });
    expect(refused.isError).toBe(true);
    expect(JSON.stringify(refused.content)).toContain("remote Firefox");
    expect(chromium).toEqual([]);
    const inputs = yield* serveSnapshots(
      SERVER_BROWSER_AUTOMATION_CLIENT_ID,
      { kept: "private" },
      true,
    );
    for (const invalid of [
      { locator: "#field" },
      { kind: "code", locator: "aria-ref=x" },
      { kind: "other" },
      { instruction: "" },
    ]) {
      expect((yield* Effect.flip(ask(invalid))).code).toBe(-32602);
    }
    const asked = yield* ask({ kind: "card" });
    expect(asked.structuredContent).toEqual({
      message: expect.stringMatching(/End your turn.*preview_snapshot/),
    });
    expect(inputs).toEqual([{ instruction: "Sign in", kind: "card" }]);
  }).pipe(Effect.provide(layerTest)),
);

// Catches development ports or personal shares accidentally reaching Browser via preview_open.
it.effect("keeps development tunnels and explicit desktop opens off the Browser service", () =>
  Effect.gen(function* () {
    const base = { available: true, visible: false, loading: false, title: null, url: null };
    const remote = yield* serveSnapshots(
      SERVER_BROWSER_AUTOMATION_CLIENT_ID,
      { ...base, tabId: "remote" },
      true,
    );
    const native = yield* serveSnapshots("native", { ...base, tabId: "local" });
    const target = { kind: "environment-port", port: 8080 };
    expect((yield* callTool("preview_open", { target })).structuredContent).toMatchObject({
      tabId: "local",
    });
    expect(
      (yield* callTool("preview_open", { profileId: "shared", url: "https://example.test/" }))
        .structuredContent,
    ).toMatchObject({ tabId: "local" });
    expect(native).toMatchObject([
      { profileId: "agent", reuseExistingTab: false },
      { target },
      { profileId: "shared" },
    ]);
    expect(remote).toEqual([]);
    expect(
      (yield* callTool("preview_open", { url: "https://example.test/" })).structuredContent,
    ).toMatchObject({ tabId: "remote" });
    expect(remote).toEqual([{ url: "https://example.test/", reuseExistingTab: true }]);
  }).pipe(Effect.provide(layerTest)),
);

// Catches an agent opening a new page in Chromium on the host, losing one that is already there,
// or getting no hint about what the person can do.
it.effect("uses only existing Chromium tabs and opens new pages on a desktop", () =>
  Effect.gen(function* () {
    const base = { available: true, visible: false, loading: false, title: null, url: null };
    const chromium = yield* serveSnapshots(SERVER_BROWSER_AUTOMATION_CLIENT_ID, {
      ...base,
      tabId: "host",
      browser: "Host Chromium",
    });
    const open = (args: Record<string, unknown>) => callTool("preview_open", args);
    const target = { kind: "environment-port", port: 8080 };
    const url = "https://example.test/";
    const inHost = { tabId: "host", browser: "Host Chromium" };

    for (const args of [
      { target },
      { url },
      { url: "http://localhost:8080/" },
      { url: "http://app.localhost:8080/" },
      { url, profileId: "saved" },
    ]) {
      const refused = yield* open(args);
      expect(refused.isError).toBe(true);
      expect(JSON.stringify(refused.content)).toContain("Open agent tabs in this Nostreka");
    }
    expect(chromium).toEqual([]);

    const none = expect.stringMatching(/^None\./);
    expect((yield* callTool("preview_status", {})).structuredContent).toMatchObject({
      ...inHost,
      opensIn: { website: none, devServer: none },
    });
    expect((yield* open({ url, tabId: "host" })).structuredContent).toMatchObject(inHost);
    expect((yield* callTool("preview_navigate", { url })).structuredContent).toMatchObject(inHost);
    chromium.length = 0;

    const native = yield* serveSnapshots("native", { ...base, tabId: "local" });
    expect((yield* open({ url })).structuredContent).toMatchObject({ tabId: "local" });
    expect((yield* open({ target })).structuredContent).toMatchObject({ tabId: "local" });
    expect(native).toEqual([
      { url, profileId: "agent", reuseExistingTab: true },
      { profileId: "agent", reuseExistingTab: false },
      { target },
    ]);
    // An explicit tab keeps its place even after a desktop connects.
    const page = "http://localhost:8080/";
    expect((yield* open({ url: page, tabId: "host" })).structuredContent).toMatchObject(inHost);
    expect(chromium).toEqual([{ url: page, reuseExistingTab: true }]);
  }).pipe(Effect.provide(layerTest)),
);

// Catches an agent that names no profile missing the desktop, opening the wrong computer's
// localhost there, or an action moving to another browser because the desktop cannot do it.
it.effect("opens pages without a profile on the desktop that takes agent tabs", () =>
  Effect.gen(function* () {
    const base = { available: true, visible: false, loading: false, title: null, url: null };
    const server = yield* serveSnapshots(SERVER_BROWSER_AUTOMATION_CLIENT_ID, {
      ...base,
      tabId: "server",
    });
    const desktop = yield* serveSnapshots("desktop", { ...base, tabId: "local" }, false, {
      threadId,
      standing: { claimedAt: 1 },
    });
    const open = (args: Record<string, unknown>) => callTool("preview_open", args);
    const local = { tabId: "local", browser: "Nostreka on the user's computer" };
    const isolated = { profileId: "agent", reuseExistingTab: true };
    const target = { kind: "environment-port", port: 5173 };
    const url = "https://example.test/";

    expect((yield* open({ url })).structuredContent).toMatchObject({ tabId: "local" });
    expect((yield* open({ target })).structuredContent).toMatchObject({ tabId: "local" });
    yield* open({ url: "localhost:5173/a?b=1" });
    yield* callTool("preview_navigate", { tabId: "local", url: "http://127.0.0.1:5173/c" });
    expect(desktop).toEqual([
      { ...isolated, url },
      { ...isolated, target },
      { ...isolated, target: { ...target, protocol: "http", path: "/a?b=1" } },
      { target: { ...target, protocol: "http", path: "/c" } },
    ]);
    // Naming the tab, or the address as a target, does not change whose localhost it is.
    desktop.length = 0;
    yield* open({ tabId: "local", url: "http://localhost:5173/d" });
    yield* callTool("preview_navigate", {
      tabId: "local",
      target: { kind: "url", url: "http://localhost:5173/e" },
    });
    yield* open({ tabId: "local", url });
    expect(desktop).toEqual([
      { ...isolated, target: { ...target, protocol: "http", path: "/d" } },
      { target: { ...target, protocol: "http", path: "/e" } },
      { url, reuseExistingTab: true },
    ]);
    expect((yield* callTool("preview_resize", { tabId: "local", mode: "fill" })).isError).toBe(
      true,
    );
    expect(server).toEqual([]);
    expect((yield* callTool("preview_status", { tabId: "local" })).structuredContent).toMatchObject(
      { ...local, unsupported: expect.arrayContaining(["resize"]) },
    );

    // Only the host knows what a name under .localhost means, so the desktop never gets it.
    expect((yield* open({ url: "http://app.localhost:5173/" })).isError).toBe(true);
    expect(server).toEqual([]);

    // The owner's remote Firefox keeps websites. Development servers still open on the desktop.
    const remote = yield* serveSnapshots(
      SERVER_BROWSER_AUTOMATION_CLIENT_ID,
      { ...base, tabId: "remote" },
      true,
    );
    desktop.length = 0;
    expect((yield* open({ url })).structuredContent).toMatchObject({ tabId: "remote" });
    expect((yield* open({ target })).structuredContent).toMatchObject({ tabId: "local" });
    expect(desktop).toEqual([{ ...isolated, target }]);
    expect(remote).toHaveLength(1);
    expect((yield* callTool("preview_status", {})).structuredContent).toMatchObject({
      opensIn: { website: "Remote Firefox", devServer: local.browser },
    });
  }).pipe(Effect.provide(layerTest)),
);

// Catches a thread from another computer hearing that the browser is starting, and trying again.
it.effect("tells a thread started from another computer why it cannot use the owner's tabs", () => {
  const linkedThreads = Layer.effect(
    ThreadManagementService.ThreadManagementService,
    Effect.map(ThreadManagementService.ThreadManagementService, (threads) => ({
      ...threads,
      getThreadShell: (id: ThreadId) =>
        Effect.succeed({
          ...McpToolAccessTestkit.liveThreadShell(id),
          linkOrigin: { sessionId: "link", label: "Laptop" },
        }),
    })),
  ).pipe(Layer.provide(McpToolAccessTestkit.liveThreadsLayer));
  return Effect.gen(function* () {
    const requests = yield* serveSnapshots(SERVER_BROWSER_AUTOMATION_CLIENT_ID, {}, true);
    for (const [name, args] of [
      ["preview_status", {}],
      ["preview_open", { url: "https://example.com" }],
      ["preview_open", { target: { kind: "environment-port", port: 8080 } }],
    ] as const) {
      const refused = yield* callTool(name, args);
      expect(refused.isError).toBe(true);
      expect(JSON.stringify(refused.content)).toContain("started from another computer");
    }
    expect(requests).toEqual([]);
  }).pipe(Effect.provide(makeLayerTest(linkedThreads)));
});

// Catches the public link tools reaching a server that cannot publish, a subagent, or another
// conversation's links.
it.effect("shares dev servers only from the owner's own conversation, where links exist", () => {
  const link = (id: string, thread: ThreadId, port: number) => ({
    id,
    url: `https://${id}.link.example.test/`,
    threadId: thread,
    port,
    path: "/",
    createdAt: "2026-12-28T08:00:00.000Z",
    expiresAt: "2026-12-29T08:00:00.000Z",
  });
  const revoked: Array<string> = [];
  const layer = McpHttpServer.layerDevLinksToolkit.pipe(
    Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
    Layer.provideMerge(McpToolAccessTestkit.liveThreadsLayer),
    Layer.provideMerge(
      Layer.mock(DevLinks.DevLinks)({
        create: ({ threadId: id, port }) =>
          port === 1
            ? Effect.fail(new DevLinkError({ reason: "not_listening" }))
            : Effect.succeed(link("new", id, port)),
        list: Effect.succeed([
          link("mine", threadId, 3000),
          link("other", ThreadId.make("thread-other"), 3000),
        ]),
        revoke: (id) => Effect.sync(() => void revoked.push(id)),
      }),
    ),
  );
  const names = Effect.map(McpServer.McpServer, (server) =>
    server.tools.map(({ tool }) => tool.name),
  );
  return Effect.gen(function* () {
    expect(yield* names.pipe(Effect.provide(layer))).toEqual([]);
    yield* Effect.gen(function* () {
      expect(yield* names).toEqual(["share_dev_server", "stop_sharing_dev_server"]);
      expect((yield* callTool("share_dev_server", { port: 3000 })).structuredContent).toEqual({
        id: "new",
        url: "https://new.link.example.test/",
        expiresAt: "2026-12-29T08:00:00.000Z",
      });
      expect(JSON.stringify(yield* callTool("share_dev_server", { port: 1 }))).toContain(
        "Nothing is listening",
      );
      const stopped = yield* callTool("stop_sharing_dev_server", { port: 3000 });
      expect(stopped.structuredContent).toEqual({ stoppedPorts: [3000] });
      expect(
        (yield* callTool("stop_sharing_dev_server", { id: "other" })).structuredContent,
      ).toEqual({ stoppedPorts: [] });
      expect(revoked).toEqual(["mine"]);

      const server = yield* McpServer.McpServer;
      const child = yield* server
        .callTool({ name: "share_dev_server", arguments: { port: 3000 } })
        .pipe(
          Effect.provideService(McpInvocationContext.McpInvocationContext, {
            ...invocation,
            thread: { ...invocation.thread, subagent: true },
          }),
          Effect.provideService(McpSchema.McpServerClient, client),
        );
      expect(child.isError).toBe(true);
      expect(JSON.stringify(child.content)).toContain("asks its parent");
    }).pipe(
      Effect.provide(
        layer.pipe(
          Layer.provide(
            Layer.succeed(HostDevLinks, () => ({
              publish: async () => ({ host: "link.example.test" }),
              close: () => {},
            })),
          ),
        ),
      ),
    );
  });
});

// Catches a dev server missing remote Firefox while no desktop is authorized, or overriding one that is.
it.effect("opens dev servers in remote Firefox only while no desktop is authorized", () =>
  Effect.gen(function* () {
    const base = { available: true, visible: false, loading: false, title: null, url: null };
    let devServers = false;
    const remote = yield* serveSnapshots(
      SERVER_BROWSER_AUTOMATION_CLIENT_ID,
      { ...base, tabId: "remote" },
      true,
      { devServers: () => devServers },
    );
    const open = (args: Record<string, unknown>) => callTool("preview_open", args);
    const opensIn = Effect.map(
      callTool("preview_status", {}),
      (status) => (status.structuredContent as { opensIn: unknown }).opensIn,
    );
    const target = { kind: "environment-port", port: 8080, path: "/app" };
    const live = { kind: "environment-port", port: 8080, protocol: "http", path: "/live?a=1#h" };
    const secure = { kind: "environment-port", port: 8443, protocol: "https" };

    expect(yield* opensIn).toEqual({
      website: "Remote Firefox",
      devServer: expect.stringMatching(/^None\. Remote Firefox/),
    });
    devServers = true;
    expect(yield* opensIn).toEqual({ website: "Remote Firefox", devServer: "Remote Firefox" });

    // One call each. Remote Firefox itself refuses what it cannot open, with the reason.
    remote.length = 0;
    yield* open({ target });
    yield* open({ url: "http://localhost:8080/live?a=1#h" });
    yield* open({ target: secure });
    yield* open({ url: "http://app.localhost:8080/" });
    expect(remote).toEqual([
      { reuseExistingTab: false, target },
      { reuseExistingTab: false, target: live },
      { reuseExistingTab: false, target: secure },
      { reuseExistingTab: true, url: "http://app.localhost:8080/" },
    ]);
    expect((yield* open({ target, profileId: "agent" })).isError).toBe(true);

    remote.length = 0;
    const native = yield* serveSnapshots("native", { ...base, tabId: "local" });
    expect(yield* opensIn).toEqual({
      website: "Remote Firefox",
      devServer: "Nostreka on the user's computer",
    });
    native.length = 0;
    remote.length = 0;
    expect((yield* open({ target })).structuredContent).toMatchObject({ tabId: "local" });
    yield* open({ url: "http://localhost:8080/live?a=1#h" });
    const isolated = { profileId: "agent", reuseExistingTab: false };
    expect(native).toEqual([isolated, { target }, isolated, { target: live }]);
    expect(remote).toEqual([]);
  }).pipe(Effect.provide(layerTest)),
);

// Catches MCP dropping per-tab access, hiding a mid-turn attachment or reusing an old executor.
// Tet's own model holds this credential, so it must never reach threads, browsers or files.
it.effect("an application's credential opens only the tools of its running turn", () =>
  Effect.gen(function* () {
    const registry = yield* McpSessionRegistry.McpSessionRegistry;
    const { config } = yield* registry.issue({
      threadId,
      providerInstanceId: invocation.thread.providerInstanceId,
      application: true,
    });
    const inputSchema = { type: "object" as const, properties: {} };
    const unused = () => {
      throw new Error("unused");
    };
    const applications = Layer.succeed(ApplicationAgents.ApplicationAgents, {
      connection: unused,
      forRun: unused,
      forOwner: unused,
      hasOwnerLibrary: unused,
      turnTools: () => ({
        runId: "run",
        tools: [{ name: "home", description: "Home", inputSchema }],
        call: ({ name }) =>
          name === "home" ? Effect.succeed("plans") : Effect.fail("This tool is not granted."),
      }),
    });
    yield* HttpRouter.serve(
      McpHttpServer.layerMcpTransport(McpHttpServer.layerPreviewToolkit).pipe(
        Layer.provide(applications),
        Layer.provide(ServerSettings.layerTest()),
        Layer.provide(McpProviderSessions.layer),
        Layer.provide(McpToolAccessTestkit.liveThreadsLayer),
        Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "mcp-application-" })),
      ),
      { disableListenLog: true, disableLogger: true },
    ).pipe(Layer.build);
    const http = yield* HttpClient.HttpClient;
    const rpc = (method: string, params: object = {}) =>
      http
        .post("/mcp", {
          headers: { authorization: config.authorizationHeader },
          body: HttpBody.text(
            JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }),
            "application/json",
          ),
        })
        .pipe(
          Effect.flatMap((response) => response.json),
          Effect.map((body) => (body as { result: unknown }).result),
        );
    expect(yield* rpc("tools/list")).toEqual({
      tools: [{ name: "home", description: "Home", inputSchema }],
    });
    // An agent on the newer protocol never sends `initialize`.
    const _meta = { "io.modelcontextprotocol/protocolVersion": "2026-07-28" };
    expect(yield* rpc("server/discover", { _meta })).toMatchObject({
      supportedVersions: ["2026-07-28", "2025-06-18"],
      resultType: "complete",
    });
    expect(yield* rpc("tools/list", { _meta })).toMatchObject({
      tools: [{ name: "home" }],
      resultType: "complete",
      ttlMs: 0,
    });
    expect(yield* rpc("tools/call", { name: "home", arguments: {} })).toMatchObject({
      isError: false,
      content: [{ text: '"plans"' }],
    });
    expect(yield* rpc("tools/call", { name: "preview_status", arguments: {} })).toMatchObject({
      isError: true,
    });
  }).pipe(
    Effect.provide(Layer.mergeAll(layerSessionRegistry, PreviewAutomationBroker.layer)),
    Effect.provide(Layer.mergeAll(NodeHttpServer.layerTest, NodeServices.layer, NodeCrypto.layer)),
  ),
);

it.effect(
  "keeps takeover discoverable between turns and explains a disconnected Browser on call",
  () =>
    Effect.gen(function* () {
      const registry = yield* McpSessionRegistry.McpSessionRegistry;
      const runtimeSessionId = ProviderSessionId.make("executor");
      const { config } = yield* registry.issue({
        threadId,
        runtimeSessionId,
        subagent: true,
        providerInstanceId: invocation.thread.providerInstanceId,
        capabilities: new Set(["preview"]),
      });
      let activeRunId: RunId | null = null;
      let ownerSubject: string | null = null;
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const transport = McpHttpServer.layerMcpTransport(McpHttpServer.layerPreviewToolkit).pipe(
        Layer.provide(ServerSettings.layerTest()),
        Layer.provide(McpProviderSessions.layer),
        Layer.provide(
          Layer.succeed(ThreadManagementService.ThreadManagementService, {
            ...threads,
            getThreadShell: (id) =>
              Effect.succeed({
                ...McpToolAccessTestkit.liveThreadShell(id, { activeRunId }),
                ownerSubject,
              }),
          }),
        ),
        Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "mcp-browser-list-" })),
      );
      yield* HttpRouter.serve(transport, { disableListenLog: true, disableLogger: true }).pipe(
        Layer.build,
      );
      const http = yield* HttpClient.HttpClient;
      const name = "preview_request_takeover";
      const rpc = (method: "tools/list" | "tools/call") =>
        Effect.gen(function* () {
          const response = yield* http.post("/mcp", {
            headers: {
              authorization: config.authorizationHeader,
              accept: "application/json, text/event-stream",
              "mcp-method": method,
              ...(method === "tools/call" && { "mcp-name": name }),
              "mcp-protocol-version": "2026-07-28",
            },
            body: HttpBody.text(
              JSON.stringify({
                jsonrpc: "2.0",
                id: 1,
                method,
                params: {
                  ...(method === "tools/call" && { name, arguments: { instruction: "Sign in" } }),
                  _meta: {
                    "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                    "io.modelcontextprotocol/clientCapabilities": {},
                    "io.modelcontextprotocol/clientInfo": { name: "test", version: "1" },
                  },
                },
              }),
              "application/json",
            ),
          });
          return (yield* response.json) as {
            result: { tools?: { name: string }[]; isError?: boolean; content?: unknown };
          };
        });
      const listed = rpc("tools/list").pipe(
        Effect.map(({ result }) => result.tools?.map((tool) => tool.name)),
      );
      expect(yield* listed).toContain(name);
      activeRunId = RunId.make("run:mcp-test");
      yield* registry.touch(threadId, runtimeSessionId, activeRunId);
      yield* serveSnapshots(SERVER_BROWSER_AUTOMATION_CLIENT_ID, {}, true);
      expect(yield* listed).toContain(name);
      yield* serveSnapshots(SERVER_BROWSER_AUTOMATION_CLIENT_ID, {});
      const { result } = yield* rpc("tools/call");
      expect(result.isError).toBe(true);
      expect(JSON.stringify(result.content)).toContain("remote Firefox");
      expect(yield* listed).toContain(name);
      ownerSubject = "guest";
      expect(yield* listed).not.toContain(name);
    }).pipe(
      Effect.provide(
        Layer.mergeAll(
          layerSessionRegistry,
          PreviewAutomationBroker.layer,
          McpToolAccessTestkit.liveThreadsLayer,
        ),
      ),
      Effect.provide(
        Layer.mergeAll(NodeHttpServer.layerTest, NodeServices.layer, NodeCrypto.layer),
      ),
    ),
);

it.effect("refreshes native tabs alongside server tabs across authenticated turns", () =>
  Effect.gen(function* () {
    const registry = yield* McpSessionRegistry.McpSessionRegistry;
    const broker = yield* PreviewAutomationBroker.PreviewAutomationBroker;
    const runtimeSessionId = ProviderSessionId.make("executor");
    const { config } = yield* registry.issue({
      threadId,
      runtimeSessionId,
      providerInstanceId: invocation.thread.providerInstanceId,
    });
    const runId = RunId.make("run:mcp-test");
    expect(yield* registry.touch(threadId, ProviderSessionId.make("other"), runId)).toBeUndefined();
    const first = (yield* registry.touch(threadId, runtimeSessionId, runId))!;
    const serverTab = { tabId: "server-page", url: "https://server.example" };
    const base = { available: true, visible: false, title: null, loading: false };
    yield* serveSnapshots(SERVER_BROWSER_AUTOMATION_CLIENT_ID, {
      ...base,
      ...serverTab,
      tabs: [serverTab],
    });
    const transport = McpHttpServer.layerMcpTransport(McpHttpServer.layerPreviewToolkit).pipe(
      Layer.provide(ServerSettings.layerTest()),
      Layer.provide(McpProviderSessions.layer),
      Layer.provide(McpToolAccessTestkit.liveThreadsLayer),
      Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "mcp-browser-turn-" })),
    );
    yield* HttpRouter.serve(transport, { disableListenLog: true, disableLogger: true }).pipe(
      Layer.build,
    );
    const http = yield* HttpClient.HttpClient;
    const call = (name: string, args: object = {}) =>
      http
        .post("/mcp", {
          headers: {
            authorization: config.authorizationHeader,
            accept: "application/json, text/event-stream",
            "mcp-method": "tools/call",
            "mcp-name": name,
            "mcp-protocol-version": "2026-07-28",
          },
          body: HttpBody.text(
            JSON.stringify({
              jsonrpc: "2.0",
              id: 1,
              method: "tools/call",
              params: {
                name,
                arguments: args,
                _meta: {
                  "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                  "io.modelcontextprotocol/clientCapabilities": {},
                  "io.modelcontextprotocol/clientInfo": { name: "test", version: "1" },
                },
              },
            }),
            "application/json",
          ),
        })
        .pipe(
          Effect.flatMap((response) => response.json),
          Effect.map((body) => (body as { result: McpSchema.CallToolResult }).result),
        );
    expect((yield* call("preview_status")).structuredContent).toMatchObject({ tabs: [serverTab] });
    let activeRunId = runId;
    let tab = { tabId: "attached-page", url: "https://example.test/", browserAccess: "watch" };
    const requests: string[] = [];
    const attach = (access: "watch" | "control") =>
      Effect.gen(function* () {
        const connected = yield* Deferred.make<void>();
        const session = browserTabSession(
          broker,
          {
            sessionId: AuthSessionId.make("browser"),
            method: "bearer-access-token",
            subject: "owner",
            scopes: AuthPersonClientScopes,
          },
          { selfSubject: "owner", environmentOwnerSubject: "owner" },
          environmentId,
          (id) => Effect.succeed(McpToolAccessTestkit.liveThreadShell(id, { activeRunId })),
          () => true,
        );
        const proof = "a".repeat(64);
        const grant = { threadId, runId: activeRunId, access };
        yield* Stream.runForEach(session.subscribe(proof, grant), (event) => {
          if (event.type === "connected") return Deferred.succeed(connected, undefined);
          expect(event.request.runId).toBe(grant.runId);
          requests.push(event.request.agentSessionId!);
          const request = event.request;
          const ok = request.tabId === undefined || request.tabId === tab.tabId;
          return session.respond(proof, grant, {
            connectionId: event.connectionId,
            requestId: request.requestId,
            ok,
            ...(ok
              ? {
                  result:
                    request.operation === "status" || request.operation === "open"
                      ? { ...base, ...tab, tabs: [tab] }
                      : { ...snapshotResult, ...tab, visibleText: "unsaved draft" },
                }
              : { error: { _tag: "PreviewAutomationTabNotFoundError", message: "detached" } }),
          });
        }).pipe(Effect.forkScoped);
        yield* Deferred.await(connected);
      });
    yield* attach("watch");
    const snapshot = yield* call("preview_snapshot", { tabId: tab.tabId });
    expect(snapshot.structuredContent).toMatchObject({ ...tab, visibleText: "unsaved draft" });
    expect(snapshot.content.at(-1)).toMatchObject({
      type: "text",
      text: expect.stringContaining("preview_status"),
    });
    const old = tab.tabId;
    tab = { ...tab, tabId: "new-handle" };
    expect((yield* call("preview_status")).structuredContent).toMatchObject({
      tabs: [tab, serverTab],
    });
    expect((yield* call("preview_snapshot", { tabId: old })).isError).toBe(true);
    activeRunId = RunId.make("next");
    const next = (yield* registry.touch(threadId, runtimeSessionId, activeRunId))!;
    tab = { ...tab, tabId: "next-turn-handle", browserAccess: "control" };
    yield* attach("control");
    expect(yield* first.thread.previewExecutor!.isCurrent).toBe(false);
    const before = requests.length;
    yield* Effect.flip(
      broker.invoke({ scope: first, operation: "snapshot", tabId: tab.tabId, input: {} }),
    );
    yield* Effect.flip(
      broker.invoke({
        scope: { ...next, thread: { ...next.thread, subagent: true } },
        operation: "snapshot",
        tabId: tab.tabId,
        input: {},
      }),
    );
    expect(requests).toHaveLength(before);
    const context = yield* previewTurnContext(broker, next);
    expect(context).toEqual([
      {
        key: "preview_tabs",
        text: JSON.stringify([
          { tabId: tab.tabId, browserAccess: "control" },
          { tabId: serverTab.tabId },
        ]),
      },
    ]);
    expect(requests.at(-1)).not.toBe(requests[0]);
    expect(
      (yield* call("preview_open", { profileId: "shared", url: tab.url })).structuredContent,
    ).toMatchObject({ tabs: [tab] });
    expect((yield* call("preview_snapshot", { tabId: tab.tabId })).structuredContent).toMatchObject(
      { ...tab, visibleText: "unsaved draft" },
    );
    yield* registry.revokeProviderSession(config.providerSessionId);
    expect(yield* next.thread.previewExecutor!.isCurrent).toBe(false);
  }).pipe(
    Effect.provide(Layer.mergeAll(layerSessionRegistry, PreviewAutomationBroker.layer)),
    Effect.provide(Layer.mergeAll(NodeHttpServer.layerTest, NodeServices.layer, NodeCrypto.layer)),
  ),
);

const layerRecordingTools = (calls: Array<unknown>) => {
  const RecordingToolkit = Toolkit.make(
    OrchestratorToolkit.tools.delegate_task,
    OrchestratorToolkit.tools.t3_thread_list,
    OrchestratorToolkit.tools.t3_thread_read,
    OrchestratorToolkit.tools.t3_thread_wait,
    ProjectToolkit.tools.t3_project_list,
    ProjectToolkit.tools.t3_project_update,
    ThreadToolkit.tools.t3_queue,
    PreviewControlsToolkit.tools.t3_preview_list,
    ProjectToolkit.tools.t3_thread_launch,
  );
  const record = McpToolAccess.reads((params: unknown) =>
    Effect.sync(() => calls.push(params)).pipe(
      Effect.andThen(
        Effect.fail(new OrchestratorMcpFailure({ code: "thread_not_found", message: "Recorded." })),
      ),
    ),
  );
  return McpHttpServer.toolkitRegistration(
    RecordingToolkit,
    McpToolAccess.toLayer(RecordingToolkit, {
      delegate_task: record,
      t3_thread_list: record,
      t3_thread_read: record,
      t3_thread_wait: record,
      t3_project_list: record,
      t3_project_update: record,
      t3_queue: record,
      t3_preview_list: record,
      t3_thread_launch: record,
    }),
  ).pipe(
    Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
    Layer.provide(
      Layer.mergeAll(
        McpToolAccessTestkit.liveThreadsLayer,
        Layer.mock(OrchestratorMcpService.OrchestratorMcpService)({}),
        Layer.mock(ConversationLocationService)({}),
        Layer.mock(ProjectService.ProjectService)({}),
        Layer.mock(PreviewManager.PreviewManager)({}),
        Layer.mock(PreviewAutomationBroker.PreviewAutomationBroker)({}),
        Layer.mock(ThreadLaunchService.ThreadLaunchService)({}),
        Layer.mock(ManagedProjectFolders.ManagedProjectFolders)({
          namedProjectsRoot: process.cwd(),
        }),
        Layer.mock(GitVcsDriver.GitVcsDriver)({}),
        Layer.mock(ServerSettings.ServerSettingsService)({}),
        Layer.mock(DocumentText.DocumentText)({}),
        Layer.mock(ProviderRegistry.ProviderRegistry)({}),
        ServerConfig.layerTest(process.cwd(), { prefix: "t3-mcp-http-server-test-" }),
        NodeCrypto.layer,
      ),
    ),
    Layer.provideMerge(NodeServices.layer),
  );
};

it.effect.each([
  { mode: "default", input: {}, images: false },
  { mode: "explicit image", input: { includeImage: true }, images: true },
])("returns fresh $mode snapshots on repeated MCP calls", ({ input, images }) =>
  Effect.scoped(
    Effect.gen(function* () {
      const server = yield* McpServer.McpServer;
      const broker = yield* PreviewAutomationBroker.PreviewAutomationBroker;
      const connected = yield* Deferred.make<void>();
      const png =
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jRZkAAAAASUVORK5CYII=";
      const page = {
        url: "http://example.test/",
        loading: false,
        visibleText: "Save your changes",
        accessibilityTree: { role: "document", name: "Example" },
        consoleEntries: [],
        networkEntries: [],
        actionTimeline: [],
      };
      const screenshot = { mimeType: "image/png", width: 1, height: 1 };
      let requests = 0;
      const events = yield* broker.connect({ clientId: "mcp-image-option-client", environmentId });
      yield* Stream.runForEach(events, (event) => {
        if (event.type === "connected") return Deferred.succeed(connected, undefined);
        requests += 1;
        expect(event.request).toMatchObject({
          operation: "snapshot",
          tabId: alternateTabId,
          threadId,
        });
        expect(event.request.input).toEqual(
          images && requests !== 7 ? {} : { pixelsRequired: false },
        );
        return broker.respond({
          clientId: "mcp-image-option-client",
          connectionId: event.connectionId,
          requestId: event.request.requestId,
          ok: true,
          result: {
            ...page,
            title: `Snapshot ${requests}`,
            screenshot:
              images || requests === 7 ? { ...screenshot, data: png } : { width: 1, height: 1 },
          },
        });
      }).pipe(Effect.forkScoped);
      yield* Deferred.await(connected);

      for (const call of [1, 2, 3, 4, 5, 6]) {
        const snapshot = yield* server
          .callTool({
            name: "preview_snapshot",
            arguments: { ...input, tabId: alternateTabId },
          })
          .pipe(
            Effect.provideService(McpInvocationContext.McpInvocationContext, invocation),
            Effect.provideService(McpSchema.McpServerClient, client),
          );
        const metadata = { ...page, title: `Snapshot ${call}`, screenshot };
        const { accessibilityTree: _tree, ...boundedMetadata } = metadata;
        expect(snapshot.isError).toBe(false);
        expect(snapshot.structuredContent).toEqual({
          ...boundedMetadata,
          omitted: ["accessibilityTree (use preview_evaluate)"],
        });
        const [identity, text, ...rest] = snapshot.content;
        expect(identity?.type === "text" ? decodeJsonText(identity.text) : null).toEqual({
          url: page.url,
        });
        expect(text?.type === "text" ? decodeJsonText(text.text) : null).toEqual(boundedMetadata);
        expect(rest).toEqual([
          {
            type: "text",
            text: "Snapshot text was bounded. Omitted: accessibilityTree (use preview_evaluate).",
          },
          ...(images
            ? [
                {
                  type: "image",
                  mimeType: "image/png",
                  data: new Uint8Array(Buffer.from(png, "base64")),
                },
              ]
            : []),
        ]);
      }

      const nextDefault = yield* server
        .callTool({
          name: "preview_snapshot",
          arguments: { tabId: alternateTabId },
        })
        .pipe(
          Effect.provideService(McpInvocationContext.McpInvocationContext, invocation),
          Effect.provideService(McpSchema.McpServerClient, client),
        );
      expect(nextDefault.content.map((content) => content.type)).toEqual(["text", "text", "text"]);
      expect(nextDefault.structuredContent).toMatchObject({ title: "Snapshot 7", screenshot });
      expect(nextDefault.structuredContent).not.toHaveProperty("accessibilityTree");
      expect(requests).toBe(7);
    }),
  ).pipe(Effect.provide(layerTest)),
);

it.effect("saves the uncapped screenshot while the agent sees the capped one", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const server = yield* McpServer.McpServer;
      const broker = yield* PreviewAutomationBroker.PreviewAutomationBroker;
      const connected = yield* Deferred.make<void>();
      const capped =
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jRZkAAAAASUVORK5CYII=";
      const full =
        "iVBORw0KGgoAAAANSUhEUgAAAAIAAAACCAAAAABX3VL4AAAADklEQVR4nGNgYGBgYAAAAAYAAXKCmeoAAAAASUVORK5CYII=";
      const events = yield* broker.connect({ clientId: "mcp-save-client", environmentId });
      yield* Stream.runForEach(events, (event) => {
        if (event.type === "connected") return Deferred.succeed(connected, undefined);
        expect(event.request.input).toEqual({ fullScreenshot: true });
        return broker.respond({
          clientId: "mcp-save-client",
          connectionId: event.connectionId,
          requestId: event.request.requestId,
          ok: true,
          result: {
            ...snapshotResult,
            screenshot: { mimeType: "image/png", data: capped, width: 1, height: 1 },
            fullScreenshot: { data: full, width: 2, height: 2 },
          },
        });
      }).pipe(Effect.forkScoped);
      yield* Deferred.await(connected);

      const snapshot = yield* server
        .callTool({
          name: "preview_snapshot",
          arguments: { tabId: alternateTabId, save: true, includeImage: true },
        })
        .pipe(
          Effect.provideService(McpInvocationContext.McpInvocationContext, invocation),
          Effect.provideService(McpSchema.McpServerClient, client),
        );
      const { screenshotPath } = snapshot.structuredContent as { readonly screenshotPath: string };
      const saved = yield* (yield* FileSystem.FileSystem).readFile(screenshotPath);

      expect(Buffer.from(saved).toString("base64")).toBe(full);
      expect(snapshot.structuredContent).not.toHaveProperty("fullScreenshot");
      expect(snapshot.content.at(-1)).toEqual({
        type: "image",
        mimeType: "image/png",
        data: new Uint8Array(Buffer.from(capped, "base64")),
      });
    }),
  ).pipe(Effect.provide(layerTest)),
);

it.effect("keeps screenshot results only for provider instances that recover them", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const sessions = yield* McpProviderSessions.McpProviderSessions;
      const png =
        "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jRZkAAAAASUVORK5CYII=";
      yield* serveSnapshots("mcp-capture-client", {
        ...snapshotResult,
        screenshot: { mimeType: "image/png", data: png, width: 1, height: 1 },
      });
      const args = { tabId: alternateTabId, includeImage: true };

      yield* callSnapshot(args);
      expect(yield* sessions.takeToolResult(threadId, "preview_snapshot", args)).toBeUndefined();

      yield* sessions.recoversToolResultImages(invocation.thread.providerInstanceId);
      yield* callSnapshot(args);
      expect(yield* sessions.takeToolResult(threadId, "preview_snapshot", args)).toMatchObject({
        content: [{ type: "image", mimeType: "image/png", data: png }],
        structuredContent: {
          url: snapshotResult.url,
          screenshot: { mimeType: "image/png", width: 1, height: 1 },
        },
      });
    }),
  ).pipe(Effect.provide(layerTest.pipe(Layer.provideMerge(McpProviderSessions.layer)))),
);

it.effect("refuses preview tools to a client outside a thread before they run", () =>
  Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const readOnly = {
      ...invocation,
      thread: undefined,
      requestNamespace: "client:session-1",
      client: { sessionId: "session-1", label: "Claude Code", access: "read-only" as const },
    };
    const click = yield* server
      .callTool({ name: "preview_act", arguments: { action: "click", locator: "text=Send" } })
      .pipe(
        Effect.flip,
        Effect.provideService(McpInvocationContext.McpInvocationContext, readOnly),
        Effect.provideService(McpSchema.McpServerClient, client),
      );
    expect(click.message).toContain("Tool 'preview_act' not found");
  }).pipe(Effect.provide(layerTest)),
);

it.effect("advertises the compact input schema for every registered tool", () =>
  Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const tools: Record<string, Tool.Any> = PreviewToolkit.tools;

    expect(server.tools.length).toBe(Object.keys(tools).length);
    for (const { tool } of server.tools) {
      expect(tool.inputSchema, tool.name).toEqual(advertisedJsonSchema(tools[tool.name]!));
    }
  }).pipe(Effect.provide(layerTest)),
);

// The desktop cannot read the agent's disk, and the agent cannot read the person's.
it.effect("carries files between this host and a desktop tab", () =>
  Effect.gen(function* () {
    const broker = yield* PreviewAutomationBroker.PreviewAutomationBroker;
    const connected = yield* Deferred.make<void>();
    const fs = yield* FileSystem.FileSystem;
    const folder = yield* fs.makeTempDirectoryScoped({ prefix: "seszat-desktop-files-" });
    const path = join(folder, "note.txt");
    const content = "x".repeat(70_000);
    yield* Effect.promise(() => writeFile(path, content));
    const download = Buffer.from("Downloaded on the desktop");
    let received = "";
    let checks = 0;
    let missing = true;
    const events = yield* broker.connect(
      {
        clientId: "desktop",
        environmentId,
        supportedOperations: PREVIEW_AUTOMATION_DESKTOP_OPERATIONS,
      },
      { explainsRefusals: true },
    );
    const answer = (operation: string, input: Record<string, unknown>) => {
      if (operation === "upload") return { tabId: "tab", picker: { id: 3, multiple: false } };
      if (operation === "status") checks++;
      if (operation === "status")
        return {
          available: true,
          visible: false,
          tabId: "tab",
          url: "https://example.org/",
          title: "Page",
          loading: false,
          tabs: [{ tabId: "tab", url: "https://example.org/" }],
          transfers: [
            {
              id: "3f0c1c9e-7c39-4a53-9d9b-0a2f4d1f5b11",
              fileName: "report.txt",
              sizeBytes: download.length,
              url: "https://example.org",
              completedAt: "2026-12-23T20:00:00.000Z",
            },
          ],
        };
      if (input.op === "download" && missing) return { refused: "download" };
      if (input.op === "download")
        return { data: download.subarray(Number(input.offset)).toString("base64") };
      if (input.step === "data") received += Buffer.from(String(input.data), "base64").toString();
      if (input.step === "attach") return received === content ? {} : { refused: "upload" };
      const done = received.length === content.length;
      return {
        upload: "u",
        file: done ? 1 : 0,
        offset: done ? 0 : received.length,
        received: received.length,
      };
    };
    yield* Stream.runForEach(events, (event) =>
      event.type === "connected"
        ? Deferred.succeed(connected, undefined)
        : broker.respond({
            clientId: "desktop",
            connectionId: event.connectionId,
            requestId: event.request.requestId,
            ok: true,
            result: answer(event.request.operation, event.request.input as Record<string, unknown>),
          }),
    ).pipe(Effect.forkScoped);
    yield* Deferred.await(connected);

    const upload = yield* callTool("preview_act", {
      action: "upload",
      tabId: "tab",
      locator: "aria-ref=e1",
      paths: [path],
    });
    expect(upload.isError, JSON.stringify(upload.content)).toBe(false);
    expect(received).toBe(content);
    // One look at the page after the action, however many pieces the file has.
    expect(checks).toBe(1);

    // A file that cannot be copied must not hide the page or its question.
    const without = yield* callTool("preview_status", { tabId: "tab" });
    expect(without.structuredContent).toMatchObject({ tabId: "tab", title: "Page" });
    expect(without.structuredContent).not.toHaveProperty("downloads");
    missing = false;
    const status = yield* callTool("preview_status", {});
    const [saved] = (
      status.structuredContent as { downloads: { path: string; fileName: string }[] }
    ).downloads;
    expect(saved!.fileName).toBe("report.txt");
    expect(yield* Effect.promise(() => readFile(saved!.path, "utf8"))).toBe(download.toString());
    expect(status.structuredContent).not.toHaveProperty("transfers");
  }).pipe(Effect.provide(layerTest)),
);

it.effect("checks each preview_act action against that action's own input", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const inputs = yield* serveSnapshots("mcp-act-client", {});

      const missingKey = yield* callTool("preview_act", { action: "press" });
      expect(missingKey.isError).toBe(true);
      expect(inputs).toEqual([]);

      const click = yield* callTool("preview_act", {
        action: "click",
        locator: "text=Send",
        key: "Enter",
      });
      expect(click.isError).toBe(false);
      expect(inputs[0]).toEqual({ locator: "text=Send" });

      const beforeDesktopMod = inputs.length;
      const desktopModClick = yield* callTool("preview_act", {
        action: "click",
        locator: "text=Photo",
        modifiers: ["Control"],
      });
      expect(desktopModClick.isError).toBe(true);
      expect(JSON.stringify(desktopModClick.content)).toContain("Use a plain click there.");
      expect((yield* callTool("preview_act", { action: "click", x: 1, y: 1 })).isError).toBe(true);
      expect(inputs).toHaveLength(beforeDesktopMod);

      const badMod = yield* callTool("preview_act", {
        action: "hover",
        locator: "text=Photo",
        modifiers: ["Control"],
      });
      expect(badMod.isError).toBe(true);

      yield* callTool("preview_act", { action: "type", selector: "#name", text: "Ada" });
      expect(inputs.at(-2)).toEqual({ selector: "#name", text: "Ada" });

      const serverInputs = yield* serveSnapshots(SERVER_BROWSER_AUTOMATION_CLIENT_ID, {});
      yield* callTool("preview_open", { url: "https://example.org", reuseExistingTab: false });
      const serverModClick = yield* callTool("preview_act", {
        action: "click",
        locator: "text=Photo",
        modifiers: ["Control"],
      });
      expect(serverModClick.isError).toBe(false);
      expect(serverInputs.at(-2)).toEqual({ locator: "text=Photo", modifiers: ["Control"] });
      const source = { x: 20, y: 30 };
      for (const target of ["text=Photo", { x: 90, y: 120 }]) {
        expect((yield* callTool("preview_act", { action: "drag", source, target })).isError).toBe(
          false,
        );
        expect(serverInputs.at(-2)).toEqual({ source, target });
      }
      const invalid = yield* Effect.flip(
        callTool("preview_act", { action: "drag", source, target: { x: 2 } }),
      );
      expect(invalid.message).toContain('["target"]["y"]');
    }),
  ).pipe(Effect.provide(layerTest)),
);

it.effect("decodes null optional arguments the way it decodes omitted ones", () => {
  const calls: Array<unknown> = [];
  return Effect.gen(function* () {
    const thread = { threadId: "thread-null-arguments" };
    yield* callTool("seszat_thread_read", thread);
    yield* callTool("seszat_thread_read", { ...thread, afterPosition: null, view: null });
    yield* callTool("delegate_task", { task: "Inspect", complexity: "routine" });
    yield* callTool("delegate_task", {
      task: "Inspect",
      title: null,
      complexity: "routine",
      excludeFamilies: null,
    });
    yield* callTool("seszat_project_update", { projectId: "project-1", projectIcon: null });

    expect(calls).toHaveLength(5);
    expect(calls[1]).toEqual(calls[0]);
    expect(calls[3]).toEqual(calls[2]);
    expect(calls[4]).toStrictEqual({ projectId: "project-1", projectIcon: null });
  }).pipe(Effect.provide(layerRecordingTools(calls)));
});

it.effect("rejects arguments a tool does not declare instead of dropping them", () => {
  const calls: Array<unknown> = [];
  return Effect.gen(function* () {
    const launch = yield* Effect.flip(
      callTool("seszat_thread_launch", { title: "Repro", scratch: true, prompt: "say hi" }),
    );
    const wait = yield* Effect.flip(
      callTool("seszat_thread_wait", { threadId: "thread-excess-arguments", timeout: 5_000 }),
    );

    expect(calls).toEqual([]);
    expect(launch.message).toContain('Unknown argument "prompt"');
    expect(wait.message).toContain('Unknown argument "timeout"');
  }).pipe(Effect.provide(layerRecordingTools(calls)));
});

it.effect(
  "clamps t3_thread_read page sizes above their maximum instead of rejecting the call",
  () => {
    const calls: Array<unknown> = [];
    return Effect.gen(function* () {
      const thread = { threadId: "thread-clamped-arguments" };
      // Codex never shows the model these bounds, so an over-large page must still read.
      yield* callTool("seszat_thread_read", {
        ...thread,
        limit: 150,
        runLimit: 80,
        maxCharsPerItem: 60_000,
      });
      yield* callTool("seszat_thread_read", {
        ...thread,
        limit: 100,
        runLimit: 50,
        maxCharsPerItem: 20_000,
      });
      yield* callTool("seszat_thread_read", {
        ...thread,
        limit: 7,
        runLimit: 1,
        maxCharsPerItem: 1,
      });

      expect(calls).toEqual([
        { ...thread, limit: 100, runLimit: 50, maxCharsPerItem: 20_000 },
        { ...thread, limit: 100, runLimit: 50, maxCharsPerItem: 20_000 },
        { ...thread, limit: 7, runLimit: 1, maxCharsPerItem: 1 },
      ]);
    }).pipe(Effect.provide(layerRecordingTools(calls)));
  },
);

it.effect("bounds large ARIA trees without dropping every server locator", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const accessibilityTree = Array.from(
        { length: 2_000 },
        (_, index) => `- button "删除 ${index}" [ref=t3-snapshot-e${index}]`,
      ).join("\n");
      const visibleText = Array.from({ length: 700 }, (_, index) => `Row ${index} value`).join(
        "\n",
      );
      yield* serveSnapshots("mcp-large-server-refs", {
        ...snapshotResult,
        visibleText,
        accessibilityTree,
      });
      const result = yield* callSnapshot({ includeImage: false });
      expect(result.isError).toBe(false);
      const metadata = result.structuredContent as {
        accessibilityTree: string;
        visibleText: string;
      };
      expect(metadata.visibleText.slice(0, 1_000)).toBe(visibleText.slice(0, 1_000));
      expect(metadata.accessibilityTree).toContain("[ref=t3-snapshot-e0]");
      expect(metadata.accessibilityTree.length).toBeLessThan(accessibilityTree.length);
      const body = result.content[1];
      expect(Buffer.byteLength(body?.type === "text" ? body.text : "", "utf8")).toBeLessThanOrEqual(
        McpHttpServer.MAX_SNAPSHOT_TEXT_BYTES,
      );
    }),
  ).pipe(Effect.provide(layerTest)),
);

it.effect("keeps the snapshot text under the agent's output ceiling", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const pageText = "/Users/theo/Code/project\nClaude, Codex · 79 threads\n".repeat(600);
      const oversized = {
        ...snapshotResult,
        visibleText: pageText,
        accessibilityTree: { nodes: Array.from({ length: 2_000 }, (_, i) => ({ nodeId: `${i}` })) },
        consoleEntries: Array.from({ length: 100 }, (_, i) => ({
          level: "log",
          text: `entry ${i}`,
          timestamp: "t",
        })),
      };
      yield* serveSnapshots("mcp-bounded-client", oversized);

      const snapshot = yield* callSnapshot({ includeImage: false });

      expect(snapshot.isError).toBe(false);
      const [identity, text, notice] = snapshot.content;
      expect(identity?.type === "text" ? decodeJsonText(identity.text) : null).toEqual({
        url: oversized.url,
      });
      expect(text?.type).toBe("text");
      const body = text?.type === "text" ? text.text : "";
      expect(Buffer.byteLength(body, "utf8")).toBeLessThanOrEqual(
        McpHttpServer.MAX_SNAPSHOT_TEXT_BYTES,
      );
      const parsed = decodeJsonText(body) as {
        readonly accessibilityTree?: unknown;
        readonly visibleText: string;
        readonly consoleEntries: ReadonlyArray<{ readonly text: string }>;
      };
      expect(parsed.accessibilityTree).toBeUndefined();
      expect(parsed.visibleText.length).toBeLessThanOrEqual(8_001);
      expect(parsed.consoleEntries).toHaveLength(40);
      expect(parsed.consoleEntries[0]?.text).toBe("entry 60");
      expect(notice?.type === "text" ? notice.text : "").toContain("accessibilityTree");
      expect(notice?.type === "text" ? notice.text : "").toContain("60 older console entries");
      expect(snapshot.structuredContent).toEqual({
        ...parsed,
        omitted: expect.arrayContaining(["60 older console entries"]),
      });
    }),
  ).pipe(Effect.provide(layerTest)),
);

it.effect(
  "a tool asks a sessionless client for approval and reads the answer on the next call",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const registryContext = yield* Layer.build(layerSessionRegistry);
        const registry = Context.get(registryContext, McpSessionRegistry.McpSessionRegistry);
        const issued = yield* registry.issue({
          threadId: ThreadId.make("thread-provider"),
          providerInstanceId: ProviderInstanceId.make("claudeAgent"),
          capabilities: new Set(["orchestration"]),
        });
        const token = issued.config.authorizationHeader.slice("Bearer ".length);
        const AskToolkit = Toolkit.make(
          Tool.make("ask", {
            description: "Asks for approval.",
            success: Schema.Struct({ answer: Schema.String }),
          }),
        );
        let runs = 0;
        const layerServer = McpHttpServer.layerMcpTransport(
          McpHttpServer.toolkitRegistration(
            AskToolkit,
            McpToolAccess.toLayer(AskToolkit, {
              ask: McpToolAccess.reads(() =>
                Effect.sync(() => runs++).pipe(
                  Effect.andThen(
                    McpClientInput.askApproval({
                      key: "go",
                      state: "state-1",
                      message: "Run it?",
                    }),
                  ),
                  Effect.map((answer) => ({ answer })),
                ),
              ),
            }),
          ),
        ).pipe(
          Layer.provide(ServerSettings.layerTest()),
          Layer.provide(Layer.succeedContext(registryContext)),
        );
        yield* HttpRouter.serve(layerServer, {
          disableListenLog: true,
          disableLogger: true,
        }).pipe(Layer.build);
        const httpClient = (yield* HttpClient.HttpClient).pipe(
          HttpClient.mapRequest(HttpClientRequest.bearerToken(token)),
        );
        const call = (clientCapabilities: object, continuation: object = {}) =>
          httpClient
            .post("/mcp", {
              headers: {
                accept: "application/json, text/event-stream",
                "mcp-method": "tools/call",
                "mcp-name": "ask",
                "mcp-protocol-version": "2026-07-28",
              },
              body: HttpBody.text(
                JSON.stringify({
                  jsonrpc: "2.0",
                  id: 1,
                  method: "tools/call",
                  params: {
                    name: "ask",
                    arguments: {},
                    ...continuation,
                    _meta: {
                      "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                      "io.modelcontextprotocol/clientCapabilities": clientCapabilities,
                      "io.modelcontextprotocol/clientInfo": { name: "mcp-test", version: "1.0.0" },
                    },
                  },
                }),
                "application/json",
              ),
            })
            .pipe(
              Effect.flatMap((response) => response.json),
              Effect.map((body) => (body as { readonly result: Record<string, unknown> }).result),
            );
        const canAsk = { elicitation: { form: {} } };

        const asked = yield* call(canAsk);
        expect(asked).toMatchObject({
          resultType: "input_required",
          requestState: "state-1",
          inputRequests: {
            go: {
              method: "elicitation/create",
              params: {
                mode: "form",
                message: "Run it?",
                requestedSchema: { type: "object", properties: {} },
              },
            },
          },
        });
        const answer = (action: string, requestState: string) =>
          call(canAsk, { inputResponses: { go: { action } }, requestState });
        expect(yield* answer("accept", "state-1")).toMatchObject({
          structuredContent: { answer: "accepted" },
        });
        expect(yield* answer("decline", "state-1")).toMatchObject({
          structuredContent: { answer: "declined" },
        });
        // An answer given for another state is not an answer to this question.
        expect(yield* answer("accept", "state-0")).toMatchObject({ resultType: "input_required" });
        expect(yield* call({})).toMatchObject({ structuredContent: { answer: "unavailable" } });
        // A client that takes only URL requests cannot show this one.
        expect(yield* call({ elicitation: { url: {} } })).toMatchObject({
          structuredContent: { answer: "unavailable" },
        });
        expect(runs).toBe(6);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("answers 2026-07-28 discovery and keeps 2025-06-18 as the initialize fallback", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const registryContext = yield* Layer.build(layerSessionRegistry);
      const registry = Context.get(registryContext, McpSessionRegistry.McpSessionRegistry);
      const issued = yield* registry.issue({
        threadId: ThreadId.make("thread-provider"),
        providerInstanceId: ProviderInstanceId.make("codex"),
        capabilities: new Set(["orchestration"]),
      });
      const token = issued.config.authorizationHeader.slice("Bearer ".length);
      const ProbeToolkit = Toolkit.make(
        Tool.make("probe", {
          description: "Reports success.",
          success: Schema.Struct({ ok: Schema.Boolean }),
        }),
      );
      const layerServer = McpHttpServer.layerMcpTransport(
        McpHttpServer.toolkitRegistration(
          ProbeToolkit,
          McpToolAccess.toLayer(ProbeToolkit, {
            probe: McpToolAccess.reads(() => Effect.succeed({ ok: true })),
          }),
        ),
      ).pipe(
        Layer.provide(ServerSettings.layerTest()),
        Layer.provide(Layer.succeedContext(registryContext)),
      );
      yield* HttpRouter.serve(layerServer, {
        disableListenLog: true,
        disableLogger: true,
      }).pipe(Layer.build);
      const httpClient = (yield* HttpClient.HttpClient).pipe(
        HttpClient.mapRequest(HttpClientRequest.bearerToken(token)),
      );

      const discoverResponse = yield* httpClient.post("/mcp", {
        headers: {
          accept: "application/json, text/event-stream",
          "mcp-method": "server/discover",
          "mcp-protocol-version": "2026-07-28",
        },
        body: HttpBody.text(
          `{"jsonrpc":"2.0","id":1,"method":"server/discover","params":{"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{},"io.modelcontextprotocol/clientInfo":{"name":"mcp-test","version":"1.0.0"}}}}`,
          "application/json",
        ),
      });
      expect(discoverResponse.status).toBe(200);
      const discovered = (yield* discoverResponse.json) as {
        result: { supportedVersions: ReadonlyArray<string> };
      };
      expect(discovered.result.supportedVersions).toEqual(
        expect.arrayContaining(["2026-07-28", "2025-06-18"]),
      );

      const toolsResponse = yield* httpClient.post("/mcp", {
        headers: {
          accept: "application/json, text/event-stream",
          "mcp-method": "tools/list",
          "mcp-protocol-version": "2026-07-28",
        },
        body: HttpBody.text(
          JSON.stringify({
            jsonrpc: "2.0",
            id: 3,
            method: "tools/list",
            params: {
              _meta: {
                "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                "io.modelcontextprotocol/clientCapabilities": {},
                "io.modelcontextprotocol/clientInfo": { name: "mcp-test", version: "1.0.0" },
              },
            },
          }),
          "application/json",
        ),
      });
      expect(toolsResponse.status).toBe(200);
      const tools = (yield* toolsResponse.json) as {
        error?: unknown;
        result: { tools: ReadonlyArray<{ name: string }> };
      };
      expect(tools.error).toBeUndefined();
      expect(tools.result.tools).toEqual(
        expect.arrayContaining([expect.objectContaining({ name: "probe" })]),
      );

      // The Go MCP SDK sends this without request metadata, though 2026-07-28 does not define it.
      const rootsChanged = (
        client: HttpClient.HttpClient,
        message: object = {},
        headers: Record<string, string> = {},
      ) =>
        client.post("/mcp", {
          headers: {
            accept: "application/json, text/event-stream",
            "mcp-method": "notifications/roots/list_changed",
            "mcp-protocol-version": "2026-07-28",
            ...headers,
          },
          body: HttpBody.text(
            JSON.stringify({
              jsonrpc: "2.0",
              method: "notifications/roots/list_changed",
              params: {},
              ...message,
            }),
            "application/json",
          ),
        });
      const acknowledged = yield* rootsChanged(httpClient);
      expect(acknowledged.status).toBe(202);
      expect(yield* acknowledged.text).toBe("");
      expect((yield* rootsChanged(yield* HttpClient.HttpClient)).status).toBe(401);
      expect((yield* rootsChanged(httpClient, { id: 7 })).status).toBe(400);
      expect((yield* rootsChanged(httpClient, {}, { origin: "https://example.com" })).status).toBe(
        403,
      );

      const initializeResponse = yield* httpClient.post("/mcp", {
        headers: { accept: "application/json, text/event-stream" },
        body: HttpBody.text(
          `{"jsonrpc":"2.0","id":2,"method":"initialize","params":{"protocolVersion":"2099-01-01","capabilities":{},"clientInfo":{"name":"mcp-test","version":"1.0.0"}}}`,
          "application/json",
        ),
      });
      expect(initializeResponse.status).toBe(200);
      const initialized = (yield* initializeResponse.json) as {
        result: { protocolVersion: string };
      };
      expect(initialized.result.protocolVersion).toBe("2025-06-18");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("serves ACP agents that connect first and agents that send standalone requests", () =>
  Effect.gen(function* () {
    const ProbeToolkit = Toolkit.make(
      Tool.make("probe", {
        description: "Reports success.",
        success: Schema.Struct({ ok: Schema.Boolean }),
      }),
    );
    const meta = {
      "io.modelcontextprotocol/protocolVersion": "2026-07-28",
      "io.modelcontextprotocol/clientCapabilities": {},
      "io.modelcontextprotocol/clientInfo": { name: "acp-test", version: "1.0.0" },
    };
    const registryContext = yield* Layer.build(layerSessionRegistry);
    const issued = yield* Context.get(registryContext, McpSessionRegistry.McpSessionRegistry).issue(
      {
        threadId: ThreadId.make("thread-provider"),
        providerInstanceId: ProviderInstanceId.make("acpRegistry"),
        capabilities: new Set(["orchestration"]),
      },
    );
    yield* HttpRouter.serve(
      McpHttpServer.layerMcpTransport(
        McpHttpServer.toolkitRegistration(
          ProbeToolkit,
          McpToolAccess.toLayer(ProbeToolkit, {
            probe: McpToolAccess.reads(() => Effect.succeed({ ok: true })),
          }),
        ),
      ).pipe(
        Layer.provide(ServerSettings.layerTest()),
        Layer.provide(Layer.succeedContext(registryContext)),
      ),
      { disableListenLog: true, disableLogger: true },
    ).pipe(Layer.build);
    const { address } = yield* HttpServer.HttpServer;
    if (!("port" in address)) return expect.fail("expected a TCP address");
    const bridge = yield* makeAcpMcpOverAcpBridge({
      endpoint: `http://127.0.0.1:${address.port}/mcp`,
      authorization: issued.config.authorizationHeader,
      allocateConnectionId: Effect.succeed("connection"),
    });

    const { connectionId } = yield* bridge.connect({ serverId: "seszat" });
    yield* bridge.message({
      connectionId,
      method: "initialize",
      params: {
        protocolVersion: "2025-06-18",
        capabilities: {},
        clientInfo: { name: "acp-test", version: "1.0.0" },
      },
    });
    yield* bridge.notification({ connectionId, method: "notifications/initialized" });
    expect(
      yield* bridge.message({
        connectionId,
        method: "tools/call",
        params: { name: "probe", arguments: {} },
      }),
    ).toMatchObject({ structuredContent: { ok: true } });

    const standalone = (method: string, params: Readonly<Record<string, Schema.Json>> = {}) =>
      bridge.message({
        serverId: "seszat",
        requestId: `request-${method}`,
        method,
        params: { ...params, _meta: meta },
      });
    expect(yield* standalone("server/discover")).toMatchObject({
      result: { supportedVersions: expect.arrayContaining(["2026-07-28"]) },
    });
    expect(yield* standalone("tools/call", { name: "probe", arguments: {} })).toMatchObject({
      result: { structuredContent: { ok: true } },
    });
    expect(yield* standalone("no/such-method")).toMatchObject({ error: { code: -32601 } });

    const subscription = yield* standalone("subscriptions/listen", {
      notifications: { toolsListChanged: true },
    }).pipe(Effect.exit, Effect.forkChild({ startImmediately: true }));
    yield* bridge.stopCalls;
    yield* standalone("tools/call", { name: "probe", arguments: {} });
    expect(subscription.pollUnsafe()).toBeUndefined();
    yield* bridge.dispose;
    expect(yield* Fiber.join(subscription)).toMatchObject({ _tag: "Failure" });
  }).pipe(Effect.scoped, Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("admits provider and OAuth client credentials and points only clients at OAuth", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const registryContext = yield* Layer.build(layerSessionRegistry);
      const registry = Context.get(registryContext, McpSessionRegistry.McpSessionRegistry);
      const providerIssued = yield* registry.issue({
        threadId: ThreadId.make("thread-provider"),
        providerInstanceId: ProviderInstanceId.make("codex"),
        capabilities: new Set(["orchestration"]),
      });
      const providerToken = providerIssued.config.authorizationHeader.slice("Bearer ".length);
      const clientToken = "client-payload.client-signature";
      const clientScope: McpInvocationContext.McpInvocationScope = {
        environmentId,
        requestNamespace: "client:session-1",
        thread: undefined,
        client: { sessionId: "session-1", label: "Claude Code", access: "auto" },
        capabilities: new Set(["orchestration"]),
        issuedAt: 1,
      };
      const seen: Array<McpInvocationContext.McpInvocationScope> = [];
      const ProbeToolkit = Toolkit.make(
        Tool.make("probe", {
          description: "Reports the caller.",
          success: Schema.Struct({ ok: Schema.Boolean }),
          failure: OrchestratorMcpFailure,
          failureMode: "return",
          dependencies: [McpInvocationContext.McpInvocationContext],
        }),
      );
      const serverLayer = McpHttpServer.layerMcpTransport(
        McpHttpServer.toolkitRegistration(
          ProbeToolkit,
          McpToolAccess.toLayer(ProbeToolkit, {
            probe: McpToolAccess.reads(() =>
              McpInvocationContext.McpInvocationContext.pipe(
                Effect.tap((scope) => Effect.sync(() => seen.push(scope))),
                Effect.as({ ok: true }),
              ),
            ),
          }),
        ),
      ).pipe(
        Layer.provide(ServerSettings.layerTest()),
        Layer.provide(Layer.succeedContext(registryContext)),
        Layer.provide(
          Layer.succeed(McpHttpServer.McpClientAuthenticator, {
            authenticate: (request) =>
              Effect.succeed(
                request.headers.authorization === `Bearer ${clientToken}` ? clientScope : undefined,
              ),
          }),
        ),
        Layer.provide(ServerHttp.layerBrowserApiCors),
        Layer.provide(
          ServerConfig.layerTest(process.cwd(), { prefix: "t3-mcp-origin-test-" }).pipe(
            Layer.provide(NodeServices.layer),
          ),
        ),
      );
      const traced = recordSpans();
      yield* HttpRouter.serve(serverLayer, { disableListenLog: true, disableLogger: true }).pipe(
        Layer.build,
        Effect.withTracer(traced.tracer),
      );
      const httpClient = yield* HttpClient.HttpClient;
      const call = (token: string | undefined) =>
        Effect.gen(function* () {
          const headers = {
            accept: "application/json, text/event-stream",
            ...(token === undefined ? {} : { authorization: `Bearer ${token}` }),
          };
          const initialize = yield* httpClient.post("/mcp", {
            headers,
            body: HttpBody.text(
              `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"probe","version":"1.0.0"}}}`,
              "application/json",
            ),
          });
          if (initialize.status !== 200) return initialize;
          return yield* httpClient.post("/mcp", {
            headers: {
              ...headers,
              "mcp-session-id": initialize.headers["mcp-session-id"]!,
              "mcp-protocol-version": "2025-06-18",
            },
            body: HttpBody.text(
              `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"probe","arguments":{}}}`,
              "application/json",
            ),
          });
        });

      expect((yield* call(providerToken)).status).toBe(200);
      // The tool gets its own span, without its arguments, which starts once authentication has ended.
      const toolSpan = traced.spans.find((span) => span.name === "mcp.tool.probe");
      expect(Object.fromEntries(toolSpan?.attributes ?? [])).toEqual({
        "rpc.system": "mcp",
        "rpc.method": "tools/call",
        "mcp.tool.name": "probe",
      });
      const authSpan = traced.spans.find(
        (span) =>
          span.name === "McpHttpServer.authenticateRequest" && span.traceId === toolSpan?.traceId,
      );
      expect(authSpan).toBeDefined();
      expect(traced.order.slice(0, traced.order.indexOf(`start ${toolSpan?.spanId}`))).toContain(
        `end ${authSpan?.spanId}`,
      );
      expect((yield* call(clientToken)).status).toBe(200);
      expect(seen.map((scope) => scope.requestNamespace)).toEqual([
        providerIssued.config.providerSessionId,
        "client:session-1",
      ]);

      const missing = yield* call(undefined);
      expect(missing.status).toBe(401);
      expect(missing.headers["www-authenticate"]).toMatch(
        /^Bearer resource_metadata="http:\/\/[^"]+\/\.well-known\/oauth-protected-resource\/mcp"$/,
      );

      const expiredClient = yield* call("stale-payload.stale-signature");
      expect(expiredClient.headers["www-authenticate"]).toContain("resource_metadata=");
      expect(expiredClient.headers["www-authenticate"]).toContain('error="invalid_token"');

      const spansBeforeRejection = traced.spans.length;
      const deadProvider = yield* call("deadProviderToken");
      expect(deadProvider.status).toBe(401);
      expect(deadProvider.headers["www-authenticate"]).toBe('Bearer error="invalid_token"');
      // A rejected credential is recorded on the auth span, and nothing is handled.
      const rejectedSpans = traced.spans.slice(spansBeforeRejection);
      expect(
        rejectedSpans
          .filter((span) => span.name === "McpHttpServer.authenticateRequest")
          .map((span) => span.events.map(([name]) => name)),
      ).toEqual([[expect.stringContaining("unknown_or_expired_token")]]);
      expect(
        rejectedSpans.filter(
          (span) => span.name.startsWith("mcp.tool.") || span.name.startsWith("McpServer."),
        ),
      ).toEqual([]);

      // A present, disallowed Origin is refused with 403 before credentials or CORS answer.
      const foreignOrigin = (method: "POST" | "OPTIONS", token: string | undefined) =>
        httpClient.execute(
          HttpClientRequest.make(method)("/mcp", {
            headers: {
              origin: "https://untrusted.invalid",
              accept: "application/json, text/event-stream",
              "access-control-request-method": "POST",
              ...(token === undefined ? {} : { authorization: `Bearer ${token}` }),
            },
            ...(method === "POST"
              ? {
                  body: HttpBody.text(
                    `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"probe","version":"1.0.0"}}}`,
                    "application/json",
                  ),
                }
              : {}),
          }),
        );
      expect((yield* foreignOrigin("POST", providerToken)).status).toBe(403);
      expect((yield* foreignOrigin("POST", undefined)).status).toBe(403);
      expect((yield* foreignOrigin("OPTIONS", undefined)).status).toBe(403);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("accepts case-insensitive MCP bearer schemes and diagnoses rejected credentials", () => {
  const messages: Array<unknown> = [];
  const logger = Logger.make(({ message }) => messages.push(message));
  const layerAuth = Layer.mergeAll(EnvironmentAuth.layer, McpSessionRegistry.layer).pipe(
    Layer.provideMerge(layerEnvironment),
    Layer.provideMerge(Sqlite.layerMemory),
    Layer.provide(ServerSecretStore.layer),
    Layer.provide(ManagedPolicy.layerTest()),
    Layer.provideMerge(ServerEnvironment.layerIdentity),
    Layer.provideMerge(
      ServerConfig.layerTest(process.cwd(), { prefix: "t3-mcp-auth-header-test-" }),
    ),
    Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
  );
  return Effect.scoped(
    Effect.gen(function* () {
      const auth = yield* EnvironmentAuth.EnvironmentAuth;
      const registry = yield* McpSessionRegistry.McpSessionRegistry;
      const issued = yield* registry.issue({
        threadId,
        providerInstanceId: ProviderInstanceId.make("codex"),
      });
      const providerToken = issued.config.authorizationHeader.slice("Bearer ".length);
      const oauth = yield* auth.issueMcpClientSession({
        label: "MCP header test",
        access: "read-only",
        peerLink: false,
        client: { deviceType: "bot" },
      });
      yield* HttpRouter.serve(
        McpHttpServer.layerMcpTransport(Layer.empty).pipe(
          Layer.provide(McpOAuth.layerMcpClientAuthenticator),
          Layer.provide(ServerSettings.layerTest()),
        ),
        { disableListenLog: true, disableLogger: true },
      ).pipe(Layer.build);
      const httpClient = yield* HttpClient.HttpClient;
      const initialize = (authorization?: string) =>
        httpClient.post("/mcp", {
          headers: {
            accept: "application/json, text/event-stream",
            ...(authorization === undefined ? {} : { authorization }),
          },
          body: HttpBody.text(
            `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"mcp-header-test","version":"1.0.0"}}}`,
            "application/json",
          ),
        });

      for (const scheme of ["Bearer", "bearer", "bEaReR"]) {
        for (const [kind, token] of [
          ["provider", providerToken],
          ["OAuth", oauth.token],
        ]) {
          const response = yield* initialize(`${scheme} ${token}`);
          expect.soft(response.status, `${kind} ${scheme}`).toBe(200);
        }
      }
      messages.length = 0;
      for (const [authorization, reason] of [
        [undefined, "missing_authorization_header"],
        [`Basic ${providerToken}`, "unsupported_scheme"],
        ["Bearer", "missing_bearer_token"],
        ["bEaReR ", "missing_bearer_token"],
        [`bearer ${providerToken.toUpperCase()}`, "unknown_or_expired_token"],
        [`bEaReR ${oauth.token.toUpperCase()}`, "unknown_or_expired_token"],
      ] as const) {
        const response = yield* initialize(authorization);
        expect(response.status).toBe(401);
        expect
          .soft(messages.at(-1))
          .toEqual(["rejected MCP request with an unusable credential", { reason }]);
        const body = yield* response.text;
        expect(body).not.toContain(providerToken);
        expect(body).not.toContain(oauth.token);
        expect(JSON.stringify(response.headers)).not.toContain(providerToken);
        expect(JSON.stringify(response.headers)).not.toContain(oauth.token);
      }
      yield* registry.revokeThread(threadId);
      yield* auth.revokeSession(oauth.sessionId);
      for (const token of [providerToken, oauth.token]) {
        expect((yield* initialize(`bearer ${token}`)).status).toBe(401);
      }
      expect(JSON.stringify(messages)).not.toContain(providerToken);
      expect(JSON.stringify(messages)).not.toContain(oauth.token);
      expect(JSON.stringify(messages)).not.toContain(providerToken.toUpperCase());
      expect(JSON.stringify(messages)).not.toContain(oauth.token.toUpperCase());
    }),
  ).pipe(
    Effect.provide(
      layerAuth.pipe(
        Layer.provideMerge(NodeHttpServer.layerTest),
        Layer.provideMerge(Logger.layer([logger], { mergeWithExisting: false })),
      ),
    ),
  );
});

it.effect("gives outside clients an upload URL on the origin their request reached", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const token = "outsideClientToken";
      const scope: McpInvocationContext.McpInvocationScope = {
        environmentId,
        requestNamespace: `client:${token}`,
        thread: undefined,
        client: { sessionId: token, label: "Hosted agent", access: "full-access" },
        capabilities: new Set(["orchestration"]),
        issuedAt: 1,
      };
      const serverLayer = McpHttpServer.layerMcpTransport(
        McpHttpServer.layerAttachmentToolkit,
      ).pipe(
        Layer.provide(ServerSettings.layerTest()),
        Layer.provide(McpToolAccessTestkit.liveThreadsLayer),
        Layer.provide(layerSessionRegistry),
        // Signs in the way an OAuth client such as a hosted ChatGPT app does.
        Layer.provide(
          Layer.succeed(McpHttpServer.McpClientAuthenticator)({
            authenticate: (request) =>
              Effect.succeed(
                request.headers.authorization === `Bearer ${token}` ? scope : undefined,
              ),
          }),
        ),
        Layer.provide(
          AssetSigner.layer.pipe(
            Layer.provideMerge(ServerSecretStore.layer),
            Layer.provideMerge(ServerConfig.layerTest(process.cwd(), { prefix: "t3-mcp-upload-" })),
            Layer.provideMerge(DocumentText.layer),
            Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
          ),
        ),
      );
      yield* HttpRouter.serve(serverLayer, { disableListenLog: true, disableLogger: true }).pipe(
        Layer.build,
      );
      const httpClient = yield* HttpClient.HttpClient;
      const prepareUpload = (proxyHeaders: Record<string, string>) =>
        Effect.gen(function* () {
          const headers = {
            accept: "application/json, text/event-stream",
            authorization: `Bearer ${token}`,
            ...proxyHeaders,
          };
          const initialize = yield* httpClient.post("/mcp", {
            headers,
            body: HttpBody.text(
              `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"probe","version":"1.0.0"}}}`,
              "application/json",
            ),
          });
          const response = yield* httpClient.post("/mcp", {
            headers: {
              ...headers,
              "mcp-session-id": initialize.headers["mcp-session-id"]!,
              "mcp-protocol-version": "2025-06-18",
            },
            body: HttpBody.text(
              JSON.stringify({
                jsonrpc: "2.0",
                id: 2,
                method: "tools/call",
                params: {
                  name: "seszat_attachment_prepare_upload",
                  arguments: {
                    upload: {
                      type: "image",
                      name: "shot.png",
                      mimeType: "image/png",
                      sizeBytes: 6,
                    },
                  },
                },
              }),
              "application/json",
            ),
          });
          const body = (yield* response.json) as {
            result: { structuredContent: { uploadUrl: string } };
          };
          return body.result.structuredContent;
        });

      const direct = yield* prepareUpload({});
      const { address } = yield* HttpServer.HttpServer;
      if (!NetAddress.isInetAddress(address)) throw new Error("Expected a TCP test server");
      expect(new URL(direct.uploadUrl).origin).toBe(`http://127.0.0.1:${address.port}`);

      const proxied = yield* prepareUpload({ "x-forwarded-proto": "https" });
      expect(new URL(proxied.uploadUrl).protocol).toBe("https:");
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "lists watch tools only to threads that are not delegated children, and forge tools only where the project has a forge",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const registryContext = yield* Layer.build(layerSessionRegistry);
        const registry = Context.get(registryContext, McpSessionRegistry.McpSessionRegistry);
        const supportContext = yield* Layer.build(
          makeLayerPullRequestsSupport("t3-mcp-pr-list-", (projectId) =>
            Effect.succeed(projectId !== "project-noForgeToken"),
          ),
        );
        const eventSink = Context.get(supportContext, EventSink.EventSinkV2);
        const issueFor = (name: string, subagent: boolean) =>
          Effect.gen(function* () {
            const tid = ThreadId.make(`thread-${name}`);
            yield* seedThread(eventSink, tid, ProjectId.make(`project-${name}`));
            const issued = yield* registry.issue({
              threadId: tid,
              providerInstanceId: ProviderInstanceId.make("codex"),
              capabilities: new Set(["pull-requests"]),
              subagent,
            });
            return issued.config.authorizationHeader.slice("Bearer ".length);
          });
        const parentToken = yield* issueFor("parentToken", false);
        const childToken = yield* issueFor("childToken", true);
        const noForgeToken = yield* issueFor("noForgeToken", false);
        const serverLayer = McpHttpServer.layerMcpTransport(
          McpHttpServer.layerPullRequestsToolkit,
        ).pipe(
          Layer.provide(Layer.succeedContext(registryContext)),
          Layer.provide(Layer.succeedContext(supportContext)),
        );
        yield* HttpRouter.serve(serverLayer, { disableListenLog: true, disableLogger: true }).pipe(
          Layer.build,
        );
        const httpClient = yield* HttpClient.HttpClient;
        const listedTools = (token: string) =>
          Effect.gen(function* () {
            const headers = {
              accept: "application/json, text/event-stream",
              authorization: `Bearer ${token}`,
            };
            const initialize = yield* httpClient.post("/mcp", {
              headers,
              body: HttpBody.text(
                `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"probe","version":"1.0.0"}}}`,
                "application/json",
              ),
            });
            const listed = yield* httpClient.post("/mcp", {
              headers: {
                ...headers,
                "mcp-session-id": initialize.headers["mcp-session-id"]!,
                "mcp-protocol-version": "2025-06-18",
              },
              body: HttpBody.text(
                `{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`,
                "application/json",
              ),
            });
            const body = (yield* listed.json) as {
              readonly result: { readonly tools: ReadonlyArray<{ readonly name: string }> };
            };
            return body.result.tools.map((tool) => tool.name);
          });

        const parentTools = yield* listedTools(parentToken);
        const childTools = yield* listedTools(childToken);
        expect(parentTools).toEqual(
          expect.arrayContaining([
            "link_pull_request",
            "watch_pull_request",
            "unwatch_pull_request",
          ]),
        );
        expect(childTools).toContain("link_pull_request");
        expect(childTools).not.toContain("watch_pull_request");
        expect(childTools).not.toContain("unwatch_pull_request");
        expect(parentTools).toEqual(
          expect.arrayContaining([
            "pull_request_read",
            "pull_request_review",
            "pull_request_merge",
            "ci_logs",
            "ci_rerun",
          ]),
        );
        const noForgeTools = yield* listedTools(noForgeToken);
        expect(noForgeTools).toEqual(
          expect.arrayContaining(["link_pull_request", "watch_pull_request"]),
        );
        expect(
          noForgeTools.filter((name) => name.startsWith("pull_request_") || name.startsWith("ci_")),
        ).toEqual([]);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

// Claude retries an MCP request after 5 seconds and gives up on the server after 30.
it.effect("waits on a thread's unanswered forge lookup once, not once per MCP request", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const lookupStarted = yield* Deferred.make<void>();
      const firstAnswer = yield* Deferred.make<boolean>();
      let lookups = 0;
      const registryContext = yield* Layer.build(layerSessionRegistry);
      const registry = Context.get(registryContext, McpSessionRegistry.McpSessionRegistry);
      // A `gh auth token` stuck on the secret service never hands back an answer in time.
      const supportContext = yield* Layer.build(
        makeLayerPullRequestsSupport("t3-mcp-pr-hung-", () =>
          Effect.suspend(() => {
            lookups += 1;
            return lookups === 1
              ? Deferred.succeed(lookupStarted, undefined).pipe(
                  Effect.andThen(Deferred.await(firstAnswer)),
                )
              : Effect.succeed(false);
          }),
        ),
      );
      const eventSink = Context.get(supportContext, EventSink.EventSinkV2);
      const hungThreadId = ThreadId.make("thread-hungForge");
      yield* seedThread(eventSink, hungThreadId, ProjectId.make("project-1"));
      const issued = yield* registry.issue({
        threadId: hungThreadId,
        providerInstanceId: ProviderInstanceId.make("claudeAgent"),
        capabilities: new Set(["pull-requests"]),
        subagent: false,
      });
      const token = issued.config.authorizationHeader.slice("Bearer ".length);
      const serverLayer = McpHttpServer.layerMcpTransport(
        McpHttpServer.layerPullRequestsToolkit,
      ).pipe(
        Layer.provide(Layer.succeedContext(registryContext)),
        Layer.provide(Layer.succeedContext(supportContext)),
      );
      yield* HttpRouter.serve(serverLayer, { disableListenLog: true, disableLogger: true }).pipe(
        Layer.build,
      );
      const httpClient = yield* HttpClient.HttpClient;
      const headers = {
        accept: "application/json, text/event-stream",
        authorization: `Bearer ${token}`,
      };
      const initialize = yield* httpClient
        .post("/mcp", {
          headers,
          body: HttpBody.text(
            `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"probe","version":"1.0.0"}}}`,
            "application/json",
          ),
        })
        .pipe(Effect.forkChild);
      yield* Deferred.await(lookupStarted);
      yield* TestClock.adjust("1 second");
      const initialized = yield* Fiber.join(initialize);
      expect(initialized.status).toBe(200);
      const listTools = httpClient
        .post("/mcp", {
          headers: {
            ...headers,
            "mcp-session-id": initialized.headers["mcp-session-id"]!,
            "mcp-protocol-version": "2025-06-18",
          },
          body: HttpBody.text(
            `{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}`,
            "application/json",
          ),
        })
        .pipe(
          Effect.flatMap((response) => response.json),
          Effect.map((body) =>
            (
              body as {
                readonly result: { readonly tools: ReadonlyArray<{ readonly name: string }> };
              }
            ).result.tools.map((tool) => tool.name),
          ),
        );

      // The handshake's next request answers at once, with forge tools listed, while the
      // lookup is still out.
      expect(yield* listTools).toContain("pull_request_read");
      expect(lookups).toBe(1);

      // Once the cached answer expires, a new lookup gets its own wait.
      yield* Deferred.succeed(firstAnswer, true);
      yield* TestClock.adjust("1 millis");
      yield* TestClock.adjust("61 seconds");
      expect(yield* listTools).not.toContain("pull_request_read");
      expect(lookups).toBe(2);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect(
  "narrows an OAuth client's modes to the Seszat-Mode-Limit it sends, and never widens them",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const clientToken = "client-payload.client-signature";
        const clientScope: McpInvocationContext.McpInvocationScope = {
          environmentId,
          requestNamespace: "client:linked",
          thread: undefined,
          client: { sessionId: "linked", label: "Seszat · laptop", access: "auto" },
          capabilities: new Set(["orchestration"]),
          issuedAt: 1,
        };
        // Starts a thread at the modes the gate hands it, so the outcome is those modes.
        const StartsToolkit = Toolkit.make(
          Tool.make("starts", {
            description: "Reports the modes a started thread would run with.",
            parameters: Schema.Struct({
              runtimeMode: Schema.optional(RuntimeMode),
              interactionMode: Schema.optional(ProviderInteractionMode),
            }),
            success: Schema.Struct({ modes: Schema.String }),
            failure: OrchestratorMcpFailure,
            failureMode: "return",
            dependencies: [
              McpInvocationContext.McpInvocationContext,
              ThreadManagementService.ThreadManagementService,
            ],
          }),
        );
        const serverLayer = McpHttpServer.layerMcpTransport(
          McpHttpServer.toolkitRegistration(
            StartsToolkit,
            McpToolAccess.toLayer(StartsToolkit, {
              starts: McpToolAccess.startsThreads(
                (input) => input,
                (_, modes) =>
                  Effect.succeed({ modes: `${modes.runtimeMode}/${modes.interactionMode}` }),
                "stamped",
              ),
            }),
          ),
        ).pipe(
          Layer.provide(ServerSettings.layerTest()),
          Layer.provide(McpToolAccessTestkit.liveThreadsLayer),
          Layer.provide(layerSessionRegistry),
          Layer.provide(
            Layer.succeed(McpHttpServer.McpClientAuthenticator, {
              authenticate: (request) =>
                Effect.succeed(
                  request.headers.authorization === `Bearer ${clientToken}`
                    ? clientScope
                    : undefined,
                ),
            }),
          ),
        );
        yield* HttpRouter.serve(serverLayer, { disableListenLog: true, disableLogger: true }).pipe(
          Layer.build,
        );
        const httpClient = yield* HttpClient.HttpClient;
        const decodeOutcome = Schema.decodeUnknownEffect(
          Schema.fromJsonString(
            Schema.Struct({
              result: Schema.Struct({
                content: Schema.Array(Schema.Struct({ text: Schema.String })),
              }),
            }),
          ),
        );
        const decodeText = Schema.decodeUnknownEffect(
          Schema.fromJsonString(
            Schema.Union([
              Schema.Struct({ modes: Schema.String }),
              Schema.Struct({ code: Schema.String }),
            ]),
          ),
        );
        /** Starts a thread as the client, with `limit` as Seszat-Mode-Limit; the HTTP status or the outcome. */
        const start = (limit: string | undefined, args: Record<string, string> = {}) =>
          Effect.gen(function* () {
            const headers = {
              accept: "application/json, text/event-stream",
              authorization: `Bearer ${clientToken}`,
              ...(limit === undefined ? {} : { "seszat-mode-limit": limit }),
            };
            const initialize = yield* httpClient.post("/mcp", {
              headers,
              body: HttpBody.text(
                `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"probe","version":"1.0.0"}}}`,
                "application/json",
              ),
            });
            if (initialize.status !== 200) return initialize.status;
            const response = yield* httpClient.post("/mcp", {
              headers: {
                ...headers,
                "mcp-session-id": initialize.headers["mcp-session-id"]!,
                "mcp-protocol-version": "2025-06-18",
              },
              body: HttpBody.text(
                JSON.stringify({
                  jsonrpc: "2.0",
                  id: 2,
                  method: "tools/call",
                  params: { name: "starts", arguments: args },
                }),
                "application/json",
              ),
            });
            const body = yield* decodeOutcome(yield* response.text);
            const outcome = yield* decodeText(
              body.result.content.map((part) => part.text).join(""),
            );
            return "code" in outcome ? outcome.code : outcome.modes;
          });

        // Approved for auto: without the header the client keeps its ceiling.
        expect(yield* start(undefined)).toBe("auto/default");
        // The header narrows both modes, and asking above it is refused.
        expect(yield* start("approval-required/plan")).toBe("approval-required/plan");
        expect(yield* start("approval-required/plan", { runtimeMode: "auto" })).toBe(
          "runtime_mode_escalation_denied",
        );
        expect(yield* start("auto-accept-edits/plan", { interactionMode: "default" })).toBe(
          "interaction_mode_escalation_denied",
        );
        // A broader header changes nothing: the approved ceiling still holds.
        expect(yield* start("full-access/default")).toBe("auto/default");
        expect(yield* start("full-access/default", { runtimeMode: "full-access" })).toBe(
          "runtime_mode_escalation_denied",
        );
        // A malformed header is refused before anything runs.
        expect(yield* start("auto")).toBe(400);
        expect(yield* start("auto/default/extra")).toBe(400);
        expect(yield* start("root/default")).toBe(400);
      }),
    ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);

it.effect("lists optional tools to a deferring client only after tool_search loads them", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const registryContext = yield* Layer.build(layerSessionRegistry);
      const registry = Context.get(registryContext, McpSessionRegistry.McpSessionRegistry);
      const issueFor = (name: string) =>
        registry
          .issue({
            threadId: ThreadId.make(`thread-${name}`),
            providerInstanceId: ProviderInstanceId.make("copilot"),
            capabilities: new Set(["orchestration", "device"]),
          })
          .pipe(Effect.map((issued) => issued.config.authorizationHeader.slice("Bearer ".length)));
      const deferringToken = yield* issueFor("deferringToken");
      const proxyToken = yield* issueFor("proxyToken");
      const otherToken = yield* issueFor("otherToken");
      const tool = (name: string, description: string) =>
        Tool.make(name, {
          description,
          parameters: Schema.Struct({ url: Schema.optional(Schema.String) }),
          success: Schema.Struct({ ok: Schema.Boolean }),
          failure: OrchestratorMcpFailure,
          failureMode: "return",
        });
      const disabledTool = Tool.make("disabled_secret", {
        description: "Hidden browser tool.",
        success: Schema.Struct({ ok: Schema.Boolean }),
        failure: OrchestratorMcpFailure,
        failureMode: "return",
      }).annotate(McpSchema.EnabledWhen, () => false);
      const oversizedTool = Tool.make("oversized_budget_tool", {
        description: "Budget boundary test tool with a giant schema.",
        parameters: Schema.Struct({
          payload: Schema.String.annotate({ description: "x".repeat(8_500) }),
        }),
        success: Schema.Struct({ ok: Schema.Boolean }),
        failure: OrchestratorMcpFailure,
        failureMode: "return",
      });
      const smallBudgetTool = Tool.make("small_budget_tool", {
        description: "Budget boundary test tool with a small schema.",
        parameters: Schema.Struct({ flag: Schema.optional(Schema.Boolean) }),
        success: Schema.Struct({ ok: Schema.Boolean }),
        failure: OrchestratorMcpFailure,
        failureMode: "return",
      });
      const OptionalToolkit = Toolkit.make(
        tool("delegate_task", "Delegates a task."),
        tool("preview_open", "Opens a browser preview."),
        tool("schedule_task", "Schedules a task."),
        oversizedTool,
        smallBudgetTool,
        disabledTool,
      );
      const reads = McpToolAccess.reads(() => Effect.succeed({ ok: true }));
      const pngBytes = new Uint8Array([
        137, 80, 78, 71, 13, 10, 26, 10, 0, 0, 0, 13, 73, 72, 68, 82, 0, 0, 0, 1, 0, 0, 0, 1,
      ]);
      const layerDevice = Layer.effect(
        DeviceService.DeviceService,
        Effect.map(DeviceService.DeviceService, (real) =>
          DeviceService.DeviceService.of({
            ...real,
            locateSession: () => Effect.succeedNone,
            sessionsForThread: (tid) =>
              Effect.succeed([
                {
                  threadId: tid,
                  hostId: "local",
                  deviceId: DeviceId.make("phone"),
                  platform: "ios",
                  openedAt: "2026-10-23T00:00:00Z",
                },
              ]),
            screenshot: () =>
              Effect.succeed({
                device: {
                  hostId: "local",
                  id: DeviceId.make("phone"),
                  platform: "ios" as const,
                  name: "iPhone",
                  version: "18.0",
                  booted: true,
                  physical: false,
                },
                png: pngBytes,
              }),
          }),
        ),
      ).pipe(Layer.provide(DeviceService.layer.pipe(Layer.provide(NetService.layer))));
      const serverLayer = McpHttpServer.layerMcpTransport(
        Layer.mergeAll(
          McpHttpServer.toolkitRegistration(
            OptionalToolkit,
            McpToolAccess.toLayer(OptionalToolkit, {
              delegate_task: reads,
              preview_open: reads,
              schedule_task: reads,
              oversized_budget_tool: reads,
              small_budget_tool: reads,
              disabled_secret: reads,
            }),
          ),
          McpHttpServer.layerDeviceToolkit,
          McpHttpServer.layerToolSearch,
        ),
      ).pipe(
        Layer.provide(layerDevice),
        Layer.provide(layerLiveThreadShell),
        Layer.provide(makeLayerMcpSupport("t3-mcp-proxy-test-")),
        Layer.provide(Layer.succeedContext(registryContext)),
      );
      yield* HttpRouter.serve(serverLayer, { disableListenLog: true, disableLogger: true }).pipe(
        Layer.build,
      );
      const httpClient = yield* HttpClient.HttpClient;
      const session = (token: string, exposure?: "deferred" | "deferred-proxy") =>
        Effect.gen(function* () {
          const headers = {
            accept: "application/json, text/event-stream",
            authorization: `Bearer ${token}`,
            ...(exposure === undefined ? {} : { "seszat-tool-exposure": exposure }),
          };
          const initialize = yield* httpClient.post("/mcp", {
            headers,
            body: HttpBody.text(
              `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"probe","version":"1.0.0"}}}`,
              "application/json",
            ),
          });
          const rpcRaw = (method: string, params: object) =>
            httpClient
              .post("/mcp", {
                headers: {
                  ...headers,
                  "mcp-session-id": initialize.headers["mcp-session-id"]!,
                  "mcp-protocol-version": "2025-06-18",
                },
                body: HttpBody.text(
                  JSON.stringify({ jsonrpc: "2.0", id: 2, method, params }),
                  "application/json",
                ),
              })
              .pipe(Effect.flatMap((response) => response.text));
          const rpc = (method: string, params: object) =>
            rpcRaw(method, params).pipe(
              // tool_search answers over SSE, after its list_changed notification.
              Effect.map((text): unknown =>
                text
                  .split("\n")
                  .filter((line) => line.startsWith("data: ") || line.startsWith("{"))
                  .map((line) => JSON.parse(line.replace(/^data: /u, "")) as { id?: number })
                  .find((message) => message.id === 2),
              ),
            );
          return {
            listed: rpc("tools/list", {}).pipe(
              Effect.map((body) =>
                (body as { result: { tools: ReadonlyArray<{ name: string }> } }).result.tools
                  .map((listed) => listed.name)
                  .sort(),
              ),
            ),
            callRaw: (name: string, args: object) =>
              rpcRaw("tools/call", { name, arguments: args }),
            call: (name: string, args: object) =>
              rpc("tools/call", { name, arguments: args }).pipe(
                Effect.map(
                  (body) =>
                    body as {
                      readonly result?: {
                        readonly isError?: boolean;
                        readonly structuredContent?: unknown;
                        readonly content?: ReadonlyArray<{
                          readonly type: string;
                          readonly text?: string;
                          readonly mimeType?: string;
                        }>;
                      };
                      readonly error?: { readonly message: string };
                    },
                ),
              ),
          };
        });

      const deferring = yield* session(deferringToken, "deferred");
      const proxying = yield* session(proxyToken, "deferred-proxy");
      const other = yield* session(otherToken);
      expect(yield* deferring.listed).toEqual(["delegate_task", "tool_search"]);
      expect(yield* proxying.listed).toEqual(["delegate_task", "tool_call", "tool_search"]);
      expect(yield* other.listed).toEqual([
        "delegate_task",
        "device_close",
        "device_list",
        "device_open",
        "device_screenshot",
        "oversized_budget_tool",
        "preview_open",
        "schedule_task",
        "small_budget_tool",
      ]);
      // Unlisted tools stay callable.
      expect((yield* deferring.call("schedule_task", {})).result?.structuredContent).toEqual({
        ok: true,
      });

      // Dynamic deferred mode (Copilot): omits inputSchema and adds matches to tools/list.
      expect(
        (yield* deferring.call("tool_search", { query: "browser" })).result?.structuredContent,
      ).toEqual({ tools: [{ name: "preview_open", description: "Opens a browser preview." }] });
      expect(yield* deferring.listed).toEqual(["delegate_task", "preview_open", "tool_search"]);

      // Proxy deferred mode (Antigravity): returns inputSchema, skips disabled tools and list_changed, keeps fixed list.
      const proxySearchRaw = yield* proxying.callRaw("tool_search", { query: "browser" });
      expect(proxySearchRaw).not.toContain("notifications/tools/list_changed");
      const proxySearch = yield* proxying.call("tool_search", { query: "browser" });
      expect(proxySearch.result?.structuredContent).toEqual({
        tools: [
          {
            name: "preview_open",
            description: "Opens a browser preview.",
            inputSchema: expect.objectContaining({ type: "object" }),
          },
        ],
      });
      expect(yield* proxying.listed).toEqual(["delegate_task", "tool_call", "tool_search"]);

      expect(
        (yield* proxying.call("tool_search", { query: "remind me tomorrow" })).result
          ?.structuredContent,
      ).toEqual({
        tools: [
          {
            name: "schedule_task",
            description: "Schedules a task.",
            inputSchema: expect.objectContaining({ type: "object" }),
          },
        ],
      });

      // An oversized schema falls back to name + description so the whole response stays <= 8 KB, while small matches keep schemas.
      const budgetSearch = yield* proxying.call("tool_search", { query: "budget" });
      const budgetPayload = budgetSearch.result?.structuredContent as {
        readonly tools: ReadonlyArray<{
          readonly name: string;
          readonly description: string;
          readonly inputSchema?: unknown;
        }>;
      };
      expect(Buffer.byteLength(JSON.stringify(budgetPayload), "utf8")).toBeLessThanOrEqual(8_000);
      expect(budgetPayload.tools).toEqual([
        {
          name: "oversized_budget_tool",
          description: "Budget boundary test tool with a giant schema.",
        },
        {
          name: "small_budget_tool",
          description: "Budget boundary test tool with a small schema.",
          inputSchema: expect.objectContaining({ type: "object" }),
        },
      ]);

      // tool_call invokes optional tools, preserves image content, blocks disabled/meta tools, and returns schema on bad args.
      expect(
        (yield* proxying.call("tool_call", { name: "schedule_task", arguments: {} })).result
          ?.structuredContent,
      ).toEqual({ ok: true });
      // Antigravity models copy agy's display-only toolSummary into the proxied arguments.
      expect(
        (yield* proxying.call("tool_call", {
          name: "schedule_task",
          arguments: { toolSummary: "Schedule a task" },
        })).result?.structuredContent,
      ).toEqual({ ok: true });
      // Core tools such as delegate_task also work through tool_call if the agent evicts them.
      expect(
        (yield* proxying.call("tool_call", { name: "delegate_task", arguments: {} })).result
          ?.structuredContent,
      ).toEqual({ ok: true });
      const imageCall = yield* proxying.call("tool_call", {
        name: "device_screenshot",
        arguments: {},
      });
      expect(imageCall.result?.content).toEqual(
        expect.arrayContaining([expect.objectContaining({ type: "image", mimeType: "image/png" })]),
      );
      const blockedMeta = yield* proxying.call("tool_call", { name: "tool_call", arguments: {} });
      expect(blockedMeta.error?.message).toContain("Cannot invoke 'tool_call'");
      const blockedDisabled = yield* proxying.call("tool_call", {
        name: "disabled_secret",
        arguments: {},
      });
      expect(blockedDisabled.error?.message).toContain("Tool 'disabled_secret' not found");
      const badArgs = yield* proxying.call("tool_call", {
        name: "preview_open",
        arguments: { url: 123 },
      });
      expect(badArgs.result?.isError).toBe(true);
      expect(badArgs.result?.content?.[0]?.text).toContain("Expected inputSchema:");
      expect(yield* other.listed).toEqual([
        "delegate_task",
        "device_close",
        "device_list",
        "device_open",
        "device_screenshot",
        "oversized_budget_tool",
        "preview_open",
        "schedule_task",
        "small_budget_tool",
      ]);
    }),
  ).pipe(Effect.provide(NodeHttpServer.layerTest)),
);
