// @effect-diagnostics-next-line nodeBuiltinImport:off - A fresh challenge for the simulated browser.
import { createHash, createHmac, randomBytes } from "node:crypto";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { expect, it } from "@effect/vitest";
import {
  AuthPersonClientScopes,
  AuthSessionId,
  EnvironmentId,
  PreviewTabId,
  RunId,
  SERVER_BROWSER_AUTOMATION_CLIENT_ID,
  ThreadId,
  WsRpcGroup,
} from "@seszat/contracts";
import { Deferred, Effect, Fiber, Stream } from "effect";
import * as TestClock from "effect/testing/TestClock";
import { PreviewTunnelDisabledError } from "../preview/PreviewTunnel.ts";
import { browserDevServers } from "./BrowserDevServers.ts";
import {
  authorizeOwnerBrowser,
  browserTabSession,
  desktopHost,
  makeBrowserVerifier,
} from "./BrowserTabs.ts";
import { liveThreadShell } from "./McpToolAccess.testkit.ts";
import { make } from "./PreviewAutomationBroker.ts";

// A turn ending must preserve just the confirmed tab, without forwarding pending or detached ports.
it.effect("only a confirmed tab can keep its own port between turns", () =>
  Effect.gen(function* () {
    const threadId = ThreadId.make("one");
    const dialed: number[] = [];
    const routes = browserDevServers(
      {
        watchTurnedOff: Effect.succeed(Effect.never),
        connect: ({ port }) => {
          dialed.push(port);
          return Effect.fail(new PreviewTunnelDisabledError());
        },
      },
      undefined,
    );
    const opens = [8080, 8081].map((port) => ({
      type: "request" as const,
      connectionId: "socket",
      request: {
        threadId,
        requestId: String(port),
        operation: "open" as const,
        input: { target: { kind: "environment-port", port } },
        timeoutMs: 1000,
      },
    }));
    yield* routes.track(Stream.fromIterable(opens)).pipe(
      Stream.tap((event) =>
        Effect.sync(() => {
          if (event.type === "request" && event.request.requestId === "8080") routes.retain("8080");
        }),
      ),
      Stream.runDrain,
    );
    const probe = (requestId: string, thread: string = threadId) =>
      routes
        .subscribe({ requestId, threadId: thread, streamId: "viewer" })
        .pipe(Stream.runDrain, Effect.flip);
    yield* probe("8081");
    yield* probe("8080", "two");
    expect(dialed).toEqual([]);
    yield* probe("8080");
    yield* routes.close({ threadId, requestId: "8080" });
    yield* probe("8080");
    expect(dialed).toEqual([8080]);
  }),
);

// An older desktop would do a plain click instead of a modified one, and its texts explain nothing.
it.effect("trusts a desktop to refuse input only after it says what it serves", () =>
  Effect.gen(function* () {
    const advertised = ["status", "click", "drag", "snapshot", "teleport"];
    expect(desktopHost(advertised).supportedOperations).toEqual([
      "status",
      "snapshot",
      "click",
      "drag",
    ]);
    // Watching never becomes control because of what the desktop offers.
    expect(desktopHost(advertised, true).supportedOperations).toEqual(["status", "snapshot"]);
    expect(desktopHost(undefined).supportedOperations).not.toContain("drag");

    const environmentId = EnvironmentId.make("host");
    const threadId = ThreadId.make("one");
    const click = (operations: string[] | undefined) =>
      Effect.gen(function* () {
        const broker = yield* make;
        const ready = yield* Deferred.make<void>();
        const { supportedOperations, explainsRefusals } = desktopHost(operations);
        const events = yield* broker.connect(
          { clientId: "desktop", environmentId, supportedOperations },
          { explainsRefusals },
        );
        yield* events.pipe(
          Stream.runForEach((event) =>
            event.type === "connected"
              ? Deferred.succeed(ready, undefined).pipe(Effect.asVoid)
              : broker.respond({
                  clientId: "desktop",
                  connectionId: event.connectionId,
                  requestId: event.request.requestId,
                  ok: false,
                  error: {
                    _tag: "PreviewAutomationExecutionError",
                    message: "The list is disabled.",
                  },
                }),
          ),
          Effect.forkScoped,
        );
        yield* Deferred.await(ready);
        const error = yield* Effect.flip(
          broker.invoke({
            scope: {
              environmentId,
              thread: {
                threadId,
                providerSessionId: "ps",
                providerInstanceId: liveThreadShell(threadId).providerInstanceId,
              },
              client: undefined,
              issuedAt: 1,
              requestNamespace: "test",
              capabilities: new Set(["preview"] as const),
            },
            operation: "click",
            input: { locator: "aria-ref=e1", modifiers: ["Shift"] },
          }),
        );
        return error.message;
      });
    expect(yield* click(advertised)).toContain("The list is disabled.");
    expect(yield* click(undefined)).toContain("do not support click modifiers");
  }).pipe(Effect.provide(NodeCrypto.layer)),
);

// Catches a scoped browser inheriting a conversation grant or falling back to the server after disconnect.
it.effect("pins the approved run to a one-use browser even with a preferred server online", () =>
  Effect.gen(function* () {
    const broker = yield* make;
    const environmentId = EnvironmentId.make("host");
    const threadId = ThreadId.make("one");
    const sessionId = AuthSessionId.make("client");
    const person = "alice";
    const shell = { ...liveThreadShell(threadId), ownerSubject: person };
    const scope = { threadId, runId: RunId.make("run:mcp-test"), access: "watch" as const };
    const proof = randomBytes(32).toString("hex");
    const browserId = createHash("sha256").update(proof).digest("hex");
    const key = randomBytes(32);
    const verify = makeBrowserVerifier(key);
    const header = approval(key, browserId, "watch");
    const socket = (value?: string) =>
      browserTabSession(
        broker,
        {
          sessionId,
          method: "bearer-access-token",
          subject: "oidc:alice",
          scopes: AuthPersonClientScopes,
        },
        { selfSubject: person, environmentOwnerSubject: "owner" },
        environmentId,
        () => Effect.succeed(shell),
        verify(value, ["ticket"]),
      );
    const session = socket(header);
    const subscribe = session.subscribe(proof, scope);
    const denied = (events: typeof subscribe) => Stream.runHead(events).pipe(Effect.flip);
    expect((yield* denied(socket().subscribe(proof, scope)))._tag).toBe(
      "EnvironmentAuthorizationError",
    );
    expect((yield* denied(session.subscribe(proof, { ...scope, access: "control" })))._tag).toBe(
      "EnvironmentAuthorizationError",
    );
    const preferred = yield* broker.connect(
      { clientId: "default", environmentId },
      { preferred: true },
    );
    const ready = yield* Deferred.make<void>();
    yield* preferred.pipe(
      Stream.runForEach((event) =>
        event.type === "connected"
          ? Deferred.succeed(ready, undefined).pipe(Effect.asVoid)
          : broker.respond({
              clientId: "default",
              connectionId: event.connectionId,
              requestId: event.request.requestId,
              ok: true,
              result: "default",
            }),
      ),
      Effect.forkScoped,
    );
    yield* Deferred.await(ready);
    const invoke = (
      id: ThreadId,
      operation: "status" | "waitFor" | "click" | "evaluate" = "status",
    ) =>
      broker.invoke({
        scope: {
          environmentId,
          thread: {
            threadId: id,
            providerSessionId: "ps",
            previewExecutor: { id: "turn", runId: scope.runId, isCurrent: Effect.succeed(true) },
            providerInstanceId: shell.providerInstanceId,
          },
          client: undefined,
          issuedAt: 1,
          requestNamespace: "test",
          capabilities: new Set(["preview"] as const),
        },
        operation,
        input: {},
      });
    expect(yield* invoke(threadId)).toBe("default");
    // Pausing before the first scoped operation must also override an older default assignment.
    yield* Stream.runHead(subscribe);
    expect(yield* Effect.flip(invoke(threadId))).toMatchObject({ browserReason: "disconnected" });
    const nextProof = randomBytes(32).toString("hex");
    const next = socket(
      approval(key, createHash("sha256").update(nextProof).digest("hex"), "watch"),
    );
    const connected = yield* Deferred.make<string>();
    const client = yield* next.subscribe(nextProof, scope).pipe(
      Stream.runForEach((event) =>
        event.type === "connected"
          ? Deferred.succeed(connected, event.connectionId).pipe(Effect.asVoid)
          : next.respond(nextProof, scope, {
              connectionId: event.connectionId,
              requestId: event.request.requestId,
              ok: true,
              result: "watch",
            }),
      ),
      Effect.forkScoped,
    );
    const connection = yield* Deferred.await(connected);
    // Adding a second tab must notify only the same active conversation on this socket.
    const mark = (id: string) => next.checkpoint(nextProof, connection, id, scope.runId);
    expect((yield* Effect.flip(mark("other")))._tag).toBe("EnvironmentAuthorizationError");
    expect(yield* mark(threadId)).toBeTypeOf("number");
    expect(yield* invoke(threadId)).toBe("watch");
    expect(yield* invoke(threadId, "waitFor")).toBe("watch");
    expect(yield* Effect.flip(invoke(threadId, "evaluate"))).toMatchObject({
      browserReason: "unsupported",
    });
    expect(yield* invoke(ThreadId.make("other"))).toBe("default");
    expect(yield* Effect.flip(invoke(threadId, "click"))).toMatchObject({
      _tag: "PreviewAutomationNoAvailableHostError",
      browserReason: "unsupported",
    });
    yield* Fiber.interrupt(client);
    expect((yield* denied(subscribe))._tag).toBe("EnvironmentAuthorizationError");
    expect(yield* Effect.flip(invoke(threadId))).toMatchObject({
      _tag: "PreviewAutomationNoAvailableHostError",
      browserReason: "disconnected",
    });
  }).pipe(Effect.provide(NodeCrypto.layer)),
);

// A queued open without a tab ID must stay on the old side of a login handoff.
it.effect(
  "checkpoints the local queue before slow authorization and binds it to one connection",
  () =>
    Effect.gen(function* () {
      const broker = yield* make;
      const environmentId = EnvironmentId.make("local");
      const threadId = ThreadId.make("local-thread");
      const ready = yield* Deferred.make<string>();
      const started = yield* Deferred.make<void>();
      const allow = yield* Deferred.make<boolean>();
      const events = yield* broker.connect(
        { clientId: "local", environmentId },
        {
          authorize: () =>
            Deferred.succeed(started, undefined).pipe(Effect.andThen(Deferred.await(allow))),
        },
      );
      yield* events.pipe(
        Stream.runForEach((event) =>
          event.type === "connected"
            ? Deferred.succeed(ready, event.connectionId).pipe(Effect.asVoid)
            : broker.respond({
                clientId: "local",
                connectionId: event.connectionId,
                requestId: event.request.requestId,
                ok: true,
                result: event.request.sequence,
              }),
        ),
        Effect.forkScoped,
      );
      const connection = yield* Deferred.await(ready);
      const runId = RunId.make("local-run");
      const scope = {
        environmentId,
        thread: {
          threadId,
          providerSessionId: "ps",
          previewExecutor: { id: "local", runId, isCurrent: Effect.succeed(true) },
          providerInstanceId: liveThreadShell(threadId).providerInstanceId,
        },
        client: undefined,
        issuedAt: 1,
        requestNamespace: "test",
        capabilities: new Set(["preview"] as const),
      };
      const open = broker.invoke<number>({
        scope,
        operation: "open",
        input: { profileId: "agent" },
      });
      const delayed = yield* open.pipe(Effect.forkScoped);
      yield* Deferred.await(started);
      expect(yield* broker.checkpoint("local", "stale")).toBeUndefined();
      expect(yield* broker.checkpoint("other", connection)).toBeUndefined();
      const firstAllowed = yield* broker.checkpoint("local", connection, { threadId, runId });
      expect(yield* broker.takeTabChange(scope)).toBe(true);
      expect(yield* broker.takeTabChange(scope)).toBe(false);
      yield* Deferred.succeed(allow, true);
      expect(firstAllowed).toBeGreaterThan(yield* Fiber.join(delayed));
      expect(yield* open).toBe(firstAllowed);
    }).pipe(Effect.provide(NodeCrypto.layer)),
);

function approval(
  key: Uint8Array,
  browserId: string,
  access: string,
  expires = Date.now() + 30_000,
) {
  const opening = "o".repeat(43);
  const device = "d".repeat(43);
  const signature = createHmac("sha256", key)
    .update(
      JSON.stringify([
        "ticket",
        opening,
        device,
        expires,
        "host",
        "alice",
        browserId,
        "one",
        "run:mcp-test",
        access,
      ]),
    )
    .digest("hex");
  return [opening, device, expires, signature].join(".");
}

// Catches a resumed route or a different RPC client replaying an operator approval.
it("binds one browser to the verified operator opening and the actual session ticket", () => {
  const key = randomBytes(32);
  const verify = makeBrowserVerifier(key);
  const claim = {
    environmentId: EnvironmentId.make("host"),
    person: "alice",
    browserId: "a".repeat(64),
    threadId: ThreadId.make("one"),
    runId: RunId.make("run:mcp-test"),
    access: "control" as const,
  };
  const header = approval(key, claim.browserId, claim.access);
  const check = (value = header, tickets = ["ticket"]) => verify(value, tickets)?.(claim);
  expect(
    [...WsRpcGroup.requests.keys()].filter((tag) =>
      /approveBrowser|consumeBrowserApproval/i.test(tag),
    ),
  ).toEqual([]);
  expect(check(header, ["other"])).toBe(false);
  expect(check(header, ["ticket", "other"])).toBeUndefined();
  expect(check(header.replace("o".repeat(43), "r".repeat(43)))).toBe(false);
  expect(check(header.replace("d".repeat(43), "x".repeat(43)))).toBe(false);
  expect(check(approval(key, claim.browserId, claim.access, Date.now() - 1))).toBe(false);
  expect(check(approval(randomBytes(32), claim.browserId, claim.access))).toBe(false);
  const consume = verify(header, ["ticket"]);
  for (const change of [
    { person: null },
    { browserId: "other" },
    { environmentId: EnvironmentId.make("other") },
    { threadId: ThreadId.make("other") },
    { runId: RunId.make("other") },
  ]) {
    expect(consume?.({ ...claim, ...change })).toBe(false);
  }
  expect(check()).toBe(true);
  expect(check()).toBe(false);
});

// Catches routine preview_open falling onto a local desktop browser, explicit desktop tabIds crossing over after disconnect, or subagents inheriting parent desktop tab routes.
it.effect(
  "routes server tabs and local desktop personal tabs per-tab without leaking grants or crossing over",
  () =>
    Effect.gen(function* () {
      const broker = yield* make;
      const environmentId = EnvironmentId.make("host");
      const rootId = ThreadId.make("root");
      const childId = ThreadId.make("child");
      const serverTabId = PreviewTabId.make("srv-1");
      const desktopTabId = PreviewTabId.make("desk-1");

      const serverRequests: Array<{
        operation: string;
        threadId: string;
        agentSessionId?: string;
      }> = [];
      const desktopRequests: Array<{ operation: string; threadId: string; tabId?: string }> = [];

      let ownerSubject: string | undefined;
      const serverReady = yield* Deferred.make<void>();
      const serverEvents = yield* broker.connect(
        { clientId: SERVER_BROWSER_AUTOMATION_CLIENT_ID, environmentId },
        {
          preferred: true,
          remoteFirefox: true,
          authorize: authorizeOwnerBrowser((id) =>
            Effect.succeed({ ...liveThreadShell(id), ...(ownerSubject ? { ownerSubject } : {}) }),
          ),
        },
      );
      yield* serverEvents.pipe(
        Stream.runForEach((event) => {
          if (event.type === "connected") return Deferred.succeed(serverReady, undefined);
          serverRequests.push({
            operation: event.request.operation,
            threadId: event.request.threadId,
            ...(event.request.agentSessionId
              ? { agentSessionId: event.request.agentSessionId }
              : {}),
          });
          const result =
            event.request.operation === "open" || event.request.operation === "status"
              ? {
                  available: true,
                  tabId: serverTabId,
                  tabs: [{ tabId: serverTabId, url: "http://localhost:3000" }],
                }
              : { host: "server", tabId: event.request.tabId };
          return broker.respond({
            clientId: SERVER_BROWSER_AUTOMATION_CLIENT_ID,
            connectionId: event.connectionId,
            requestId: event.request.requestId,
            ok: true,
            result,
          });
        }),
        Effect.forkScoped,
      );
      yield* Deferred.await(serverReady);

      const desktopReady = yield* Deferred.make<void>();
      const desktopEvents = yield* broker.connect(
        { clientId: "local-desktop", environmentId },
        {
          authorize: ({ thread }) => Effect.succeed(thread.threadId === rootId),
        },
      );
      const desktopFiber = yield* desktopEvents.pipe(
        Stream.runForEach((event) => {
          if (event.type === "connected") return Deferred.succeed(desktopReady, undefined);
          desktopRequests.push({
            operation: event.request.operation,
            threadId: event.request.threadId,
            ...(event.request.tabId ? { tabId: event.request.tabId } : {}),
          });
          const result =
            event.request.operation === "status" || event.request.operation === "open"
              ? {
                  available: true,
                  tabId: desktopTabId,
                  tabs: [{ tabId: desktopTabId, url: "https://personal.example" }],
                }
              : { host: "desktop", tabId: event.request.tabId };
          return broker.respond({
            clientId: "local-desktop",
            connectionId: event.connectionId,
            requestId: event.request.requestId,
            ok: true,
            result,
          });
        }),
        Effect.forkScoped,
      );
      yield* Deferred.await(desktopReady);

      const scopeFor = (threadId: ThreadId) => ({
        environmentId,
        thread: {
          threadId,
          providerSessionId: `ps-${threadId}`,
          providerInstanceId: liveThreadShell(threadId).providerInstanceId,
        },
        client: undefined,
        issuedAt: 1,
        requestNamespace: "test",
        capabilities: new Set(["preview"] as const),
      });

      // Routine preview_open defaults to remote Firefox; profileId: "shared" routes to desktop.
      const openedServer = yield* broker.invoke<{ tabId: PreviewTabId }>({
        scope: scopeFor(rootId),
        sharedThreadId: rootId,
        operation: "open",
        input: { url: "http://localhost:3000" },
      });
      expect(openedServer.tabId).toBe(serverTabId);
      const openedPersonal = yield* broker.invoke<{ tabId: PreviewTabId }>({
        scope: scopeFor(rootId),
        sharedThreadId: rootId,
        operation: "open",
        input: { profileId: "shared" },
      });
      expect(openedPersonal.tabId).toBe(desktopTabId);

      expect(
        yield* broker.invoke({
          scope: scopeFor(rootId),
          operation: "open",
          input: { profileId: "agent" },
        }),
      ).toMatchObject({ tabId: desktopTabId });

      // preview_status merges server + authorized desktop tabs without needing liveTabs.
      const merged = yield* broker.invoke<{ tabs: Array<{ tabId: PreviewTabId }> }>({
        scope: scopeFor(rootId),
        sharedThreadId: rootId,
        operation: "status",
        input: {},
      });
      expect(merged.tabs.map((tab) => tab.tabId)).toEqual([serverTabId, desktopTabId]);

      // Explicit tabIds route strictly to their owning host.
      expect(
        yield* broker.invoke({
          scope: scopeFor(rootId),
          sharedThreadId: rootId,
          operation: "snapshot",
          input: {},
          tabId: desktopTabId,
        }),
      ).toEqual({ host: "desktop", tabId: desktopTabId });
      expect(
        yield* broker.invoke({
          scope: scopeFor(rootId),
          sharedThreadId: rootId,
          operation: "snapshot",
          input: {},
          tabId: serverTabId,
        }),
      ).toEqual({ host: "server", tabId: serverTabId });

      // Subagent gets canonical root threadId + distinct agentSessionId on server, and never inherits parent's desktop route or grant.
      const childOpen = yield* broker.invoke<{ tabId: PreviewTabId }>({
        scope: scopeFor(childId),
        sharedThreadId: rootId,
        operation: "open",
        input: { url: "http://localhost:3000" },
      });
      expect(childOpen.tabId).toBe(serverTabId);
      const lastServerReq = serverRequests.at(-1)!;
      expect(lastServerReq.threadId).toBe(rootId);
      expect(lastServerReq.agentSessionId).not.toBe(serverRequests[0]!.agentSessionId);
      const desktopBeforeChild = desktopRequests.length;
      expect(
        yield* Effect.flip(
          broker.invoke({
            scope: scopeFor(childId),
            sharedThreadId: rootId,
            operation: "open",
            input: { profileId: "shared" },
          }),
        ),
      ).toMatchObject({ browserReason: "unauthorized" });
      expect(desktopRequests.length).toBe(desktopBeforeChild);

      // Disconnecting desktop must NOT silently cross explicit desktop tabId OR an implicit
      // (no tabId) mutation after a desktop-bound call over to remote Firefox.
      expect(
        yield* broker.invoke({
          scope: scopeFor(rootId),
          sharedThreadId: rootId,
          operation: "snapshot",
          input: {},
          tabId: desktopTabId,
        }),
      ).toEqual({ host: "desktop", tabId: desktopTabId });
      yield* Fiber.interrupt(desktopFiber);
      expect(
        yield* Effect.flip(
          broker.invoke({
            scope: scopeFor(rootId),
            operation: "open",
            input: { profileId: "shared" },
          }),
        ),
      ).toMatchObject({ browserReason: "disconnected" });
      expect(
        yield* Effect.flip(
          broker.invoke({
            scope: scopeFor(rootId),
            sharedThreadId: rootId,
            operation: "snapshot",
            input: {},
            tabId: desktopTabId,
          }),
        ),
      ).toMatchObject({
        _tag: "PreviewAutomationNoAvailableHostError",
        browserReason: "disconnected",
      });
      expect(
        yield* Effect.flip(
          broker.invoke({
            scope: scopeFor(rootId),
            sharedThreadId: rootId,
            operation: "click",
            input: { x: 1, y: 1 },
          }),
        ),
      ).toMatchObject({
        _tag: "PreviewAutomationNoAvailableHostError",
        browserReason: "disconnected",
      });
      // Re-check the live owner even for a previously routed server tab.
      ownerSubject = "another-user";
      expect(
        yield* Effect.flip(
          broker.invoke({
            scope: scopeFor(rootId),
            operation: "snapshot",
            tabId: serverTabId,
            input: {},
          }),
        ),
      ).toMatchObject({ browserReason: "unauthorized" });
    }).pipe(Effect.provide(NodeCrypto.layer)),
);

// Catches routine preview_open failing during a scoped personal-tab watch session or a finished scoped run leaving later turns stuck disconnected.
it.effect(
  "defaults preview_open to remote Firefox alongside a scoped personal tab and recovers after the run ends",
  () =>
    Effect.gen(function* () {
      const broker = yield* make;
      const environmentId = EnvironmentId.make("host");
      const threadId = ThreadId.make("one");
      const sessionId = AuthSessionId.make("client");
      const person = "alice";
      let currentShell = { ...liveThreadShell(threadId), ownerSubject: person };
      const scope = { threadId, runId: RunId.make("run:mcp-test"), access: "watch" as const };
      const proof = randomBytes(32).toString("hex");
      const browserId = createHash("sha256").update(proof).digest("hex");
      const key = randomBytes(32);
      const verify = makeBrowserVerifier(key);
      const session = browserTabSession(
        broker,
        {
          sessionId,
          method: "bearer-access-token",
          subject: "oidc:alice",
          scopes: AuthPersonClientScopes,
        },
        { selfSubject: person, environmentOwnerSubject: "owner" },
        environmentId,
        () => Effect.succeed(currentShell),
        verify(approval(key, browserId, "watch"), ["ticket"]),
      );

      const serverTabId = PreviewTabId.make("srv-dev");
      const personalTabId = PreviewTabId.make("personal-1");

      const serverReady = yield* Deferred.make<void>();
      const serverEvents = yield* broker.connect(
        { clientId: SERVER_BROWSER_AUTOMATION_CLIENT_ID, environmentId },
        { preferred: true, remoteFirefox: true },
      );
      yield* serverEvents.pipe(
        Stream.runForEach((event) =>
          event.type === "connected"
            ? Deferred.succeed(serverReady, undefined).pipe(Effect.asVoid)
            : broker.respond({
                clientId: SERVER_BROWSER_AUTOMATION_CLIENT_ID,
                connectionId: event.connectionId,
                requestId: event.request.requestId,
                ok: true,
                result:
                  event.request.operation === "open" || event.request.operation === "status"
                    ? {
                        available: true,
                        tabId: serverTabId,
                        tabs: [{ tabId: serverTabId, url: "http://localhost:5173" }],
                      }
                    : { host: "server", op: event.request.operation, tabId: event.request.tabId },
              }),
        ),
        Effect.forkScoped,
      );
      yield* Deferred.await(serverReady);

      const scopedReady = yield* Deferred.make<void>();
      const scopedFiber = yield* session.subscribe(proof, scope).pipe(
        Stream.runForEach((event) =>
          event.type === "connected"
            ? Deferred.succeed(scopedReady, undefined).pipe(Effect.asVoid)
            : session.respond(proof, scope, {
                connectionId: event.connectionId,
                requestId: event.request.requestId,
                ok: true,
                result:
                  event.request.operation === "status"
                    ? {
                        available: true,
                        tabId: personalTabId,
                        tabs: [{ tabId: personalTabId, url: "https://mail.example" }],
                      }
                    : { host: "watch", tabId: event.request.tabId },
              }),
        ),
        Effect.forkScoped,
      );
      yield* Deferred.await(scopedReady);

      const invokeScope = {
        environmentId,
        thread: {
          threadId,
          providerSessionId: "ps",
          providerInstanceId: currentShell.providerInstanceId,
          previewExecutor: { id: "turn", runId: scope.runId, isCurrent: Effect.succeed(true) },
        },
        client: undefined,
        issuedAt: 1,
        requestNamespace: "test",
        capabilities: new Set(["preview"] as const),
      };

      // Status merges scoped personal tab + server tab, recording per-tab routes.
      const status = yield* broker.invoke<{ tabs: Array<{ tabId: PreviewTabId }> }>({
        scope: invokeScope,
        sharedThreadId: threadId,
        operation: "status",
        input: {},
      });
      expect(status.tabs.map((tab) => tab.tabId)).toEqual([personalTabId, serverTabId]);

      // Routine preview_open defaults to remote Firefox even while scoped watch is active, and follow-up calls without tabId stay on it.
      const opened = yield* broker.invoke<{ tabId: PreviewTabId }>({
        scope: invokeScope,
        sharedThreadId: threadId,
        operation: "open",
        input: {},
      });
      expect(opened.tabId).toBe(serverTabId);
      expect(
        yield* broker.invoke({
          scope: invokeScope,
          sharedThreadId: threadId,
          operation: "navigate",
          input: { target: { kind: "environment-port", port: 5173 } },
          tabId: serverTabId,
        }),
      ).toEqual({ host: "server", op: "navigate", tabId: serverTabId });
      expect(
        yield* broker.invoke({
          scope: invokeScope,
          sharedThreadId: threadId,
          operation: "click",
          input: { x: 1, y: 1 },
        }),
      ).toEqual({ host: "server", op: "click", tabId: serverTabId });
      // Explicit personal tabId still targets the scoped watch browser.
      expect(
        yield* broker.invoke({
          scope: invokeScope,
          sharedThreadId: threadId,
          operation: "snapshot",
          input: {},
          tabId: personalTabId,
        }),
      ).toEqual({ host: "watch", tabId: personalTabId });

      // After the scoped run ends and disconnects, an implicit (no tabId) mutation from the
      // previously desktop-assigned session must still fail disconnected (not land on a server tab),
      // while preview_status / preview_open recovers onto remote Firefox.
      yield* Fiber.interrupt(scopedFiber);
      currentShell = { ...currentShell, activeRunId: RunId.make("run:next-turn") };
      expect(
        yield* Effect.flip(
          broker.invoke({
            scope: invokeScope,
            sharedThreadId: threadId,
            operation: "click",
            input: { x: 1, y: 1 },
          }),
        ),
      ).toMatchObject({
        _tag: "PreviewAutomationNoAvailableHostError",
        browserReason: "disconnected",
      });
      const nextTurnStatus = yield* broker.invoke<{ tabId: PreviewTabId }>({
        scope: {
          ...invokeScope,
          thread: { ...invokeScope.thread, providerSessionId: "ps-2" },
        },
        sharedThreadId: threadId,
        operation: "status",
        input: {},
      });
      expect(nextTurnStatus.tabId).toBe(serverTabId);
    }).pipe(Effect.provide(NodeCrypto.layer)),
);

// Catches a native share that ended, or was renewed for the next turn, making a live browser look disconnected.
it.effect("keeps live browsers reachable across turns and native tab shares", () =>
  Effect.gen(function* () {
    const broker = yield* make;
    const environmentId = EnvironmentId.make("host");
    const threadId = ThreadId.make("one");
    const seen: string[] = [];
    // Each host answers with its own tab, as Browser and a shared native tab do.
    const attach = Effect.fnUntraced(function* (clientId: string, tab: string, scoped: boolean) {
      const ready = yield* Deferred.make<void>();
      const events = yield* broker.connect(
        { clientId, environmentId },
        scoped
          ? { threadId, isScopeActive: () => Effect.succeed(true) }
          : { preferred: true, personalBrowser: true, remoteFirefox: true },
      );
      const tabId = PreviewTabId.make(tab);
      const fiber = yield* events.pipe(
        Stream.runForEach((event) => {
          if (event.type === "connected") return Deferred.succeed(ready, undefined);
          seen.push(`${tab}:${event.request.operation}`);
          return broker.respond({
            clientId,
            connectionId: event.connectionId,
            requestId: event.request.requestId,
            ok: true,
            result: { available: true, tabId, tabs: [{ tabId, url: null }] },
          });
        }),
        Effect.forkScoped,
      );
      yield* Deferred.await(ready);
      return fiber;
    });
    const invoke = (turn: string, operation: "open" | "snapshot" | "click", tabId?: string) =>
      broker.invoke<{ tabId: PreviewTabId }>({
        scope: {
          environmentId,
          thread: {
            threadId,
            providerSessionId: "ps",
            providerInstanceId: liveThreadShell(threadId).providerInstanceId,
            previewExecutor: { id: turn, runId: RunId.make(turn), isCurrent: Effect.succeed(true) },
          },
          client: undefined,
          issuedAt: 1,
          requestNamespace: "test",
          capabilities: new Set(["preview"] as const),
        },
        operation,
        input: {},
        ...(tabId ? { tabId: PreviewTabId.make(tabId) } : {}),
      });
    const disconnected = { browserReason: "disconnected" };

    const server = yield* attach(SERVER_BROWSER_AUTOMATION_CLIENT_ID, "server", false);
    expect((yield* invoke("turn-1", "open")).tabId).toBe("server");

    // The next turn continues on the server tab although a native share came and went.
    yield* Fiber.interrupt(yield* attach("native", "native-1", true));
    expect((yield* invoke("turn-2", "snapshot")).tabId).toBe("server");

    // Once the agent used the native tab, losing it still fails instead of crossing over.
    const shared = yield* attach("native", "native-2", true);
    expect((yield* invoke("turn-2", "snapshot", "native-2")).tabId).toBe("native-2");
    yield* Fiber.interrupt(shared);
    seen.length = 0;
    expect(yield* Effect.flip(invoke("turn-2", "click"))).toMatchObject(disconnected);
    expect(yield* Effect.flip(invoke("turn-3", "click"))).toMatchObject(disconnected);

    // A share renewed for the next turn is live; the turn that lost its tab must look again first.
    const renewed = yield* attach("native", "native-3", true);
    expect(yield* Effect.flip(invoke("turn-2", "click"))).toMatchObject(disconnected);
    expect(yield* Effect.flip(invoke("turn-3", "click", "native-2"))).toMatchObject(disconnected);
    expect(seen).toEqual([]);
    expect((yield* invoke("turn-3", "snapshot")).tabId).toBe("native-3");

    // Without remote Firefox or a desktop an ordinary open says so. It is not a lost native tab.
    yield* Fiber.interrupt(renewed);
    yield* Fiber.interrupt(server);
    expect(yield* Effect.flip(invoke("turn-3", "open"))).toMatchObject({
      browserReason: "noBrowser",
    });
  }).pipe(Effect.provide(NodeCrypto.layer)),
);

// Catches a second desktop taking over a conversation, a guess between two desktops, or a
// withdrawn choice leaving the agent connected or ending the person's own share.
it.effect("keeps a conversation's new tabs on the desktop where the person uses it", () =>
  Effect.gen(function* () {
    const broker = yield* make;
    const environmentId = EnvironmentId.make("host");
    const threadId = ThreadId.make("one");
    const shell = liveThreadShell(threadId);
    const runId = shell.activeRunId!;
    const seen: string[] = [];
    let silent = false;
    let tabs = 0;
    const answer = (name: string, tabId: string) => ({
      available: true,
      tabId,
      tabs: [{ tabId, url: null }],
      host: name,
    });
    const server = yield* broker.connect(
      { clientId: SERVER_BROWSER_AUTOMATION_CLIENT_ID, environmentId },
      { preferred: true },
    );
    yield* server.pipe(
      Stream.runForEach((event) =>
        event.type === "connected"
          ? Effect.void
          : broker.respond({
              clientId: SERVER_BROWSER_AUTOMATION_CLIENT_ID,
              connectionId: event.connectionId,
              requestId: event.request.requestId,
              ok: true,
              result: answer("server", "srv"),
            }),
      ),
      Effect.forkScoped,
    );
    // Each desktop has its own socket and proof. Only the signed header names the device.
    const attach = Effect.fnUntraced(function* (device: string, claimedAt?: number) {
      const proof = randomBytes(32).toString("hex");
      const scope = { threadId, runId, access: "control" as const };
      const session = browserTabSession(
        broker,
        {
          sessionId: AuthSessionId.make(device),
          method: "bearer-access-token",
          subject: "owner",
          scopes: AuthPersonClientScopes,
        },
        { selfSubject: null, environmentOwnerSubject: null },
        environmentId,
        () => Effect.succeed(shell),
        Object.assign(() => true, { device }),
      );
      const ready = yield* Deferred.make<void>();
      const tabId = `${device}-${++tabs}`;
      const events = session.subscribe(
        proof,
        scope,
        undefined,
        claimedAt === undefined ? undefined : { claimedAt },
      );
      const fiber = yield* events.pipe(
        Stream.runForEach((event) => {
          if (event.type === "connected") return Deferred.succeed(ready, undefined);
          seen.push(`${device}:${event.request.operation}`);
          if (silent) return Effect.void;
          return session.respond(proof, scope, {
            connectionId: event.connectionId,
            requestId: event.request.requestId,
            ok: true,
            result: answer(device, tabId),
          });
        }),
        Effect.forkScoped,
      );
      yield* Deferred.await(ready);
      return { tabId, stop: Fiber.interrupt(fiber) };
    });
    const invoke = (
      operation: "open" | "status" | "click",
      {
        tabId,
        input = {},
        session = "ps",
      }: { tabId?: string; input?: object; session?: string } = {},
    ) =>
      broker.invoke<{ host: string; tabs: Array<{ tabId: string }>; opensIn: object }>({
        scope: {
          environmentId,
          thread: {
            threadId,
            providerSessionId: session,
            providerInstanceId: shell.providerInstanceId,
            previewExecutor: { id: "turn", runId, isCurrent: Effect.succeed(true) },
          },
          client: undefined,
          issuedAt: 1,
          requestNamespace: "test",
          capabilities: new Set(["preview"] as const),
        },
        operation,
        input,
        ...(operation === "open" ? { desktop: { input, website: true } } : {}),
        ...(tabId ? { tabId: PreviewTabId.make(tabId) } : {}),
      });
    const agent = { input: { profileId: "agent" } };
    const personal = { input: { profileId: "shared", url: "https://example.test/" } };
    // The desktop has the request, and the broker waits for its answer.
    const asked = Effect.fnUntraced(function* (request: string) {
      for (let i = 0; i < 200 && seen.at(-1) !== request; i++) yield* Effect.yieldNow;
      expect(seen.at(-1)).toBe(request);
      for (let i = 0; i < 20; i++) yield* Effect.yieldNow;
    });

    // Two restored desktops and no choice: nothing opens anywhere until the person decides.
    const mac = yield* attach("mac", 0);
    expect((yield* invoke("open", { session: "alone" })).host).toBe("mac");
    const linux = yield* attach("linux", 0);
    seen.length = 0;
    expect(yield* Effect.flip(invoke("open"))).toMatchObject({ browserReason: "undecided" });
    expect(yield* Effect.flip(invoke("open", agent))).toMatchObject({ browserReason: "undecided" });
    expect(yield* Effect.flip(invoke("open", personal))).toMatchObject({
      browserReason: "undecided",
    });
    expect(seen).toEqual([]);
    // The page that the agent already works on is context enough.
    expect((yield* invoke("open", { session: "alone" })).host).toBe("mac");

    yield* linux.stop;
    const chosen = yield* attach("linux", 100);
    expect((yield* invoke("open")).host).toBe("linux");
    // Another desktop that was used earlier, or reconnects, does not take the conversation.
    yield* mac.stop;
    const older = yield* attach("mac", 50);
    expect((yield* invoke("open")).host).toBe("linux");
    expect((yield* invoke("click")).host).toBe("linux");
    const status = yield* invoke("status");
    expect(status.tabs.map((tab) => tab.tabId).sort()).toEqual(
      [chosen.tabId, older.tabId, "srv"].sort(),
    );
    expect(status.opensIn).toMatchObject({ website: "Nostreka on the user's computer" });

    // Writing on the other computer moves new tabs there. The open page stays where it is.
    yield* older.stop;
    const newer = yield* attach("mac", 200);
    expect((yield* invoke("click")).host).toBe("linux");
    expect((yield* invoke("open")).host).toBe("mac");
    expect((yield* invoke("click", { tabId: chosen.tabId })).host).toBe("linux");

    // An answer that never comes is not repeated on the other desktop or the host.
    silent = true;
    seen.length = 0;
    const waiting = yield* invoke("open").pipe(Effect.flip, Effect.forkScoped);
    yield* asked("mac:open");
    yield* TestClock.adjust("20 seconds");
    expect(yield* Fiber.join(waiting)).toMatchObject({ _tag: "PreviewAutomationTimeoutError" });
    expect(seen).toEqual(["mac:open"]);
    silent = false;
    // The desktop that has the conversation is away. Neither the other one nor Chromium on the host
    // gets the page.
    expect(yield* Effect.flip(invoke("open"))).toMatchObject({ browserReason: "undecided" });
    yield* newer.stop;

    // A grant for one run, from a desktop that knows no standing choice, keeps working beside it.
    const back = yield* attach("mac", 200);
    const grant = yield* attach("old");
    expect((yield* invoke("open", agent)).host).toBe("old");
    expect((yield* invoke("open")).host).toBe("mac");
    // The person is asked for a personal tab where they use the conversation.
    expect((yield* invoke("open", personal)).host).toBe("mac");
    // So does the local desktop that has no operator to name it.
    yield* grant.stop;
    const localReady = yield* Deferred.make<void>();
    const localEvents = yield* broker.connect({ clientId: "local", environmentId });
    const local = yield* localEvents.pipe(
      Stream.runForEach((event) =>
        event.type === "connected"
          ? Deferred.succeed(localReady, undefined).pipe(Effect.asVoid)
          : broker.respond({
              clientId: "local",
              connectionId: event.connectionId,
              requestId: event.request.requestId,
              ok: true,
              result: answer("local", "local-1"),
            }),
      ),
      Effect.forkScoped,
    );
    yield* Deferred.await(localReady);
    expect((yield* invoke("open", agent)).host).toBe("local");
    expect((yield* invoke("open")).host).toBe("mac");
    yield* Fiber.interrupt(local);
    const again = yield* attach("old");
    expect((yield* invoke("open", agent)).host).toBe("old");
    expect((yield* invoke("open")).host).toBe("mac");

    // Withdrawing the choice cuts the pending action and later ones, and leaves the grant alone.
    silent = true;
    const cut = yield* invoke("click", { tabId: back.tabId }).pipe(Effect.flip, Effect.forkScoped);
    yield* asked("mac:click");
    yield* back.stop;
    silent = false;
    expect(yield* Fiber.join(cut)).toMatchObject({
      _tag: "PreviewAutomationClientDisconnectedError",
    });
    expect(yield* Effect.flip(invoke("click", { tabId: back.tabId }))).toMatchObject({
      browserReason: "disconnected",
    });
    expect(yield* Effect.flip(invoke("click"))).toMatchObject({ browserReason: "disconnected" });
    expect((yield* invoke("click", { tabId: again.tabId })).host).toBe("old");
  }).pipe(Effect.provide(NodeCrypto.layer)),
);

// Catches a desktop that connected first, holds the agent's page or has a fast clock taking new
// tabs from the desktop where the person uses the conversation.
it.effect("leaves the choice of a desktop to the person's own use of it", () =>
  Effect.gen(function* () {
    const environmentId = EnvironmentId.make("host");
    const threadId = ThreadId.make("one");
    const start = Effect.fnUntraced(function* () {
      const broker = yield* make;
      const attach = Effect.fnUntraced(function* (
        clientId: string,
        claimedAt: number,
        tabId: string | null = clientId,
      ) {
        const ready = yield* Deferred.make<void>();
        const events = yield* broker.connect(
          { clientId, environmentId },
          { threadId, standing: { claimedAt } },
        );
        const fiber = yield* events.pipe(
          Stream.runForEach((event) =>
            event.type === "connected"
              ? Deferred.succeed(ready, undefined).pipe(Effect.asVoid)
              : broker.respond({
                  clientId,
                  connectionId: event.connectionId,
                  requestId: event.request.requestId,
                  ok: true,
                  result: {
                    available: true,
                    tabId,
                    tabs: tabId ? [{ tabId, url: null }] : [],
                    host: clientId,
                  },
                }),
          ),
          Effect.forkScoped,
        );
        yield* Deferred.await(ready);
        return Fiber.interrupt(fiber);
      });
      const invoke = (operation: "open" | "status" | "click") =>
        broker.invoke<{ host: string; tabs: Array<{ tabId: string }>; opensIn: object }>({
          scope: {
            environmentId,
            thread: {
              threadId,
              providerSessionId: "ps",
              providerInstanceId: liveThreadShell(threadId).providerInstanceId,
            },
            client: undefined,
            issuedAt: 1,
            requestNamespace: "test",
            capabilities: new Set(["preview"] as const),
          },
          operation,
          input: {},
          ...(operation === "open" ? { desktop: { input: {}, website: true } } : {}),
        });
      return { attach, invoke };
    });
    const undecided = { browserReason: "undecided" };
    const choose = { website: expect.stringContaining("Open new tabs here") };

    // Looking at two desktops without a tab decides nothing.
    const fresh = yield* start();
    yield* fresh.attach("mac", 0, null);
    yield* fresh.attach("linux", 0, null);
    expect((yield* fresh.invoke("status")).opensIn).toMatchObject(choose);
    expect(yield* Effect.flip(fresh.invoke("open"))).toMatchObject(undecided);

    // The host has no browser and the desktop with the conversation is away. The other one keeps
    // the agent's page and stays in the list, but gets no new tab.
    const away = yield* start();
    yield* away.attach("linux", 100);
    expect((yield* away.invoke("open")).host).toBe("linux");
    const stopMac = yield* away.attach("mac", 200);
    yield* stopMac;
    expect(yield* Effect.flip(away.invoke("open"))).toMatchObject(undecided);
    expect((yield* away.invoke("click")).host).toBe("linux");
    const status = yield* away.invoke("status");
    expect(status.tabs.map((tab) => tab.tabId)).toEqual(["linux"]);
    expect(status.opensIn).toMatchObject(choose);

    // A clock an hour ahead counts as now, once. Reconnecting with it wins nothing back.
    const clock = yield* start();
    const ahead = Date.now() + 3_600_000;
    const stopFast = yield* clock.attach("fast", ahead);
    expect((yield* clock.invoke("open")).host).toBe("fast");
    // Claims compare in milliseconds of the real clock.
    const tick = Effect.promise(() => new Promise((resolve) => setTimeout(resolve, 5)));
    yield* tick;
    yield* clock.attach("mac", Date.now());
    expect((yield* clock.invoke("open")).host).toBe("mac");
    yield* stopFast;
    yield* tick;
    yield* clock.attach("fast", ahead);
    expect((yield* clock.invoke("open")).host).toBe("mac");
    // Using it there again does.
    yield* clock.attach("fast", ahead + 1);
    expect((yield* clock.invoke("open")).host).toBe("fast");
  }).pipe(Effect.provide(NodeCrypto.layer)),
);
