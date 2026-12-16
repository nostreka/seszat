// @effect-diagnostics-next-line nodeBuiltinImport:off - A fresh challenge for the simulated browser.
import { createHash, randomBytes } from "node:crypto";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { expect, it } from "@effect/vitest";
import {
  AuthPersonClientScopes,
  AuthSessionId,
  EnvironmentId,
  RunId,
  ThreadId,
  WsRpcGroup,
} from "@seszat/contracts";
import { Deferred, Effect, Fiber, Stream } from "effect";
import { browserTabSession } from "./BrowserTabs.ts";
import { liveThreadShell } from "./McpToolAccess.testkit.ts";
import { make } from "./PreviewAutomationBroker.ts";

// Catches a scoped browser inheriting a conversation grant or falling back to the server after disconnect.
it.effect("pins the approved run to a one-use browser even with a preferred server online", () =>
  Effect.gen(function* () {
    const broker = yield* make;
    const environmentId = EnvironmentId.make("host");
    const threadId = ThreadId.make("one");
    const sessionId = AuthSessionId.make("client");
    const person = "alice";
    const shell = { ...liveThreadShell(threadId), ownerSubject: person };
    const session = browserTabSession(
      broker,
      {
        sessionId,
        method: "bearer-access-token",
        subject: "oidc:alice",
        scopes: AuthPersonClientScopes,
      },
      person,
      environmentId,
      () => Effect.succeed(shell),
    );
    const scope = { threadId, runId: RunId.make("run:mcp-test"), access: "watch" as const };
    const proof = randomBytes(32).toString("hex");
    const browserId = createHash("sha256").update(proof).digest("hex");
    const subscribe = session.subscribe(proof, scope);
    const denied = (events: typeof subscribe) => Stream.runHead(events).pipe(Effect.flip);
    expect((yield* denied(subscribe))._tag).toBe("EnvironmentAuthorizationError");
    yield* broker.approveBrowser({ ...scope, environmentId, sessionId, person, browserId });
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
    const invoke = (id: ThreadId, operation: "status" | "click" = "status") =>
      broker.invoke({
        scope: {
          environmentId,
          thread: {
            threadId: id,
            providerSessionId: "ps",
            providerInstanceId: shell.providerInstanceId,
          },
          client: undefined,
          issuedAt: 1,
          requestNamespace: "test",
          capabilities: new Set(["preview"]),
        },
        operation,
        input: {},
      });
    expect(yield* invoke(threadId)).toBe("default");
    const connected = yield* Deferred.make<void>();
    const client = yield* subscribe.pipe(
      Stream.runForEach((event) =>
        event.type === "connected"
          ? Deferred.succeed(connected, undefined).pipe(Effect.asVoid)
          : session.respond(proof, scope, {
              connectionId: event.connectionId,
              requestId: event.request.requestId,
              ok: true,
              result: "watch",
            }),
      ),
      Effect.forkScoped,
    );
    yield* Deferred.await(connected);
    expect(yield* invoke(threadId)).toBe("watch");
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

// Catches a resumed operator route reusing a pending approval from the same device and account.
it.effect("only the approved channel can consume a browser grant", () =>
  Effect.gen(function* () {
    const broker = yield* make;
    const environmentId = EnvironmentId.make("host");
    const sessionId = AuthSessionId.make("same-session");
    const person = "alice";
    const threadId = ThreadId.make("one");
    const scope = { threadId, runId: RunId.make("run:mcp-test"), access: "control" as const };
    const proof = randomBytes(32).toString("hex");
    const browserId = createHash("sha256").update(proof).digest("hex");
    const channel = { id: "opening", device: "device" };
    const subscribe = (binding: typeof channel) =>
      browserTabSession(
        broker,
        {
          sessionId,
          method: "bearer-access-token",
          subject: "oidc:alice",
          scopes: AuthPersonClientScopes,
        },
        person,
        environmentId,
        () => Effect.succeed({ ...liveThreadShell(threadId), ownerSubject: person }),
        {
          ...binding,
          environmentId,
          person,
          signal: new AbortController().signal,
          current: () => true,
        },
      )
        .subscribe(proof, scope)
        .pipe(Stream.runHead);
    expect(
      [...WsRpcGroup.requests.keys()].filter((tag) =>
        /approveBrowser|consumeBrowserApproval/i.test(tag),
      ),
    ).toEqual([]);
    yield* broker.approveBrowser({
      ...scope,
      environmentId,
      sessionId,
      person,
      browserId,
      channel,
    });
    for (const other of [
      { ...channel, id: "resume" },
      { ...channel, device: "other" },
    ]) {
      expect((yield* Effect.flip(subscribe(other)))._tag).toBe("EnvironmentAuthorizationError");
    }
    expect(yield* subscribe(channel)).toMatchObject({ value: { type: "connected" } });
  }).pipe(Effect.provide(NodeCrypto.layer)),
);
