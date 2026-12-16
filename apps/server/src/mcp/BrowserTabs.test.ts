// @effect-diagnostics-next-line nodeBuiltinImport:off - A fresh challenge for the simulated browser.
import { createHash, createHmac, randomBytes } from "node:crypto";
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
import { browserTabSession, makeBrowserVerifier } from "./BrowserTabs.ts";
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
    // Pausing before the first scoped operation must also override an older default assignment.
    yield* Stream.runHead(subscribe);
    expect(yield* Effect.flip(invoke(threadId))).toMatchObject({ browserReason: "disconnected" });
    const nextProof = randomBytes(32).toString("hex");
    const next = socket(
      approval(key, createHash("sha256").update(nextProof).digest("hex"), "watch"),
    );
    const connected = yield* Deferred.make<void>();
    const client = yield* next.subscribe(nextProof, scope).pipe(
      Stream.runForEach((event) =>
        event.type === "connected"
          ? Deferred.succeed(connected, undefined).pipe(Effect.asVoid)
          : next.respond(nextProof, scope, {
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
      const open = broker.invoke<number>({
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
          capabilities: new Set(["preview"]),
        },
        operation: "open",
        input: {},
      });
      const delayed = yield* open.pipe(Effect.forkScoped);
      yield* Deferred.await(started);
      expect(yield* broker.checkpoint("local", "stale")).toBeUndefined();
      expect(yield* broker.checkpoint("other", connection)).toBeUndefined();
      const firstAllowed = yield* broker.checkpoint("local", connection);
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
