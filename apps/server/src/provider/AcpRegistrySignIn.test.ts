import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { AcpRegistryAcceptUrlAuthResult, ProviderInstanceId } from "@seszat/contracts";
import { AcpRegistrySettings } from "@seszat/provider-acp-registry/settings";
import { AcpRegistryDriver } from "@seszat/provider-acp-registry/server/driver";
import { AcpRegistryCatalog } from "@seszat/provider-acp-registry/server/AcpRegistrySupport";
import * as Coordinator from "@seszat/provider-acp-registry/server/AcpRegistryRuntimeCoordinator";
import { layer as idAllocatorLayer } from "@seszat/provider-core/server/IdAllocator";
import { McpProviderSessions } from "@seszat/provider-core/server/McpProviderSessions";
import { ProviderEventLoggers } from "@seszat/provider-core/server/ProviderEventLoggers";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import * as Child from "effect/process/ChildProcessSpawner";
import * as TestClock from "effect/testing/TestClock";
import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as BackgroundPolicy from "../background/BackgroundPolicy.ts";
import * as ServerConfig from "../config.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ProviderHostLive from "./ProviderHostLive.ts";

const host = ProviderHostLive.layer.pipe(
  Layer.provide(
    Layer.mock(BackgroundPolicy.BackgroundPolicy)({
      shouldRunScopeWork: () => Effect.succeed(true),
    }),
  ),
  Layer.provide(ServerSettings.layerTest()),
  Layer.provide(ServerSecretStore.layer),
  Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "seszat-registry-test-" })),
);
const layer = Layer.mergeAll(
  host,
  Coordinator.layer,
  idAllocatorLayer,
  Layer.mock(McpProviderSessions)({}),
  Layer.succeed(ProviderEventLoggers, { native: undefined, canonical: undefined }),
  Layer.mock(AcpRegistryCatalog)({
    refreshIndex: () => Effect.succeed(false),
    inspect: () =>
      Effect.succeed({ status: "ready", agentId: "test", distribution: "local", version: null }),
    resolve: () => Effect.succeed({ distribution: "local", spawn: { command: "agent", args: [] } }),
  }),
).pipe(Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)));

const setup = Effect.fnUntraced(function* (
  instanceId = ProviderInstanceId.make("acpRegistry_test"),
) {
  const coordinator = yield* Coordinator.AcpRegistryRuntimeCoordinator;
  const sessions = yield* Queue.unbounded<{
    send: (message: object) => Effect.Effect<boolean>;
    id: number;
    closed: Deferred.Deferred<void>;
    accepted: Deferred.Deferred<void>;
  }>();
  const spawner = Child.make(() =>
    Effect.gen(function* () {
      const out = yield* Queue.unbounded<Uint8Array>();
      const send = (message: object) =>
        Queue.offer(
          out,
          new TextEncoder().encode(JSON.stringify({ jsonrpc: "2.0", ...message }) + "\n"),
        );
      const closed = yield* Deferred.make<void>();
      const accepted = yield* Deferred.make<void>();
      yield* Effect.addFinalizer(() => Deferred.succeed(closed, undefined));
      return Child.makeHandle({
        pid: Child.ProcessId(1),
        exitCode: Effect.never,
        exitStatus: Effect.never,
        isRunning: Effect.succeed(true),
        kill: () => Effect.void,
        unref: Effect.succeed(Effect.void),
        stdin: Sink.forEach((bytes: Uint8Array) =>
          Effect.gen(function* () {
            const { method, id, result } = JSON.parse(new TextDecoder().decode(bytes));
            if (method === "initialize")
              yield* send({
                id,
                result: {
                  protocolVersion: 2,
                  info: { name: "test", version: "1" },
                  authMethods: [{ type: "agent", methodId: "login", name: "Sign in" }],
                },
              });
            if (method === "session/new")
              yield* Queue.offer(sessions, { send, id, closed, accepted });
            if (result?.action === "accept") yield* Deferred.succeed(accepted, undefined);
          }),
        ),
        stdout: Stream.fromQueue(out),
        stderr: Stream.empty,
        all: Stream.empty,
        getInputFd: () => Sink.drain,
        getOutputFd: () => Stream.empty,
      });
    }),
  );
  const scope = yield* Scope.fork(yield* Scope.Scope);
  const provider = yield* AcpRegistryDriver.create({
    instanceId,
    displayName: undefined,
    enabled: true,
    environment: [],
    config: Schema.decodeSync(AcpRegistrySettings)({ source: "registry", agentId: "test" }),
  }).pipe(
    Effect.provideService(Child.ChildProcessSpawner, spawner),
    Effect.provideService(Scope.Scope, scope),
  );
  const next = Queue.take(sessions);
  const link = Effect.fnUntraced(function* (
    session: Effect.Success<typeof next>,
    elicitationId: string,
  ) {
    const published = yield* Stream.toPull(
      provider.snapshot.streamChanges.pipe(
        Stream.filter((row) => row.auth.action?.elicitationId === elicitationId),
      ),
    );
    yield* session.send({
      id: "request",
      method: "elicitation/create",
      params: {
        mode: "url",
        requestId: session.id,
        elicitationId,
        message: "Sign in",
        url: "https://example.org/",
      },
    });
    return (yield* published)[0].auth.action!;
  });
  const accept = Effect.fnUntraced(function* (session: Effect.Success<typeof next>) {
    const action = yield* link(session, "first");
    const reply = yield* coordinator.acceptUrlAuthentication({
      instanceId,
      elicitationId: action.elicitationId,
    });
    expect(reply).toEqual({ accepted: true, openUntil: action.expiresAt });
    yield* Deferred.await(session.accepted);
    return reply;
  });
  return { instanceId, coordinator, scope, next, link, accept, snapshot: provider.snapshot };
});

it.layer(layer)("registry browser sign-in", (it) => {
  it.effect(
    "allows three minutes in the browser, including an old client refreshing the list",
    () =>
      Effect.gen(function* () {
        const { next, accept, snapshot } = yield* setup();
        const session = yield* next;
        const reply = yield* accept(session);
        const old = Schema.Struct({ accepted: Schema.Boolean });
        expect(
          Schema.decodeUnknownSync(old)(Schema.encodeSync(AcpRegistryAcceptUrlAuthResult)(reply)),
        ).toEqual({ accepted: true });
        yield* TestClock.adjust("1 minute");
        const pending = yield* snapshot.refresh;
        expect(pending.auth.action).toBeUndefined();
        expect(pending.setup?.canAuthenticate).toBe(false);
        yield* TestClock.adjust("2 minutes");
        expect(yield* Deferred.isDone(session.closed)).toBe(false);
        const completed = yield* snapshot.streamChanges.pipe(
          Stream.filter((row) => row.auth.canLogout === true),
          Stream.runHead,
          Effect.forkChild({ startImmediately: true }),
        );
        yield* session.send({ id: session.id, result: { sessionId: "ready" } });
        yield* TestClock.adjust("6 seconds");
        yield* Deferred.await(session.closed);
        yield* Fiber.join(completed);
        expect((yield* snapshot.getSnapshot).auth.canLogout).toBe(true);
      }),
  );
  it.effect("replaces an abandoned link only when its original deadline passes", () =>
    Effect.gen(function* () {
      const { next, accept, link } = yield* setup();
      const session = yield* next;
      yield* TestClock.adjust("10 seconds");
      yield* accept(session);
      yield* TestClock.adjust("9 minutes");
      expect(yield* Deferred.isDone(session.closed)).toBe(false);
      yield* TestClock.adjust("1 minute");
      yield* Deferred.await(session.closed);
      const replacement = yield* link(yield* next, "second");
      expect(replacement.elicitationId).toBe("second");
    }),
  );
  it.effect("still limits an agent that never offers a link", () =>
    Effect.gen(function* () {
      const { next } = yield* setup();
      const session = yield* next;
      yield* TestClock.adjust("59 seconds");
      expect(yield* Deferred.isDone(session.closed)).toBe(false);
      yield* TestClock.adjust("1 second");
      expect(yield* Deferred.isDone(session.closed)).toBe(true);
    }),
  );
  it.effect("shares one minute of agent work across the browser hand-off", () =>
    Effect.gen(function* () {
      const { next, accept } = yield* setup();
      const session = yield* next;
      yield* TestClock.adjust("20 seconds");
      yield* accept(session);
      yield* TestClock.adjust("3 minutes");
      yield* session.send({ method: "elicitation/complete", params: { elicitationId: "first" } });
      yield* TestClock.adjust("39 seconds");
      expect(yield* Deferred.isDone(session.closed)).toBe(false);
      yield* TestClock.adjust("1 second");
      expect(yield* Deferred.isDone(session.closed)).toBe(true);
    }),
  );
  it.effect("interrupts a pending sign-in when the provider scope closes", () =>
    Effect.gen(function* () {
      const { instanceId, next, scope, link, coordinator } = yield* setup();
      const session = yield* next;
      yield* link(session, "first");
      yield* Scope.close(scope, Exit.void);
      expect(yield* Deferred.isDone(session.closed)).toBe(true);
      expect(
        yield* coordinator.acceptUrlAuthentication({ instanceId, elicitationId: "first" }),
      ).toEqual({ accepted: false });
    }),
  );
  it.effect("yields to a foreground thread after acceptance", () =>
    Effect.gen(function* () {
      const { next, accept, coordinator } = yield* setup();
      const session = yield* next;
      yield* accept(session);
      yield* coordinator.withForegroundStartup("test", Effect.void);
      yield* Deferred.await(session.closed);
    }),
  );
  it.effect("leaves other accounts free to start and stops accepted sign-ins on disable", () =>
    Effect.gen(function* () {
      const first = yield* setup();
      const session = yield* first.next;
      yield* first.accept(session);
      const second = yield* setup(ProviderInstanceId.make("acpRegistry_other"));
      const other = yield* second.next;
      yield* second.link(other, "another");
      yield* Scope.close(first.scope, Exit.void);
      expect(yield* Deferred.isDone(session.closed)).toBe(true);
      expect(yield* Deferred.isDone(other.closed)).toBe(false);
    }),
  );
});
