// oxlint-disable-next-line effecttsgo/node-builtin-import -- A loopback dev server on real sockets.
import { createServer, type Server, type Socket } from "node:net";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- The gateway speaks plain HTTP over the stream.
import * as Http from "node:http";
import type { Duplex } from "node:stream";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import {
  DEV_LINK_TTL_MS,
  type DevLinkError,
  type DevLinksSnapshot,
  type OrchestrationV2ThreadShell,
  ThreadId,
} from "@seszat/contracts";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import { HttpServer } from "effect/http";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Scope from "effect/Scope";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import { HostDevLinks, type HostDevLink, type HostDevLinksContext } from "../HostExtension.ts";
import { liveThreadShell } from "../mcp/McpToolAccess.testkit.ts";
import { ProjectionStoreV2 } from "../orchestration-v2/ProjectionStore.ts";
import { OrchestrationEventStore } from "../persistence/OrchestrationEventStore.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as DevLinks from "./DevLinks.ts";
import * as PreviewTunnel from "./PreviewTunnel.ts";

const threadId = ThreadId.make("thread-dev-links");
const otherThreadId = ThreadId.make("thread-other");
const OWN_PORT = 49_998;
type ApplicationStoredEvent = Stream.Success<
  ReturnType<OrchestrationEventStore["Service"]["streamApplicationEvents"]>
>;

const listen = (server: Server) =>
  Effect.acquireRelease(
    Effect.promise(
      () =>
        new Promise<number>((resolve) => {
          server.listen(0, "127.0.0.1", () => {
            const address = server.address();
            resolve(typeof address === "object" && address !== null ? address.port : 0);
          });
        }),
    ),
    () => Effect.sync(() => void server.close()),
  );

const echoServer = Effect.gen(function* () {
  const sockets = new Set<Socket>();
  const server = createServer((socket) => {
    sockets.add(socket);
    socket.on("error", () => {});
    socket.once("close", () => sockets.delete(socket));
    socket.on("data", (chunk) => {
      if (chunk.toString() === "BYE") socket.end("bye");
      else socket.write(`echo:${chunk.toString()}`);
    });
  });
  const port = yield* listen(server);
  yield* Effect.addFinalizer(() =>
    Effect.sync(() => {
      for (const socket of sockets) socket.destroy();
    }),
  );
  return { port, sockets };
});

const roundTrip = (stream: Duplex, text: string) =>
  Effect.promise(
    () =>
      new Promise<string>((resolve) => {
        stream.once("data", (chunk: Buffer) => resolve(chunk.toString()));
        stream.write(text);
      }),
  );
const closed = (stream: Duplex) =>
  Effect.promise(() =>
    stream.destroyed
      ? Promise.resolve()
      : new Promise<void>((resolve) => stream.once("close", resolve)),
  );

const fixture = Effect.gen(function* () {
  const services = yield* Layer.build(
    Layer.mergeAll(
      SqlitePersistence.layerMemory,
      NodeCrypto.layer,
      PreviewTunnel.layer.pipe(Layer.provideMerge(ServerSettings.layerTest())),
    ),
  );
  const sql = Context.get(services, SqlClient.SqlClient);
  const settings = Context.get(services, ServerSettings.ServerSettingsService);
  const threads = new Map<string, OrchestrationV2ThreadShell>(
    [threadId, otherThreadId].map((id) => [id, liveThreadShell(id)]),
  );
  const threadEvents = yield* Queue.unbounded<ApplicationStoredEvent>();
  const published = yield* Queue.unbounded<ReadonlyArray<HostDevLink>>();
  const gateway: { refuse: "unavailable" | "forbidden" | undefined; host: string } = {
    refuse: undefined,
    host: "link.example.test",
  };

  /** One server run over the same database. */
  const boot = Effect.gen(function* () {
    const scope = yield* Scope.fork(yield* Effect.scope);
    let context: HostDevLinksContext | undefined;
    const layer = DevLinks.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          Layer.succeed(HostDevLinks, (given: HostDevLinksContext) => {
            context = given;
            return {
              publish: async (links: ReadonlyArray<HostDevLink>) => {
                Queue.offerUnsafe(published, links);
                if (gateway.refuse) {
                  throw Object.assign(new Error("refused"), { code: gateway.refuse });
                }
                return { host: gateway.host };
              },
              close: () => {},
            };
          }),
          Layer.mock(ProjectionStoreV2)({
            getThreadShell: (id) => Effect.succeed(threads.get(id) ?? null),
          }),
          Layer.mock(OrchestrationEventStore)({
            latestApplicationSequence: Effect.succeed(0),
            streamApplicationEvents: () => Stream.fromQueue(threadEvents),
          }),
          Layer.succeed(
            HttpServer.HttpServer,
            HttpServer.HttpServer.of({
              address: { _tag: "TcpAddress", hostname: "127.0.0.1", port: OWN_PORT },
            } as never),
          ),
        ),
      ),
    );
    const built = yield* Layer.build(layer).pipe(Effect.provide(services), Scope.provide(scope));
    const devLinks = Context.get(built, DevLinks.DevLinks);
    return {
      devLinks,
      dial: (id: string) =>
        Effect.tryPromise({
          try: (signal) => context!.dial(id, signal),
          catch: (error) => error as DevLinkError,
        }),
      onStatus: (online: boolean) => context!.onStatus(online),
      stop: Scope.close(scope, Exit.void),
    };
  });
  return { boot, sql, settings, threads, threadEvents, published, gateway };
});

const rows = (sql: SqlClient.SqlClient) => sql`SELECT link_id FROM dev_links`;

it.effect("keeps a link across a restart and publishes nothing without links", () =>
  Effect.gen(function* () {
    const { boot, sql, published } = yield* fixture;
    const server = yield* echoServer;
    const first = yield* boot;
    yield* TestClock.adjust("5 minutes");
    assert.strictEqual(yield* Queue.size(published), 0);

    const link = yield* first.devLinks.create({ threadId, port: server.port, path: "app?x=1" });
    assert.match(link.url, /^https:\/\/[a-z2-7]{26}\.link\.example\.test\/app\?x=1$/);
    assert.notInclude(link.url, link.id);
    assert.strictEqual(Date.parse(link.expiresAt) - Date.parse(link.createdAt), DEV_LINK_TTL_MS);
    const [sent] = yield* Queue.take(published);
    assert.deepInclude(sent, { id: link.id, port: server.port });
    assert.strictEqual(sent!.expiresAt, Date.parse(link.expiresAt));
    yield* first.stop;

    yield* TestClock.adjust("1 hour");
    const second = yield* boot;
    assert.deepEqual(yield* second.devLinks.list, [link]);
    assert.deepEqual(yield* Queue.take(published), [sent!]);
    const stream = yield* second.dial(link.id);
    assert.strictEqual(yield* roundTrip(stream, "again"), "echo:again");
    yield* second.stop;
    yield* closed(stream);

    // It ran out while the server was down.
    yield* TestClock.adjust("23 hours");
    const third = yield* boot;
    assert.deepEqual(yield* third.devLinks.list, []);
    assert.lengthOf(yield* rows(sql), 0);
    yield* TestClock.adjust("5 minutes");
    assert.strictEqual(yield* Queue.size(published), 0);
  }).pipe(Effect.scoped),
);

it.effect("revoking closes an open connection even while the gateway is unreachable", () =>
  Effect.gen(function* () {
    const { boot, sql, published, gateway } = yield* fixture;
    const server = yield* echoServer;
    const { devLinks, dial } = yield* boot;
    const link = yield* devLinks.create({ threadId, port: server.port });
    const kept = yield* devLinks.create({ threadId: otherThreadId, port: server.port });
    assert.notStrictEqual(kept.url, link.url);
    yield* Queue.takeN(published, 2);
    const stream = yield* dial(link.id);
    const other = yield* dial(kept.id);
    assert.strictEqual(yield* roundTrip(stream, "hi"), "echo:hi");

    gateway.refuse = "unavailable";
    yield* devLinks.revoke(link.id);
    yield* closed(stream);
    assert.strictEqual((yield* Effect.flip(dial(link.id))).reason, "unavailable");
    assert.strictEqual(yield* roundTrip(other, "still"), "echo:still");
    assert.lengthOf(yield* rows(sql), 1);
    yield* devLinks.revoke(link.id);

    const ids = (list: ReadonlyArray<HostDevLink>) => list.map(({ id }) => id);
    assert.deepEqual(ids(yield* Queue.take(published)), [kept.id]);
    gateway.refuse = undefined;
    yield* TestClock.adjust("1 minute");
    assert.deepEqual(ids((yield* Queue.takeAll(published)).at(-1)!), [kept.id]);

    // The last link leaves an empty list, which disconnects the host.
    yield* devLinks.revoke(kept.id);
    assert.deepEqual(yield* Queue.take(published), []);
  }).pipe(Effect.scoped),
);

it.effect("expiry closes an open connection and publishes the shorter list", () =>
  Effect.gen(function* () {
    const { boot, sql, published } = yield* fixture;
    const server = yield* echoServer;
    const { devLinks, dial } = yield* boot;
    const link = yield* devLinks.create({ threadId, port: server.port });
    yield* Queue.take(published);
    const stream = yield* dial(link.id);
    yield* TestClock.adjust(DEV_LINK_TTL_MS - 1);
    assert.strictEqual(yield* roundTrip(stream, "last"), "echo:last");
    yield* TestClock.adjust(1);
    yield* closed(stream);
    assert.strictEqual((yield* Effect.flip(dial(link.id))).reason, "unavailable");
    assert.deepEqual(yield* Queue.take(published), []);
    assert.lengthOf(yield* rows(sql), 0);
  }).pipe(Effect.scoped),
);

it.effect(
  "reaches only a listening port that is not the server's own, while the tunnel is on",
  () =>
    Effect.gen(function* () {
      const { boot, settings, published } = yield* fixture;
      const server = yield* echoServer;
      const { devLinks, dial } = yield* boot;
      const reason = (port: number) =>
        devLinks.create({ threadId, port }).pipe(
          Effect.flip,
          Effect.map((error) => error.reason),
        );
      assert.strictEqual(yield* reason(OWN_PORT), "own_port");
      const unused = yield* Effect.scoped(listen(createServer()));
      assert.strictEqual(yield* reason(unused), "not_listening");
      assert.strictEqual(yield* Queue.size(published), 0);

      const link = yield* devLinks.create({ threadId, port: server.port });
      const stream = yield* dial(link.id);
      assert.strictEqual(yield* roundTrip(stream, "on"), "echo:on");
      yield* settings.updateSettings({ enablePreviewTunnel: false });
      yield* closed(stream);
      assert.strictEqual((yield* Effect.flip(dial(link.id))).reason, "disabled");
      assert.strictEqual(yield* reason(server.port), "disabled");
      yield* settings.updateSettings({ enablePreviewTunnel: true });
      const again = yield* dial(link.id);
      assert.strictEqual(yield* roundTrip(again, "BYE"), "bye");
      // The server hung up, so the visitor's side ends too.
      yield* closed(again);
    }).pipe(Effect.scoped),
);

it.effect("carries a large HTTP response intact", () =>
  Effect.gen(function* () {
    const { boot } = yield* fixture;
    const body = Buffer.alloc(8 * 1024 * 1024, "0123456789abcdef");
    const port = yield* listen(
      Http.createServer((request, response) => {
        request.resume().on("end", () => response.end(body));
      }),
    );
    const { devLinks, dial } = yield* boot;
    const { id } = yield* devLinks.create({ threadId, port });
    const stream = yield* dial(id);
    const received = yield* Effect.promise(
      () =>
        new Promise<Buffer>((resolve, reject) => {
          const chunks: Array<Buffer> = [];
          Http.request({ method: "POST", createConnection: () => stream }, (response) => {
            response.on("data", (chunk: Buffer) => chunks.push(chunk));
            response.on("end", () => resolve(Buffer.concat(chunks)));
          })
            .on("error", reject)
            .end(body);
        }),
    );
    assert.isTrue(received.equals(body));
  }).pipe(Effect.scoped),
);

it.effect("returns the thread's existing link for a port with the new path", () =>
  Effect.gen(function* () {
    const { boot, published } = yield* fixture;
    const server = yield* echoServer;
    const { devLinks } = yield* boot;
    const [link, same] = yield* Effect.all(
      [
        devLinks.create({ threadId, port: server.port, path: "/one" }),
        devLinks.create({ threadId, port: server.port }),
      ],
      { concurrency: 2 },
    );
    assert.deepEqual(same, link);
    yield* TestClock.adjust("1 hour");
    const moved = yield* devLinks.create({ threadId, port: server.port, path: "/two" });
    assert.deepEqual(moved, { ...link, path: "/two", url: link.url.replace("/one", "/two") });
    assert.deepEqual(yield* devLinks.list, [moved]);
    assert.strictEqual(yield* Queue.size(published), 1);
  }).pipe(Effect.scoped),
);

it.effect("a link ends with its thread, also when that happened while the server was down", () =>
  Effect.gen(function* () {
    const { boot, threads, threadEvents, published } = yield* fixture;
    const server = yield* echoServer;
    const first = yield* boot;
    const ended = yield* first.devLinks.create({ threadId, port: server.port });
    const kept = yield* first.devLinks.create({ threadId: otherThreadId, port: server.port });
    yield* Queue.takeN(published, 2);
    const stream = yield* first.dial(ended.id);
    yield* Queue.offer(threadEvents, {
      sequence: 1,
      event: { type: "thread.settled", threadId },
    } as ApplicationStoredEvent);
    yield* closed(stream);
    assert.deepEqual(yield* first.devLinks.list, [kept]);
    yield* Queue.take(published);
    yield* first.stop;

    threads.set(otherThreadId, {
      ...liveThreadShell(otherThreadId),
      archivedAt: yield* DateTime.now,
    });
    const second = yield* boot;
    yield* TestClock.adjust("1 second");
    assert.deepEqual(yield* second.devLinks.list, []);
    assert.strictEqual(yield* Queue.size(published), 0);
  }).pipe(Effect.scoped),
);

it.effect("a refused link leaves nothing behind, and the list follows the gateway", () =>
  Effect.gen(function* () {
    const { boot, sql, published, gateway } = yield* fixture;
    const server = yield* echoServer;
    const { devLinks, dial, onStatus } = yield* boot;
    gateway.refuse = "forbidden";
    const error = yield* Effect.flip(devLinks.create({ threadId, port: server.port }));
    assert.strictEqual(error.reason, "forbidden");
    const [refused] = yield* Queue.take(published);
    assert.strictEqual((yield* Effect.flip(dial(refused!.id))).reason, "unavailable");
    assert.deepEqual(yield* Queue.take(published), []);
    assert.lengthOf(yield* rows(sql), 0);
    gateway.refuse = undefined;

    const seen = yield* Queue.unbounded<DevLinksSnapshot>();
    yield* devLinks.subscribe.pipe(
      Stream.runForEach((snapshot) => Queue.offer(seen, snapshot)),
      Effect.forkScoped,
    );
    assert.deepEqual(yield* Queue.take(seen), { available: true, online: false, links: [] });
    const link = yield* devLinks.create({ threadId, port: server.port });
    assert.deepEqual(yield* Queue.take(seen), { available: true, online: true, links: [link] });
    onStatus(false);
    assert.deepEqual(yield* Queue.take(seen), { available: true, online: false, links: [link] });
  }).pipe(Effect.scoped),
);
