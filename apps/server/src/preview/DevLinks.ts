// Public links to development servers: the list, its expiry and revocation. The embedding
// application publishes the list on a gateway and dials ports only through `dial`.
// oxlint-disable-next-line effecttsgo/node-builtin-import -- The host's transport takes a Node stream.
import { Duplex } from "node:stream";
import {
  DEV_LINK_LIMIT,
  DEV_LINK_TTL_MS,
  type DevLink,
  type DevLinkCreateInput,
  DevLinkError,
  type DevLinksSnapshot,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ThreadShell,
  ThreadId,
} from "@seszat/contracts";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import { HttpServer } from "effect/http";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Schedule from "effect/Schedule";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";

import { HostDevLinks } from "../HostExtension.ts";
import { ProjectionStoreV2 } from "../orchestration-v2/ProjectionStore.ts";
import { OrchestrationEventStore } from "../persistence/OrchestrationEventStore.ts";
import { forkParked } from "../serverActivation.ts";
import { isCleanSocketClose, normalizeDevServerPath } from "./BrowserDevTunnel.ts";
import { PreviewTunnel } from "./PreviewTunnel.ts";

const LABEL_ALPHABET = "abcdefghijklmnopqrstuvwxyz234567";
const LABEL_LENGTH = 26;
// Anyone with the URL can open connections, and each one takes two of this process's sockets.
const MAX_CONNECTIONS_PER_LINK = 256;
const PUBLISH_TIMEOUT = "20 seconds";
// Timers do not advance while a computer sleeps, so look at the clock at least this often.
const EXPIRY_CHECK_MS = 60_000;

const backoff = Schedule.exponential("1 second").pipe(
  Schedule.modifyDelay(({ duration }) =>
    Effect.succeed(Duration.min(duration, Duration.seconds(30))),
  ),
);

const threadEndEvents: ReadonlySet<OrchestrationV2DomainEvent["type"]> = new Set([
  "thread.settled",
  "thread.archived",
  "thread.deleted",
]);

export class DevLinks extends Context.Service<
  DevLinks,
  {
    /** Returns the thread's live link for the port when it has one, without extending it. */
    readonly create: (input: DevLinkCreateInput) => Effect.Effect<DevLink, DevLinkError>;
    /** Closes the link's open connections at once. Unknown ids succeed. */
    readonly revoke: (id: string) => Effect.Effect<void>;
    readonly list: Effect.Effect<ReadonlyArray<DevLink>>;
    readonly subscribe: Stream.Stream<DevLinksSnapshot>;
  }
>()("@seszat/server/preview/DevLinks") {}

interface LiveLink {
  readonly id: string;
  readonly label: string;
  /** Null until the gateway accepted the link for the first time. */
  host: string | null;
  readonly threadId: ThreadId;
  readonly port: number;
  path: string;
  readonly createdAt: number;
  readonly expiresAt: number;
  readonly connections: Set<Duplex>;
}

interface LinkRow {
  readonly id: string;
  readonly label: string;
  readonly host: string;
  readonly threadId: string;
  readonly port: number;
  readonly path: string;
  readonly createdAt: string;
  readonly expiresAt: string;
}

const iso = (millis: number) => DateTime.formatIso(DateTime.makeUnsafe(millis));

const toDevLink = (link: LiveLink, host: string): DevLink => ({
  id: link.id,
  url: `https://${link.label}.${host}${link.path}`,
  threadId: link.threadId,
  port: link.port,
  path: link.path,
  createdAt: iso(link.createdAt),
  expiresAt: iso(link.expiresAt),
});

const failed = (reason: DevLinkError["reason"]) => new DevLinkError({ reason });

const tunnelReasons = {
  PreviewTunnelDisabledError: "disabled",
  PreviewTunnelPortRefusedError: "own_port",
  PreviewTunnelConnectError: "not_listening",
} as const;
const tunnelFailure = (error: { readonly _tag: keyof typeof tunnelReasons }) =>
  failed(tunnelReasons[error._tag]);

/** A thread that was reopened after it settled can have newer links. */
const endedSince = (thread: OrchestrationV2ThreadShell | null, createdAt: number) =>
  thread === null ||
  thread.deletedAt !== null ||
  thread.archivedAt !== null ||
  (thread.settledAt !== null && DateTime.toEpochMillis(thread.settledAt) >= createdAt);

type Upstream = Effect.Success<ReturnType<PreviewTunnel["Service"]["connect"]>>;

const disconnected = () => new Error("The development server disconnected.");

/** Destroying the stream closes `scope`, which owns the upstream connection. */
const toDuplex = (
  { reader, writer, endWrite }: Upstream,
  scope: Scope.Closeable,
  run: <A, E>(effect: Effect.Effect<A, E>) => Promise<Exit.Exit<A, E>>,
) => {
  const done = (callback: (error?: Error | null) => void) => (exit: Exit.Exit<unknown, Error>) =>
    callback(Exit.isSuccess(exit) ? null : disconnected());
  const stream = new Duplex({
    // The server has closed its side, so nothing written after that is answered.
    allowHalfOpen: false,
    read() {
      const next = reader.pull.pipe(
        Effect.catchIf(isCleanSocketClose, () => Effect.succeed([null])),
      );
      void run(next).then((exit) => {
        if (stream.destroyed) return;
        if (Exit.isSuccess(exit)) for (const chunk of exit.value) stream.push(chunk);
        else stream.destroy(disconnected());
      });
    },
    write(chunk: Uint8Array, _encoding, callback) {
      void run(writer.write(chunk)).then(done(callback));
    },
    final(callback) {
      void run(endWrite).then(done(callback));
    },
    destroy(error, callback) {
      void run(Scope.close(scope, Exit.void)).then(() => callback(error));
    },
  });
  // A connection that breaks before the host listens must not take the server down.
  stream.on("error", () => {});
  return stream;
};

const make = Effect.gen(function* () {
  const hostDevLinks = yield* HostDevLinks;
  const sql = yield* SqlClient.SqlClient;
  const random = yield* SecureRandom.SecureRandom;
  const tunnel = yield* PreviewTunnel;
  const events = yield* OrchestrationEventStore;
  const projections = yield* ProjectionStoreV2;
  const httpServer = yield* HttpServer.HttpServer;
  const serviceScope = yield* Effect.scope;
  const context = yield* Effect.context<never>();
  const runFork = Effect.runForkWith(context);
  const runExit = Effect.runPromiseExitWith(context);

  const links = new Map<string, LiveLink>();
  let online = false;
  /** The gateway may hold a list that differs from `links`. */
  let unpublished = false;
  /** The gateway may hold a list with links in it. */
  let connected = false;
  const publishing = yield* Semaphore.make(1);
  const publishRequests = yield* Queue.sliding<void>(1);

  const snapshot = (): DevLinksSnapshot => ({
    available: hostDevLinks !== undefined,
    online,
    links: [...links.values()].flatMap((link) =>
      link.host === null ? [] : [toDevLink(link, link.host)],
    ),
  });
  const state = yield* SubscriptionRef.make(snapshot());
  const emit = Effect.suspend(() => SubscriptionRef.set(state, snapshot()));

  const servedPort = () => {
    const { address } = httpServer;
    return typeof address !== "string" && "port" in address ? address.port : undefined;
  };

  const dial = Effect.fn("DevLinks.dial")(function* (id: string) {
    const link = links.get(id);
    if (link === undefined || link.expiresAt <= (yield* Clock.currentTimeMillis)) {
      return yield* failed("unavailable");
    }
    if (link.connections.size >= MAX_CONNECTIONS_PER_LINK) return yield* failed("limit");
    const scope = yield* Scope.fork(serviceScope);
    return yield* Effect.gen(function* () {
      const turnedOff = yield* tunnel.watchTurnedOff;
      const upstream = yield* tunnel
        .connect({ port: link.port, servedPort: servedPort() })
        .pipe(Effect.mapError(tunnelFailure));
      if (links.get(id) !== link) return yield* failed("unavailable");
      const stream = toDuplex(upstream, scope, runExit);
      link.connections.add(stream);
      stream.once("close", () => link.connections.delete(stream));
      yield* turnedOff.pipe(
        Effect.andThen(Effect.sync(() => void stream.destroy())),
        Effect.forkIn(scope),
      );
      return stream;
    }).pipe(
      Scope.provide(scope),
      Effect.onExit((exit) => (Exit.isSuccess(exit) ? Effect.void : Scope.close(scope, exit))),
    );
  });

  const publisher = hostDevLinks?.({
    dial: (linkId, signal) => Effect.runPromiseWith(context)(dial(linkId), { signal }),
    onStatus: (value) => {
      online = value;
      runFork(emit);
    },
  });
  yield* Effect.addFinalizer(() =>
    Effect.sync(() => {
      publisher?.close();
      for (const link of links.values()) for (const stream of link.connections) stream.destroy();
    }),
  );

  /** Run it holding `publishing`. */
  const publish = Effect.fn("DevLinks.publish")(function* (
    to: NonNullable<typeof publisher>,
  ): Effect.fn.Return<void, DevLinkError> {
    const sent = [...links.values()];
    unpublished = false;
    if (sent.length === 0 && !connected) return;
    connected = true;
    const { host } = yield* Effect.tryPromise({
      try: () =>
        to.publish(sent.map(({ id, label, port, expiresAt }) => ({ id, label, port, expiresAt }))),
      // Keep the cause out: the host's message can name the link.
      catch: (cause) =>
        failed(
          typeof cause === "object" &&
            cause !== null &&
            "code" in cause &&
            cause.code === "forbidden"
            ? "forbidden"
            : "unavailable",
        ),
    }).pipe(
      Effect.timeoutOrElse({
        duration: PUBLISH_TIMEOUT,
        orElse: () => Effect.fail(failed("unavailable")),
      }),
      Effect.onExit((exit) =>
        Effect.sync(() => {
          if (Exit.isFailure(exit)) unpublished = true;
        }),
      ),
    );
    connected = sent.length > 0;
    online = connected;
    const moved = sent.some((link) => link.host !== null && link.host !== host);
    for (const link of sent) link.host = host;
    if (moved) yield* sql`UPDATE dev_links SET host = ${host}`.pipe(Effect.orDie);
    yield* emit;
  });

  const requestPublish = Queue.offer(publishRequests, undefined).pipe(Effect.asVoid);

  /** Ends links here first, so an unreachable gateway or database cannot keep one open. */
  const end = (ids: ReadonlyArray<string>) =>
    Effect.gen(function* () {
      for (const id of ids) {
        const link = links.get(id);
        if (link === undefined) continue;
        links.delete(id);
        for (const stream of link.connections) stream.destroy();
        unpublished = true;
      }
      yield* emit;
      yield* requestPublish;
      yield* sql`DELETE FROM dev_links WHERE ${sql.in("link_id", ids)}`.pipe(Effect.orDie);
    }).pipe(Effect.uninterruptible);

  const endWhere = (ended: (link: LiveLink) => boolean) =>
    Effect.suspend(() => {
      const ids = [...links.values()].filter(ended).map((link) => link.id);
      return ids.length === 0 ? Effect.void : end(ids);
    });

  const create: DevLinks["Service"]["create"] = Effect.fn("DevLinks.create")(function* ({
    threadId,
    port,
    path,
  }) {
    if (publisher === undefined) return yield* failed("unavailable");
    const now = yield* Clock.currentTimeMillis;
    yield* tunnel
      .assertAllowed({ port, servedPort: servedPort() })
      .pipe(Effect.mapError(tunnelFailure));
    const existing = [...links.values()].find(
      (link) => link.threadId === threadId && link.port === port && link.expiresAt > now,
    );
    if (existing !== undefined && existing.host !== null) {
      if (path !== undefined) {
        existing.path = normalizeDevServerPath(path) ?? "/";
        yield* sql`UPDATE dev_links SET path = ${existing.path} WHERE link_id = ${existing.id}`.pipe(
          Effect.orDie,
        );
        yield* emit;
      }
      return toDevLink(existing, existing.host);
    }
    if (links.size >= DEV_LINK_LIMIT) return yield* failed("limit");
    yield* tunnel
      .connect({ port, servedPort: servedPort() })
      .pipe(Effect.scoped, Effect.mapError(tunnelFailure));
    const thread = yield* projections.getThreadShell(threadId).pipe(Effect.orDie);
    if (endedSince(thread, now)) return yield* failed("unavailable");
    const label = yield* random.randomBytes(LABEL_LENGTH);
    const link: LiveLink = {
      id: yield* random.uuidV4().pipe(Effect.orDie),
      label: Array.from(label, (byte) => LABEL_ALPHABET[byte % LABEL_ALPHABET.length]).join(""),
      host: null,
      threadId,
      port,
      path: normalizeDevServerPath(path) ?? "/",
      createdAt: now,
      expiresAt: now + DEV_LINK_TTL_MS,
      connections: new Set(),
    };
    return yield* Effect.gen(function* () {
      links.set(link.id, link);
      yield* publish(publisher);
      const { host } = link;
      if (host === null) return yield* failed("unavailable");
      yield* sql`
        INSERT INTO dev_links (link_id, label, host, thread_id, port, path, created_at, expires_at)
        VALUES (${link.id}, ${link.label}, ${host}, ${threadId}, ${port}, ${link.path},
          ${iso(link.createdAt)}, ${iso(link.expiresAt)})
      `.pipe(Effect.orDie);
      // Its thread can end while the gateway answers.
      if (links.get(link.id) !== link) return yield* failed("unavailable");
      return toDevLink(link, host);
    }).pipe(Effect.onExit((exit) => (Exit.isSuccess(exit) ? Effect.void : end([link.id]))));
  }, publishing.withPermit);

  if (publisher !== undefined) {
    const now = yield* Clock.currentTimeMillis;
    yield* sql`DELETE FROM dev_links WHERE expires_at <= ${iso(now)}`.pipe(Effect.orDie);
    const rows = yield* sql<LinkRow>`
      SELECT link_id AS "id", label, host, thread_id AS "threadId", port, path,
        created_at AS "createdAt", expires_at AS "expiresAt"
      FROM dev_links ORDER BY created_at
    `.pipe(Effect.orDie);
    for (const row of rows) {
      links.set(row.id, {
        ...row,
        threadId: ThreadId.make(row.threadId),
        createdAt: Date.parse(row.createdAt),
        expiresAt: Date.parse(row.expiresAt),
        connections: new Set(),
      });
    }
    unpublished = links.size > 0;
    yield* emit;

    const publishPending = publishing.withPermit(
      Effect.suspend(() => (unpublished ? publish(publisher) : Effect.void)),
    );
    const publishRequested = Queue.take(publishRequests).pipe(
      Effect.andThen(publishPending),
      Effect.tapError(({ reason }) =>
        Effect.logWarning("Could not publish the public links; retrying", { reason }),
      ),
      Effect.catch(() => publishPending.pipe(Effect.retry(backoff))),
      Effect.catchCause((cause) => Effect.logWarning("Publishing public links failed", { cause })),
      Effect.forever,
    );

    const watchExpiry = Effect.gen(function* () {
      const time = yield* Clock.currentTimeMillis;
      yield* endWhere((link) => link.expiresAt <= time);
      const next = Math.min(...[...links.values()].map((link) => link.expiresAt - time));
      yield* Effect.sleep(Math.min(next, EXPIRY_CHECK_MS));
    }).pipe(
      Effect.catchCause((cause) =>
        Effect.logWarning("Could not end expired public links", { cause }).pipe(
          Effect.andThen(Effect.sleep(EXPIRY_CHECK_MS)),
        ),
      ),
      Effect.forever,
    );

    // The cursor comes before the threads' state, so one that ends in between is not missed.
    const watchThreads = Effect.gen(function* () {
      const afterSequence = yield* events.latestApplicationSequence;
      for (const link of links.values()) {
        const thread = yield* projections.getThreadShell(link.threadId);
        if (endedSince(thread, link.createdAt)) yield* end([link.id]);
      }
      // Links of ended threads are gone by now, so the first list never contains them.
      yield* requestPublish;
      yield* events.streamApplicationEvents({ afterSequence }).pipe(
        Stream.runForEach((stored) => {
          if (!("event" in stored) || !threadEndEvents.has(stored.event.type)) return Effect.void;
          const { threadId } = stored.event;
          return endWhere((link) => link.threadId === threadId);
        }),
      );
    }).pipe(
      Effect.tapCause((cause) =>
        Effect.logWarning("Could not follow threads with public links", { cause }),
      ),
      Effect.retry(backoff),
    );

    yield* forkParked(watchThreads);
    yield* forkParked(publishRequested);
    yield* forkParked(watchExpiry);
  }

  return DevLinks.of({
    create,
    revoke: Effect.fn("DevLinks.revoke")((id) => end([id])),
    list: Effect.sync(() => snapshot().links),
    subscribe: SubscriptionRef.changes(state),
  });
});

export const layer = Layer.effect(DevLinks, make);
