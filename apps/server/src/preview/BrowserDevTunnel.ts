// oxlint-disable effecttsgo/node-builtin-import -- Private Unix socket listener bridging to PreviewTunnel.
import { chmod, mkdtemp, rm } from "node:fs/promises";
import { createServer, type Socket as NetSocket } from "node:net";
import { join } from "node:path";
import * as NodeSocket from "@effect/platform-node/NodeSocket";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Scope from "effect/Scope";
import * as Socket from "effect/socket/Socket";

import {
  PreviewTunnelDisabledError,
  type PreviewTunnel,
  type PreviewTunnelPortRefusedError,
} from "./PreviewTunnel.ts";

const MAX_DEV_STREAMS = 64;
const MAX_DEV_PATH_LENGTH = 2_048;

/** Normalizes an optional dev-server relative path so it never overrides origin or injects control bytes. */
export function normalizeDevServerPath(raw?: string): string | null {
  if (raw === undefined || raw === "") return "/";
  if (raw.length > MAX_DEV_PATH_LENGTH || /[\r\n\0]/.test(raw)) return null;
  const candidate = raw.startsWith("/") ? raw : `/${raw}`;
  if (candidate.startsWith("//") || candidate.startsWith("/\\")) return null;
  const parsed = URL.parse(candidate, "http://localhost");
  if (!parsed || parsed.origin !== "http://localhost") return null;
  const normalized = parsed.pathname + parsed.search + parsed.hash;
  return normalized.length <= MAX_DEV_PATH_LENGTH ? normalized : null;
}

export interface BrowserDevTunnel {
  readonly socketPath: string;
  readonly port: number;
  readonly threadId: string;
  /** Latched once Remote Firefox reports the tab's `http://nostreka-<uuid>.localhost:<port>` origin. */
  origin: string | null;
  readonly isClosed: () => boolean;
  readonly close: () => Promise<void>;
}

export const isCleanSocketClose = (error: Socket.SocketError) =>
  error.reason._tag === "SocketCloseError" && error.reason.code === 1000;

/**
 * Opens one private ephemeral Unix domain socket listener bound to a single loopback port.
 * Each accepted stream is bridged raw-byte-for-raw-byte through `PreviewTunnel`, honoring
 * `enablePreviewTunnel`, managed policy, `servedPort`, and live revocation.
 */
export const openBrowserDevTunnel = Effect.fn("BrowserDevTunnel.open")(function* (input: {
  readonly tunnel: PreviewTunnel["Service"];
  readonly port: number;
  readonly servedPort: number | undefined;
  readonly threadId: string;
  readonly parentScope: Scope.Scope;
}): Effect.fn.Return<BrowserDevTunnel, PreviewTunnelDisabledError | PreviewTunnelPortRefusedError> {
  const { tunnel, port, servedPort, threadId, parentScope } = input;
  const scope = yield* Scope.fork(parentScope);
  const context = yield* Effect.context<never>();
  const run = Effect.runPromiseWith(context);
  const fork = Effect.runForkWith(context);

  const setup = Effect.gen(function* () {
    const closedDeferred = yield* Deferred.make<void>();
    let closed = false;
    let closePromise: Promise<void> | undefined;
    const clients = new Set<NetSocket>();
    let dir: string | undefined;

    // Subscribe before checking `assertAllowed` so a switch-off during startup cannot slip through.
    const turnedOff = yield* tunnel.watchTurnedOff.pipe(Scope.provide(scope));
    yield* tunnel.assertAllowed({ port, servedPort });

    let server: ReturnType<typeof createServer> | undefined;
    const stopAll = () => {
      if (closed) return;
      closed = true;
      Deferred.doneUnsafe(closedDeferred, Effect.void);
      server?.close();
      for (const client of clients) client.destroy();
      clients.clear();
    };
    const closeNow = (): Promise<void> => {
      stopAll();
      return (closePromise ??= run(Scope.close(scope, Exit.void)).catch(() => {}));
    };

    yield* Scope.addFinalizer(
      scope,
      Effect.sync(stopAll).pipe(
        Effect.andThen(
          Effect.suspend(() =>
            dir === undefined
              ? Effect.void
              : Effect.promise(() => rm(dir!, { recursive: true, force: true })).pipe(
                  Effect.ignore,
                ),
          ),
        ),
      ),
    );

    dir = yield* Effect.promise(() => mkdtemp("/tmp/szd-"));
    yield* Effect.promise(() => chmod(dir!, 0o700));
    const socketPath = join(dir, "s");

    const bridgeClient = (client: NetSocket) =>
      Effect.gen(function* () {
        const clientGone = Deferred.makeUnsafe<void>();
        const onClientClose = () => Deferred.doneUnsafe(clientGone, Effect.void);
        client.once("close", onClientClose);
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => {
            client.off("close", onClientClose);
            clients.delete(client);
            if (!client.destroyed) client.destroy();
          }),
        );
        if (closed || client.destroyed) return;
        const upstream = yield* Effect.raceFirst(
          tunnel
            .connect({ port, servedPort })
            .pipe(
              Effect.tapError((error) =>
                error._tag === "PreviewTunnelDisabledError" ||
                error._tag === "PreviewTunnelPortRefusedError"
                  ? Effect.sync(() => void closeNow())
                  : Effect.void,
              ),
            ),
          Effect.raceFirst(Deferred.await(closedDeferred), Deferred.await(clientGone)).pipe(
            Effect.as(undefined),
          ),
        );
        if (!upstream || closed || client.destroyed) return;

        const local = yield* NodeSocket.fromDuplex(Effect.succeed(client), {
          disableReconnects: true,
        });
        const clientReader = yield* local.reader;
        const clientWriter = yield* local.writer;

        const upstreamToClient = Effect.gen(function* () {
          while (true) {
            yield* clientWriter.writeAll(yield* upstream.reader.pull);
          }
        }).pipe(
          Effect.catchIf(isCleanSocketClose, () =>
            Effect.sync(() => {
              if (!client.destroyed && !client.writableEnded) client.end();
            }),
          ),
        );

        const clientToUpstream = Effect.gen(function* () {
          while (true) {
            yield* upstream.writer.writeAll(yield* clientReader.pull);
          }
        }).pipe(Effect.catchIf(isCleanSocketClose, () => upstream.endWrite));

        yield* Effect.raceFirst(
          Effect.all([upstreamToClient, clientToUpstream], { concurrency: 2 }),
          Effect.raceFirst(Deferred.await(closedDeferred), Deferred.await(clientGone)),
        );
      }).pipe(Effect.scoped, Effect.ignoreCause);

    server = createServer({ allowHalfOpen: true }, (client) => {
      client.pause();
      if (closed || clients.size >= MAX_DEV_STREAMS) {
        client.destroy();
        return;
      }
      clients.add(client);
      client.once("close", () => {
        clients.delete(client);
      });
      fork(Effect.forkIn(bridgeClient(client), scope));
    });

    yield* Effect.promise(
      () =>
        new Promise<void>((resolve, reject) => {
          server!.once("error", reject);
          server!.listen(socketPath, () => {
            server!.off("error", reject);
            resolve();
          });
        }),
    );
    yield* Effect.promise(() => chmod(socketPath, 0o600));
    server.on("error", () => {
      void closeNow();
    });

    // The subscription above has buffered any change during setup. Start the
    // closer only after the listener and its directory both have a finalizer.
    yield* turnedOff.pipe(
      Effect.andThen(Effect.sync(() => void closeNow())),
      Effect.ignoreCause,
      Effect.forkIn(scope),
    );

    if (closed) {
      return yield* new PreviewTunnelDisabledError();
    }

    return {
      socketPath,
      port,
      threadId,
      origin: null,
      isClosed: () => closed,
      close: closeNow,
    } satisfies BrowserDevTunnel;
  });

  return yield* setup.pipe(Effect.onError((cause) => Scope.close(scope, Exit.failCause(cause))));
});
