/**
 * Use experimental.session.list without a client directory and with an explicit
 * limit to include every project; a full response fails closed as incomplete.
 * Deletion removes descendants, so retained sessions' ancestors must be kept.
 */
import { ProviderDriverKind } from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";

import * as OpenCodeRuntime from "@seszat/provider-opencode/server/OpenCodeRuntime";
import {
  NativeHistoryAdapterError,
  type NativeHistoryAdapter,
  type NativeHistoryInstance,
} from "./NativeHistoryAdapter.ts";
import type { NativeSessionRecord } from "./nativeHistoryPlan.ts";

const describe = (cause: unknown): string =>
  cause instanceof Error ? cause.message : String(cause);

/** OpenCode's store file, relative to the data directory it was started with. */
const OPENCODE_DATABASE_RELATIVE = "opencode/opencode.db";

/**
 * Explicit ceiling for one listing. The server's own default is 100 and it does
 * not say when it applies it; asking for a number this large means a full
 * response is the normal case and a filled one is a real signal.
 */
const SESSION_LIST_LIMIT = 10_000;

export const makeOpenCodeHistoryAdapter = Effect.gen(function* () {
  const runtime = yield* OpenCodeRuntime.OpenCodeRuntime;
  const fileSystem = yield* FileSystem.FileSystem;

  /**
   * Start a server for this instance and hand the caller its connection. The
   * server needs a project directory to run in; that directory decides which
   * project `GET /session` would answer for, which is exactly why the inventory
   * uses the cross-project endpoint instead.
   */
  const withConnection = <A, E>(
    instance: NativeHistoryInstance,
    use: (connection: {
      readonly url: string;
      readonly serverPassword?: string;
    }) => Effect.Effect<A, E>,
  ) =>
    Effect.scoped(
      Effect.gen(function* () {
        const directory = instance.projectDirectory ?? process.cwd();
        // An instance's configured environment is a handful of overrides, not a
        // whole environment. `connectToOpenCodeServer` replaces the child's
        // environment outright when given one, so passing the sparse set alone
        // drops PATH and the binary cannot be found at all.
        const environment =
          instance.environment === undefined
            ? undefined
            : { ...process.env, ...instance.environment };
        const connection = yield* runtime.connectToOpenCodeServer({
          binaryPath: instance.binaryPath ?? "opencode",
          directory,
          ...(environment === undefined ? {} : { environment }),
        });
        return yield* use(connection);
      }),
    ).pipe(Effect.timeout("120 seconds"));

  /**
   * A nonempty client directory makes the SDK stamp that directory onto GETs,
   * restricting even cross-project listings. Use an empty directory for inventory;
   * requests addressed by session id are unaffected.
   */
  const withClient = <A, E>(
    instance: NativeHistoryInstance,
    clientDirectory: string,
    use: (
      client: Effect.Success<ReturnType<typeof runtime.createOpenCodeSdkClient>>,
    ) => Effect.Effect<A, E>,
  ) =>
    withConnection(instance, (connection) =>
      runtime
        .createOpenCodeSdkClient({
          baseUrl: connection.url,
          directory: clientDirectory,
          ...(connection.serverPassword === undefined
            ? {}
            : { serverPassword: connection.serverPassword }),
        })
        .pipe(Effect.flatMap(use)),
    );

  const adapter: NativeHistoryAdapter = {
    provider: ProviderDriverKind.make("opencode"),
    // Sessions carry `parentID`, so a child session's ancestry is knowable and
    // has to be honoured before deleting a parent.
    ancestry: "linked",

    databasePaths: Effect.fn("OpenCodeHistoryAdapter.databasePaths")(function* (instance) {
      // The store follows XDG_DATA_HOME from the instance's own environment.
      // Falling back to an ambient default would hand the caller a file this
      // instance does not own, so an unconfigured instance reports nothing.
      const dataHome = instance.environment?.XDG_DATA_HOME;
      if (dataHome === undefined || dataHome.length === 0) {
        return [] as ReadonlyArray<string>;
      }
      const candidate = `${dataHome}/${OPENCODE_DATABASE_RELATIVE}`;
      const exists = yield* fileSystem.exists(candidate).pipe(Effect.orElseSucceed(() => false));
      return (exists ? [candidate] : []) as ReadonlyArray<string>;
    }),

    listSessions: Effect.fn("OpenCodeHistoryAdapter.listSessions")(
      function* (instance) {
        const dataHome = instance.environment?.XDG_DATA_HOME;
        // Starting OpenCode would recreate a retired profile during maintenance.
        if (
          dataHome !== undefined &&
          dataHome.length > 0 &&
          !(yield* fileSystem.exists(`${dataHome}/opencode`))
        ) {
          return [] as ReadonlyArray<NativeSessionRecord>;
        }
        return yield* withClient(instance, "", (client) =>
          Effect.gen(function* () {
            const response = yield* Effect.tryPromise({
              try: () =>
                client.experimental.session.list({
                  // Archived sessions are excluded by default and are still history
                  // on disk; a sweep that cannot see them cannot reason about them.
                  archived: true,
                  limit: SESSION_LIST_LIMIT,
                }),
              catch: (cause) =>
                new NativeHistoryAdapterError({
                  operation: "list",
                  instanceId: instance.instanceId,
                  reason: "opencode sessions could not be listed across projects",
                  cause,
                }),
            });
            const sessions = response.data;
            if (sessions === undefined) {
              return yield* new NativeHistoryAdapterError({
                operation: "list",
                instanceId: instance.instanceId,
                reason: "opencode returned no session list payload",
              });
            }
            if (sessions.length >= SESSION_LIST_LIMIT) {
              // A response that exactly fills the ceiling may have been cut short,
              // and a truncated inventory must never authorize a deletion.
              return yield* new NativeHistoryAdapterError({
                operation: "list",
                instanceId: instance.instanceId,
                reason:
                  `opencode returned ${sessions.length} sessions, filling the ` +
                  `${SESSION_LIST_LIMIT} ceiling, so the inventory may be incomplete`,
              });
            }
            return sessions.map((session): NativeSessionRecord => ({
              sessionId: session.id,
              lastModified: session.time.updated,
              ...(session.parentID === undefined ? {} : { parentSessionId: session.parentID }),
            }));
          }),
        );
      },
      (effect, instance) =>
        effect.pipe(
          Effect.mapError(
            (cause) =>
              new NativeHistoryAdapterError({
                operation: "list",
                instanceId: instance.instanceId,
                reason: `opencode sessions could not be listed across projects: ${describe(cause)}`,
                cause,
              }),
          ),
        ),
    ),

    deleteSession: (instance, sessionId) =>
      withClient(instance, instance.projectDirectory ?? process.cwd(), (client) =>
        // `createOpenCodeSdkClient` builds the client with `throwOnError`, so a
        // 4xx/5xx rejects rather than resolving with `response.error` set and
        // being mistaken for a successful deletion.
        Effect.tryPromise({
          try: () => client.session.delete({ sessionID: sessionId }),
          catch: (cause) =>
            new NativeHistoryAdapterError({
              operation: "delete",
              instanceId: instance.instanceId,
              sessionId,
              reason: "opencode session could not be deleted",
              cause,
            }),
        }),
      ).pipe(
        Effect.asVoid,
        Effect.catchCause((cause) =>
          // A session the server no longer knows is the state this asked for.
          /404|not\s*found|no\s+such/i.test(String(cause))
            ? Effect.void
            : Effect.fail(
                new NativeHistoryAdapterError({
                  operation: "delete",
                  instanceId: instance.instanceId,
                  sessionId,
                  reason: `opencode session ${sessionId} was not deleted: ${describe(cause)}`,
                  cause,
                }),
              ),
        ),
      ),
  };

  return adapter;
});
