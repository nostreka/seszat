/**
 * Uses a scoped app server with the instance's CODEX_HOME so maintenance
 * cannot share or interrupt the session runtime's live process.
 * @module provider/NativeHistory/CodexHistoryAdapter
 */
import * as CodexClient from "@seszat/effect-codex-app-server/client";
import * as CodexSchema from "@seszat/effect-codex-app-server/schema";
import { ProviderDriverKind } from "@seszat/contracts";
import * as NodeOS from "node:os";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Scope from "effect/Scope";
import { ChildProcess, ChildProcessSpawner } from "effect/process";

import { expandHomePath } from "@seszat/provider-core/server/pathExpansion";
import { buildCodexInitializeParams } from "../CodexProvider.ts";
import { codexAppServerArgs } from "../codexLaunchArgs.ts";
import {
  NativeHistoryAdapterError,
  type NativeHistoryAdapter,
  type NativeHistoryInstance,
} from "./NativeHistoryAdapter.ts";
import type { NativeSessionRecord } from "./nativeHistoryPlan.ts";

/** One page of `thread/list`; the server pages with an opaque cursor. */
const LIST_PAGE_SIZE = 200;
const ALL_THREAD_SOURCE_KINDS = [
  "cli",
  "vscode",
  "exec",
  "appServer",
  "subAgent",
  "subAgentReview",
  "subAgentCompact",
  "subAgentThreadSpawn",
  "subAgentOther",
  "unknown",
] as const satisfies ReadonlyArray<CodexSchema.V2ThreadListParams__ThreadSourceKind>;

/**
 * A continuing cursor at the ceiling fails the inventory: an unseen fork would
 * make deleting its parent unsafe, and maintenance must remain bounded.
 */
const MAX_LIST_PAGES = 500;

/** Bounds one instance's whole listing so a wedged server cannot stall a sweep. */
const APP_SERVER_TIMEOUT = "120 seconds";

/**
 * Codex reports thread timestamps as Unix SECONDS (`recencyAt`, `updatedAt` and
 * `createdAt` are all annotated that way in the generated schema), while the
 * retention policy is expressed in milliseconds. Comparing the two directly
 * would make every thread look decades stale and delete the lot.
 */
const toMillis = (seconds: number): number => seconds * 1_000;

const describe = (cause: unknown): string =>
  cause instanceof Error ? cause.message : String(cause);

/**
 * Codex keeps rolling log databases (`logs.sqlite3`, `logs_2.sqlite3`, ...) and
 * state databases beside them under `CODEX_HOME`. It ages their contents out on
 * its own policy but never vacuums, so the freed pages stay in the file.
 */
const CODEX_DATABASE_PATTERN = /^[a-z0-9_-]+\.sqlite3?$/i;

export const makeCodexHistoryAdapter = Effect.gen(function* () {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const fileSystem = yield* FileSystem.FileSystem;

  /** Run one block against a fresh app server bound to this instance's home. */
  const withAppServer = <A, E>(
    instance: NativeHistoryInstance,
    use: (client: CodexClient.CodexAppServerClient["Service"]) => Effect.Effect<A, E>,
  ) =>
    Effect.scoped(
      Effect.gen(function* () {
        const scope = yield* Scope.Scope;
        const homePath = expandHomePath(instance.homePath, NodeOS.homedir());
        // The instance's configured environment is part of how it is isolated;
        // dropping it would run maintenance under different settings than the
        // instance itself uses. CODEX_HOME stays authoritative for the home.
        const env = { ...instance.environment, CODEX_HOME: homePath };
        const binaryPath = instance.binaryPath ?? "codex";
        const child = yield* spawner
          .spawn(
            ChildProcess.make(binaryPath, codexAppServerArgs(), {
              env,
              extendEnv: true,
            }),
          )
          .pipe(Effect.provideService(Scope.Scope, scope));
        const context = yield* CodexClient.layerChildProcess(child).pipe(
          Layer.build,
          Effect.provideService(Scope.Scope, scope),
        );
        const client = yield* Effect.service(CodexClient.CodexAppServerClient).pipe(
          Effect.provideContext(context),
        );
        // The app server answers nothing until the protocol handshake completes.
        yield* client.request("initialize", buildCodexInitializeParams());
        yield* client.notify("initialized", undefined);
        return yield* use(client);
      }),
    ).pipe(Effect.timeout(APP_SERVER_TIMEOUT));

  /** A configured home that is not on disk holds nothing and is never created. */
  const homeExists = (instance: NativeHistoryInstance) => {
    const home = expandHomePath(instance.homePath, NodeOS.homedir());
    return home.length === 0
      ? Effect.succeed(false)
      : fileSystem.exists(home).pipe(Effect.orElseSucceed(() => false));
  };

  const adapter: NativeHistoryAdapter = {
    provider: ProviderDriverKind.make("codex"),
    // Threads carry `parentThreadId` and `forkedFromId`, so a fork's ancestry is
    // knowable and has to be honoured before deleting anything.
    ancestry: "linked",

    databasePaths: Effect.fn("CodexHistoryAdapter.databasePaths")(function* (instance) {
      const home = expandHomePath(
        instance.environment?.CODEX_SQLITE_HOME || instance.homePath,
        NodeOS.homedir(),
      );
      if (home.length === 0) return [] as ReadonlyArray<string>;
      const entries = yield* fileSystem.readDirectory(home).pipe(Effect.orElseSucceed(() => []));
      return entries
        .filter((entry) => CODEX_DATABASE_PATTERN.test(entry))
        .map((entry) => `${home}/${entry}`) as ReadonlyArray<string>;
    }),

    listSessions: (instance) =>
      // An instance whose home does not exist has no history to sweep, and
      // starting an app server against it would create one as a side effect.
      homeExists(instance).pipe(
        Effect.flatMap((exists) =>
          !exists
            ? Effect.succeed([] as ReadonlyArray<NativeSessionRecord>)
            : withAppServer(instance, (client) =>
                Effect.gen(function* () {
                  const collected: Array<NativeSessionRecord> = [];
                  // `thread/list` returns only non-archived threads unless asked
                  // otherwise. Sweeping just one half would exempt the other from
                  // retention entirely, so both are listed.
                  for (const archived of [false, true]) {
                    let cursor: string | null = null;
                    for (let page = 0; page < MAX_LIST_PAGES; page += 1) {
                      const response: CodexSchema.V2ThreadListResponse = yield* client.request(
                        "thread/list",
                        {
                          limit: LIST_PAGE_SIZE,
                          archived,
                          // Omitted filters hide other model providers and noninteractive sessions.
                          modelProviders: [],
                          sourceKinds: ALL_THREAD_SOURCE_KINDS,
                          ...(cursor === null ? {} : { cursor }),
                        },
                      );
                      for (const thread of response.data) {
                        const parent = thread.parentThreadId ?? thread.forkedFromId ?? null;
                        collected.push({
                          sessionId: thread.id,
                          lastModified: toMillis(
                            thread.recencyAt ?? thread.updatedAt ?? thread.createdAt,
                          ),
                          ...(parent === null ? {} : { parentSessionId: parent }),
                        });
                      }
                      const next: string | null = response.nextCursor ?? null;
                      if (next === null || response.data.length === 0) {
                        cursor = null;
                        break;
                      }
                      cursor = next;
                    }
                    if (cursor !== null) {
                      // Still paging at the ceiling: what was collected is incomplete,
                      // and acting on it could delete a parent whose fork never loaded.
                      return yield* new NativeHistoryAdapterError({
                        operation: "list",
                        instanceId: instance.instanceId,
                        reason:
                          `codex returned more than ${MAX_LIST_PAGES} pages of ` +
                          `${archived ? "archived" : "active"} threads, so the inventory is incomplete`,
                      });
                    }
                  }
                  return collected as ReadonlyArray<NativeSessionRecord>;
                }),
              ),
        ),
        Effect.mapError(
          (cause) =>
            new NativeHistoryAdapterError({
              operation: "list",
              instanceId: instance.instanceId,
              reason: `codex threads could not be listed in ${instance.homePath}: ${describe(cause)}`,
              cause,
            }),
        ),
      ),

    deleteSession: (instance, sessionId) =>
      homeExists(instance).pipe(
        Effect.flatMap((exists) =>
          !exists
            ? Effect.void
            : withAppServer(instance, (client) =>
                client.request("thread/delete", { threadId: sessionId }),
              ),
        ),
        Effect.asVoid,
        Effect.catchCause((cause) =>
          // A thread the server no longer knows is the state this asked for.
          /not\s*found|no\s+such|unknown\s+thread/i.test(String(cause))
            ? Effect.void
            : Effect.fail(
                new NativeHistoryAdapterError({
                  operation: "delete",
                  instanceId: instance.instanceId,
                  sessionId,
                  reason: `codex thread ${sessionId} was not deleted: ${describe(cause)}`,
                  cause,
                }),
              ),
        ),
      ),
  };

  return adapter;
});
