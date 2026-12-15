import {
  McpHttpTransport,
  McpServerConfig,
  McpServerKey,
  McpServerName,
  type McpServers,
  McpStdioTransport,
  PROFILE_MCP_SERVER_PREFIX,
} from "@seszat/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as NodeOS from "node:os";

import * as OidcAuth from "../auth/OidcAuth.ts";

const decodeFile = (transport: typeof McpStdioTransport | typeof McpHttpTransport) =>
  Schema.decodeUnknownEffect(
    Schema.fromJsonString(
      Schema.Record(
        McpServerName,
        McpServerConfig.mapFields((fields) => ({ ...fields, transport })),
      ),
    ),
  );
const decodeStdio = decodeFile(McpStdioTransport);
const decodeHttp = decodeFile(McpHttpTransport);
const isServerKey = Schema.is(McpServerKey);

/**
 * The MCP servers a person's threads get on top of the environment's, configured
 * in the same profile directory as their instructions.
 */
export class OwnerMcpServers extends Context.Service<
  OwnerMcpServers,
  {
    /**
     * An ownerless thread uses the environment owner's profile. Undefined if the profile has no list.
     */
    readonly forOwner: (
      ownerSubject: string | null | undefined,
    ) => Effect.Effect<McpServers | undefined>;
  }
>()("@seszat/server/mcp/OwnerMcpServers") {}

export const make = Effect.fn("OwnerMcpServers.make")(function* (
  env: Readonly<Record<string, string | undefined>> = process.env,
  home: string = NodeOS.homedir(),
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  // Read once, like account login itself: admission changes apply on the next launch.
  const people = yield* OidcAuth.loadPeople(env);
  const directory = path.join(home, ".agents", "people");

  const cache = new Map<
    string,
    {
      readonly mtimeMs: number;
      readonly size: FileSystem.File.Info["size"];
      readonly value: McpServers;
    }
  >();

  const readServers = (file: string, decode: ReturnType<typeof decodeFile>) =>
    Effect.gen(function* () {
      const info = yield* fs.stat(file);
      const mtimeMs = Option.isSome(info.mtime) ? info.mtime.value.getTime() : NaN;
      const cached = cache.get(file);
      if (
        cached !== undefined &&
        Number.isFinite(mtimeMs) &&
        cached.mtimeMs === mtimeMs &&
        cached.size === info.size
      ) {
        return cached.value;
      }
      const value = yield* fs.readFileString(file).pipe(Effect.flatMap(decode));
      if (Number.isFinite(mtimeMs)) {
        cache.set(file, { mtimeMs, size: info.size, value });
      } else {
        cache.delete(file);
      }
      return value;
    }).pipe(
      Effect.catchReason("PlatformError", "NotFound", () =>
        Effect.sync(() => {
          cache.delete(file);
          return undefined;
        }),
      ),
      Effect.catch((cause) =>
        Effect.sync(() => {
          cache.delete(file);
        }).pipe(
          Effect.andThen(
            Effect.logWarning("Cannot read the thread owner's MCP servers.", {
              file,
              reason: cause._tag,
            }),
          ),
          Effect.as({}),
        ),
      ),
    );

  const forOwner: OwnerMcpServers["Service"]["forOwner"] = Effect.fn("OwnerMcpServers.forOwner")(
    function* (ownerSubject) {
      if (people === null) return undefined;
      const profile = people.profiles[ownerSubject ?? people.environmentOwnerSubject];
      if (profile === undefined) return undefined;
      // The command list is also read by running releases during a bundle rollout.
      const [commands, remote] = yield* Effect.all(
        [
          readServers(path.join(directory, `${profile}.mcp.json`), decodeStdio),
          readServers(path.join(directory, `${profile}.mcp-http.json`), decodeHttp),
        ],
        { concurrency: 2 },
      );
      if (remote === undefined) return commands;
      const remoteEntries = Object.entries(remote).map(
        ([name, server]) => [`${PROFILE_MCP_SERVER_PREFIX}${profile}_${name}`, server] as const,
      );
      if (remoteEntries.some(([name]) => !isServerKey(name))) {
        yield* Effect.logWarning("Invalid MCP server name in the thread owner's HTTP list.", {
          profile,
        });
        return commands ?? {};
      }
      return { ...commands, ...Object.fromEntries(remoteEntries) };
    },
  );

  return OwnerMcpServers.of({ forOwner });
});

export const layer = Layer.effect(OwnerMcpServers, make());
