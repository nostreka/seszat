import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import * as ServerConfig from "../config.ts";
import * as OwnerMcpServers from "./OwnerMcpServers.ts";

it.effect(
  "caches decoded owner MCP config files by (mtimeMs, size), detects live updates, and evicts on removal",
  () =>
    // Catches: re-reading unchanged MCP config files on every turn, serving stale config after a live update, or keeping deleted files cached.
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const home = yield* fs.makeTempDirectoryScoped({ prefix: "owner-mcp-test-" });
        const peopleDir = path.join(home, ".agents", "people");
        yield* fs.makeDirectory(peopleDir, { recursive: true });
        const stdioFile = path.join(peopleDir, "alice.mcp.json");
        yield* fs.writeFileString(
          stdioFile,
          JSON.stringify({
            alpha: {
              transport: { type: "stdio", command: "alpha-bin", args: [] },
            },
          }),
        );

        let readCount = 0;
        const trackingFs: FileSystem.FileSystem = {
          ...fs,
          readFileString: (filePath, encoding) => {
            if (filePath === stdioFile) readCount += 1;
            return fs.readFileString(filePath, encoding);
          },
        };

        const env = {
          SESZAT_OIDC_ISSUER: "https://issuer.test",
          SESZAT_OIDC_AUDIENCE: "seszat",
          SESZAT_OIDC_CLIENT_IDS: JSON.stringify(["client-1"]),
          SESZAT_OIDC_OWNER_SUBJECTS: JSON.stringify(["sub-alice"]),
          SESZAT_OIDC_OWNER_PROFILES: JSON.stringify({ "sub-alice": "alice" }),
        };

        const service = yield* OwnerMcpServers.make(env, home).pipe(
          Effect.provide(ServerConfig.ServerConfig.layerTest(home, home)),
          Effect.provideService(FileSystem.FileSystem, trackingFs),
        );

        const first = yield* service.forOwner("sub-alice");
        expect(Object.keys(first ?? {})).toEqual(["alpha"]);
        expect(readCount).toBe(1);

        // Unchanged file hits the cache without re-reading disk.
        const second = yield* service.forOwner("sub-alice");
        expect(Object.keys(second ?? {})).toEqual(["alpha"]);
        expect(readCount).toBe(1);

        // Live update with different size/mtime immediately invalidates the cache.
        yield* fs.writeFileString(
          stdioFile,
          JSON.stringify({
            alpha: { transport: { type: "stdio", command: "alpha-bin", args: [] } },
            beta: { transport: { type: "stdio", command: "beta-bin", args: ["--flag"] } },
          }),
        );
        const updated = yield* service.forOwner("sub-alice");
        expect(Object.keys(updated ?? {}).toSorted()).toEqual(["alpha", "beta"]);
        expect(readCount).toBe(2);

        // Removing the file evicts the cached entry and returns undefined.
        yield* fs.remove(stdioFile);
        const afterRemove = yield* service.forOwner("sub-alice");
        expect(afterRemove).toBeUndefined();
      }),
    ).pipe(Effect.provide(NodeServices.layer)),
);
