import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import { ServerConfig } from "../config.ts";
import {
  managedStoreRoot,
  managedViewRoot,
} from "../conversationLocations/ManagedReferencePaths.ts";
import { makeForgePathAccess, MANAGED_REFERENCE_MARKER } from "./ForgePathAccess.ts";

it.effect(
  "protects the entire private store and view roots through aliases and missing paths",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const root = yield* fs.makeTempDirectoryScoped({ prefix: "reference-guards-" });
      const access = makeForgePathAccess({ fileSystem: fs, path });
      const worktrees = path.join(root, "worktrees");
      const ordinary = path.join(root, "ordinary");
      yield* fs.makeDirectory(ordinary);
      for (const directory of [managedStoreRoot(root), managedViewRoot(worktrees)]) {
        const marker = path.join(directory, MANAGED_REFERENCE_MARKER);
        const child = path.join(directory, "nested");
        yield* fs.makeDirectory(child, { recursive: true });
        yield* fs.writeFileString(marker, "");
        const alias = directory + "-alias";
        const dangling = directory + "-dangling";
        const outbound = path.join(child, "out");
        yield* fs.symlink(child, alias);
        yield* fs.symlink(path.join(child, "absent"), dangling);
        yield* fs.symlink(ordinary, outbound);
        for (const target of [
          directory,
          marker,
          alias,
          dangling,
          outbound,
          path.join(alias, "new"),
        ]) {
          expect(yield* Effect.flip(access.assertWritable(target))).toMatchObject({
            _tag: "ForgeMirrorReadOnlyError",
          });
        }
        yield* fs.remove(marker);
        expect(
          yield* access
            .isForgeMirror(alias)
            .pipe(Effect.provide(ServerConfig.layerTest(root, root))),
        ).toBe(true);
        expect(yield* access.isForgeMirror(directory + "-unrelated")).toBe(false);
      }
      yield* access.assertWritable(ordinary);
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);
