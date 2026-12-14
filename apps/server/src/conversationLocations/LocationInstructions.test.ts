import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import { EnvironmentId, LocationId, type SourceLocation } from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import { GitVcsDriver } from "../vcs/GitVcsDriver.ts";
import { LocationInstructions, layer } from "./LocationInstructions.ts";

const folder = (cwd: string): SourceLocation => ({
  id: LocationId.make("folder"),
  environmentId: EnvironmentId.make("test"),
  cwd,
  directoryIdentity: cwd,
  kind: "directory",
  gitDirectory: null,
  gitCommonDirectory: null,
  gitCommonDirectoryIdentity: null,
  registeredAt: "2026-01-01T00:00:00.000Z",
});

// A fast directory walk must still see edits on every turn and stop at nested worktrees.
it.effect("refreshes folder instructions without crossing repository or symlink boundaries", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const instructions = yield* LocationInstructions;
    const root = yield* fs.makeTempDirectoryScoped();
    const cwd = path.join(root, "scratch");
    for (const dir of ["nested", "checkout", "clone", "node_modules"]) {
      yield* fs.makeDirectory(path.join(cwd, dir), { recursive: true });
      yield* fs.writeFileString(path.join(cwd, dir, "AGENTS.md"), dir);
    }
    yield* fs.writeFileString(path.join(cwd, "checkout", ".git"), "gitdir: ../other");
    yield* fs.makeDirectory(path.join(cwd, "clone", ".git"));
    yield* fs.symlink(path.join(cwd, "node_modules"), path.join(cwd, "link"));
    yield* fs.writeFileString(path.join(root, "AGENTS.md"), "ancestor");
    const read = instructions
      .read(folder(cwd))
      .pipe(
        Effect.map((rules) =>
          rules.filter((r) => r.scopePath.startsWith(root)).map((r) => r.content),
        ),
      );
    assert.deepEqual(yield* read, ["ancestor", "nested"]);
    yield* fs.writeFileString(path.join(cwd, "nested", "AGENTS.override.md"), "new");
    assert.deepEqual(yield* read, ["ancestor", "new"]);
    yield* fs.remove(cwd, { recursive: true });
    assert.match((yield* Effect.flip(read)).message, /Cannot capture instructions/);
  }).pipe(
    Effect.scoped,
    Effect.provide(layer.pipe(Layer.provide(Layer.mock(GitVcsDriver)({})))),
    Effect.provide(NodeServices.layer),
  ),
);
