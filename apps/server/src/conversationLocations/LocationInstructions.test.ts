import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import { EnvironmentId, LocationId, type SourceLocation } from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import { layerTest as configLayer } from "../config.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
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
    Effect.provide(layer.pipe(Layer.provide(Layer.mock(GitVcsDriver.GitVcsDriver)({})))),
    Effect.provide(NodeServices.layer),
  ),
);

// Catches Git instruction discovery walking ignored build trees or losing gitignored CLAUDE.local.md files.
it.live(
  "skips ignored build trees while discovering gitignored CLAUDE.local.md and relative imports",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const git = yield* GitVcsDriver.GitVcsDriver;
      const instructions = yield* LocationInstructions;
      const root = yield* fs.realPath(yield* fs.makeTempDirectoryScoped());
      const cwd = path.join(root, "repo");
      yield* fs.makeDirectory(cwd);
      yield* git.execute({ operation: "test.init", cwd, args: ["init", "-b", "main"] });
      yield* fs.writeFileString(path.join(cwd, ".gitignore"), "target/\nCLAUDE.local.md\n");
      yield* fs.makeDirectory(path.join(cwd, "target", "deep"), { recursive: true });
      yield* fs.writeFileString(path.join(cwd, "target", "deep", "AGENTS.md"), "ignored-build");
      yield* fs.writeFileString(
        path.join(cwd, "target", "deep", "CLAUDE.local.md"),
        "ignored-local",
      );
      yield* fs.makeDirectory(path.join(cwd, "packages", "app"), { recursive: true });
      yield* fs.writeFileString(path.join(cwd, "packages", "app", "index.ts"), "export {};\n");
      yield* fs.writeFileString(path.join(cwd, "packages", "app", "CLAUDE.local.md"), "sub-local");
      yield* fs.writeFileString(path.join(cwd, "CLAUDE.local.md"), "root-local");
      yield* fs.writeFileString(path.join(cwd, "imported.md"), "imported-rule");
      yield* fs.writeFileString(
        path.join(cwd, "CLAUDE.md"),
        "Use @seszat/contracts and ask @user. See @./imported.md.",
      );
      yield* git.execute({
        operation: "test.add",
        cwd,
        args: ["add", ".gitignore", "CLAUDE.md", "imported.md", "packages/app/index.ts"],
      });
      const repoLocation: SourceLocation = {
        id: LocationId.make("repo"),
        environmentId: EnvironmentId.make("test"),
        cwd,
        directoryIdentity: cwd,
        kind: "git-worktree",
        gitDirectory: path.join(cwd, ".git"),
        gitCommonDirectory: path.join(cwd, ".git"),
        gitCommonDirectoryIdentity: path.join(cwd, ".git"),
        registeredAt: "2026-01-01T00:00:00.000Z",
      };
      const rules = (yield* instructions.read(repoLocation)).filter((rule) =>
        rule.scopePath.startsWith(cwd),
      );
      const contents = rules.map((rule) => rule.content);
      assert.include(contents, "root-local");
      assert.include(contents, "sub-local");
      assert.include(contents, "imported-rule");
      assert.notInclude(contents, "ignored-build");
      assert.notInclude(contents, "ignored-local");
    }).pipe(
      Effect.scoped,
      Effect.provide(layer.pipe(Layer.provideMerge(GitVcsDriver.layer))),
      Effect.provide(NodeCrypto.layer),
      Effect.provide(configLayer(process.cwd(), { prefix: "location-instructions-" })),
      Effect.provide(NodeServices.layer),
    ),
);
