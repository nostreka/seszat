import { execFileSync } from "node:child_process";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import { EnvironmentId, LocationId, type SourceLocation } from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";

import { layerTest as configLayer } from "../config.ts";
import { GitWorkflowService } from "../git/GitWorkflowService.ts";
import { ProjectStoreV2 } from "../orchestration-v2/ProjectStore.ts";
import {
  layer as repositoryIdentityLayer,
  RepositoryIdentityResolver,
} from "../project/RepositoryIdentityResolver.ts";
import * as ServerSettings from "../serverSettings.ts";
import { SourceControlRepositoryService } from "../sourceControl/SourceControlRepositoryService.ts";
import { SourceLocationStore } from "../sourceRecording/SourceLocationStore.ts";
import { GitVcsDriver, layer as gitLayer } from "../vcs/GitVcsDriver.ts";
import { layer, RepositoryCheckouts, namedReferenceSource } from "./RepositoryCheckouts.ts";

const git = (cwd: string, ...args: Array<string>) =>
  execFileSync(
    "git",
    ["-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false", ...args],
    { cwd, encoding: "utf8" },
  ).trim();

it.effect(
  "moves a referenced checkout only with automatic pull on and reports its age otherwise",
  () =>
    // Catches: agents reading outdated files and AGENTS.md without knowing, or an attach that moves
    // a checkout whose owner left automatic pull off.
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const root = yield* fs.realPath(yield* fs.makeTempDirectoryScoped());
      const upstream = path.join(root, "upstream");
      const cwd = path.join(root, "checkout");
      yield* fs.makeDirectory(upstream);
      git(upstream, "init", "-q", "-b", "main");
      git(upstream, "commit", "-q", "--allow-empty", "-m", "one");
      git(root, "clone", "-q", upstream, cwd);
      git(upstream, "commit", "-q", "--allow-empty", "-m", "two");
      const location: SourceLocation = {
        id: LocationId.make("checkout"),
        environmentId: EnvironmentId.make("test"),
        cwd,
        directoryIdentity: "1",
        kind: "git-worktree",
        gitDirectory: path.join(cwd, ".git"),
        gitCommonDirectory: path.join(cwd, ".git"),
        gitCommonDirectoryIdentity: "1",
        registeredAt: "2026-12-22T00:00:00.000Z",
      };
      const check = (defaultAutoPull: boolean) =>
        Effect.gen(function* () {
          const checkouts = yield* RepositoryCheckouts;
          yield* checkouts.refresh(location);
          return yield* checkouts.notice(location);
        }).pipe(
          Effect.provide(
            layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  Layer.effect(
                    GitWorkflowService,
                    Effect.map(GitVcsDriver, (driver) =>
                      GitWorkflowService.of({
                        autoPullDefaultBranch: driver.pullCurrentBranch,
                      } as unknown as GitWorkflowService["Service"]),
                    ),
                  ),
                  Layer.mock(ProjectStoreV2)({
                    findActiveByWorkspaceRoot: () => Effect.succeed(Option.none()),
                  }),
                  ServerSettings.layerTest({ defaultAutoPull }),
                  Layer.mock(SourceLocationStore)({}),
                  Layer.mock(RepositoryIdentityResolver)({}),
                  Layer.mock(SourceControlRepositoryService)({}),
                ),
              ),
              Layer.provide(gitLayer),
              Layer.provide(configLayer(process.cwd(), { prefix: "checkouts-" })),
            ),
          ),
        );
      assert.include(yield* check(false), "it lacks 1 commit(s) of origin/main");
      assert.equal(git(cwd, "log", "-1", "--format=%s"), "one");
      assert.isNull(yield* check(true));
      assert.equal(git(cwd, "log", "-1", "--format=%s"), "two");
      yield* fs.rename(upstream, `${upstream}-gone`);
      assert.include(yield* check(true), "origin could not be fetched");
    }).pipe(Effect.scoped, Effect.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer))),
);

it.effect(
  "finds a repository by name and clones it once, outside folders that get cleaned up",
  () =>
    // Catches: every agent cloning its own copy, or work resting on a scratch clone.
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const root = yield* fs.realPath(yield* fs.makeTempDirectoryScoped());
      const clone = (cwd: string, url: string) => {
        git(root, "init", "-q", "-b", "main", cwd);
        git(cwd, "remote", "add", "origin", url);
      };
      const scratch = path.join(root, "scratch");
      clone(scratch, "https://github.com/Team/App.git");
      git(scratch, "commit", "-q", "--allow-empty", "-m", "one");
      const clones: Array<string> = [];
      yield* Effect.gen(function* () {
        const checkouts = yield* RepositoryCheckouts;
        const expected = path.join(root, "repos", "github.com", "team", "app");
        const names = ["team/app", "git@github.com:Team/App.git", "https://github.com/team/app"];
        for (const name of names) assert.equal(yield* checkouts.locate(name), expected);
        assert.deepEqual(clones, ["https://github.com/team/app"]);
        assert.equal(
          yield* checkouts.locate("git.example.com/team/app"),
          path.join(root, "repos", "git.example.com", "team", "app"),
        );
        // Private forges reject an HTTPS clone without credentials, and only SSH falls back.
        assert.equal(clones[1], "ssh://git@git.example.com/team/app");
        // A protected root must never win ordinary discovery, even at the
        // preferred destination. Existing linked worktrees keep using it.
        yield* fs.writeFileString(path.join(expected, ".git", "seszat-forge.json"), "{}");
        const replacement = yield* checkouts.locate("team/app");
        assert.notEqual(replacement, expected);
        assert.equal(yield* checkouts.locate("team/app"), replacement);
        assert.equal(git(expected, "rev-parse", "HEAD"), git(replacement, "rev-parse", "HEAD"));
        // Catches: preparing by name from a clone that lacks the base, or silently picking one of
        // two clones that disagree on it.
        yield* fs.remove(path.join(expected, ".git", "seszat-forge.json"));
        const locate = (baseRef: string) => checkouts.locate("team/app", baseRef);
        assert.equal(yield* locate("missing"), expected);
        git(replacement, "switch", "-q", "-c", "topic");
        assert.equal(yield* locate("topic"), replacement);
        assert.equal(yield* locate("origin/topic"), expected);
        git(expected, "branch", "topic");
        assert.equal(yield* locate("topic"), expected);
        git(replacement, "commit", "-q", "--allow-empty", "-m", "topic");
        const ambiguous = (yield* Effect.flip(locate("topic"))).message;
        assert.include(ambiguous, expected);
        assert.include(ambiguous, replacement);
        // A clone that was fetched earlier is only behind; preparation fetches the branch.
        git(expected, "commit", "-q", "--allow-empty", "-m", "two");
        git(expected, "update-ref", "refs/remotes/origin/main", "HEAD");
        for (const base of ["main", "origin/main", "refs/remotes/origin/main"])
          assert.equal(yield* locate(base), expected);
        git(replacement, "update-ref", "refs/heads/main", "topic");
        assert.include((yield* Effect.flip(locate("main"))).message, "different commits");
        assert.equal(yield* locate("origin/main"), expected);
        // A retry keeps its recorded checkout, but only for the repository it belongs to.
        assert.equal(yield* checkouts.locate("team/app", "topic", replacement), replacement);
        assert.deepEqual(yield* checkouts.referenceSource("team/app", replacement), {
          type: "path",
          cwd: replacement,
        });
        assert.equal(
          (yield* checkouts.referenceSource("team/other", replacement)).managedRepository,
          "https://github.com/team/other",
        );
        // A repository can also be the namespace of another repository on the same forge.
        for (const childFirst of [true, false]) {
          const parent = `git.example.com/team/${childFirst ? "service" : "library"}`;
          const child = `${parent}/deploy`;
          const first = childFirst ? child : parent;
          const second = childFirst ? parent : child;
          const firstPath = yield* checkouts.locate(first);
          const secondPath = yield* checkouts.locate(second);
          assert.equal(firstPath, path.join(root, "repos", first));
          assert.equal(yield* checkouts.locate(first), firstPath);
          assert.equal(yield* checkouts.locate(second), secondPath);
          assert.equal(path.dirname(secondPath), path.join(root, "repos"));
          assert.isFalse(firstPath.startsWith(secondPath + path.sep));
          assert.isFalse(secondPath.startsWith(firstPath + path.sep));
        }
        for (const name of ["app", "../a/b", "https://github.com/../b/c"])
          assert.include((yield* Effect.flip(checkouts.locate(name))).message, "not a repository");
      }).pipe(
        Effect.provide(
          layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                Layer.mock(GitWorkflowService)({}),
                Layer.mock(ProjectStoreV2)({}),
                ServerSettings.layerTest({
                  addProjectBaseDirectory: path.join(root, "repos"),
                  ghqCloneLayout: true,
                }),
                Layer.mock(SourceLocationStore)({
                  list: () =>
                    Effect.succeed([
                      {
                        location: {
                          kind: "git-worktree",
                          gitCommonDirectory: path.join(scratch, ".git"),
                          registeredAt: "2026-12-22T00:00:00.000Z",
                        },
                        health: {},
                      } as never,
                    ]),
                }),
                repositoryIdentityLayer,
                Layer.mock(SourceControlRepositoryService)({
                  cloneRepository: ({ remoteUrl, destinationPath }) =>
                    Effect.sync(() => {
                      clones.push(remoteUrl!);
                      git(root, "clone", "-q", scratch, destinationPath);
                      git(destinationPath, "remote", "set-url", "origin", remoteUrl!);
                      return { cwd: destinationPath, remoteUrl: remoteUrl!, repository: null };
                    }),
                }),
              ),
            ),
            Layer.provide(gitLayer),
            Layer.provide(configLayer(process.cwd(), { prefix: "checkouts-" })),
          ),
        ),
      );
    }).pipe(Effect.scoped, Effect.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer))),
);

it("separates Git accounts and authorities before naming a private store", () => {
  const storage = (remote: string) => namedReferenceSource("home", remote)?.cwd;
  assert.equal(storage("Team/App"), storage("https://github.com/team/app.git"));
  assert.equal(storage("git@forge.test:team/app"), storage("ssh://git@forge.test/team/app.git"));
  assert.notEqual(
    storage("ssh://me@forge.test/team/app"),
    storage("ssh://other@forge.test/team/app"),
  );
  assert.notEqual(
    storage("https://forge.test/team/app"),
    storage("https://forge.test:8443/team/app"),
  );
  assert.notEqual(storage("https://forge.test/team/app"), storage("ssh://git@forge.test/team/app"));
  for (const name of [
    "https://user@forge.test/a/b",
    "https://forge.test/a/b?query",
    "file:///local/team/app",
    "../foo/bar",
    "http://forge.test/team/app",
  ])
    assert.isUndefined(storage(name));
});
