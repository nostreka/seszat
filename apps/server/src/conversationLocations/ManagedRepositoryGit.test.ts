import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as HostProcess from "@seszat/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import { layerTest as configLayer } from "../config.ts";
import { layer as gitLayer } from "../vcs/GitVcsDriver.ts";
import type { ConversationLocationPreparation } from "@seszat/contracts";
import { managedViewRef, readManagedView, readManagedViewRecord } from "./ManagedReferencePaths.ts";
import { makeManagedReferences } from "./ManagedReferences.ts";
import { namedReferenceSource } from "./RepositoryCheckouts.ts";
import { isOfflineError } from "./ManagedRepositoryGit.ts";

import { makeFixture, git, REMOTE_URL } from "./managedRepositoryFixture.ts";
const LFS_POINTER = "version https://git-lfs.github.com/spec/v1\noid sha256:aa\nsize 1\n";

type Fixture = Effect.Success<typeof makeFixture>;

const test = <A, E>(name: string, body: (fixture: Fixture) => Effect.Effect<A, E>) =>
  it.effect(
    name,
    () =>
      makeFixture.pipe(
        Effect.flatMap((fixture) =>
          body(fixture).pipe(Effect.provideService(HostProcess.Environment, fixture.env)),
        ),
        Effect.scoped,
        Effect.provide(
          gitLayer.pipe(
            Layer.provideMerge(configLayer(process.cwd(), { prefix: "managed-git-" })),
            Layer.provideMerge(Layer.merge(NodeServices.layer, NodeCrypto.layer)),
          ),
        ),
      ),
    60_000,
  );

// Catches: a store other accounts can read, or one that adopts a user's clone or another login.
test("creates a private store once and refuses anything it did not make", (f) =>
  Effect.gen(function* () {
    const { fs, managed, path, store } = f;
    yield* managed.ensureStore(store, REMOTE_URL);
    yield* managed.ensureStore(store, "git@forge.test:Team/App");
    assert.equal(yield* f.connections, 0);
    assert.equal((yield* fs.stat(store)).mode & 0o777, 0o700);
    assert.deepEqual(yield* fs.readDirectory(store), [".git"]);
    assert.deepEqual(yield* fs.readDirectory(path.dirname(store)), ["app"]);

    for (const url of [
      "https://forge.test/team/app.git",
      "ssh://git@forge.test:2222/team/app.git",
      "ssh://git@forge.test/fork/app.git",
    ])
      assert.include((yield* Effect.flip(managed.ensureStore(store, url))).message, "different");

    const other = path.join(f.root, "stores", "other");
    for (const url of [
      "https://user:hunter2@forge.test/team/app.git",
      "https://hunter2@forge.test/team/app.git",
      "ssh://git:hunter2@forge.test/team/app.git",
      "http://forge.test/team/app.git",
      "ext::sh -c hunter2",
      f.upstream,
    ]) {
      const error = yield* Effect.flip(managed.ensureStore(other, url));
      assert.notInclude(error.message, "hunter2");
      assert.isFalse(yield* fs.exists(other));
    }

    const clone = path.join(f.root, "clone");
    git(f.root, "init", "-q", clone);
    git(clone, "remote", "add", "origin", REMOTE_URL);
    yield* fs.chmod(clone, 0o700);
    yield* Effect.flip(managed.ensureStore(clone, REMOTE_URL));
    const link = path.join(f.root, "stores", "link");
    yield* fs.symlink(store, link);
    yield* Effect.flip(managed.ensureStore(link, REMOTE_URL));

    // The user's own rewrite rules pick the account, so a new one is a new identity.
    yield* fs.writeFileString(
      f.globalConfig,
      '[url "ssh://other@forge.test/"]\n\tinsteadOf = ssh://git@forge.test/\n',
    );
    assert.include(
      (yield* Effect.flip(managed.ensureStore(store, REMOTE_URL))).message,
      "different",
    );
    yield* fs.writeFileString(f.globalConfig, "");
    yield* fs.chmod(store, 0o755);
    assert.include(
      (yield* Effect.flip(managed.ensureStore(store, REMOTE_URL))).message,
      "accounts",
    );
  }));

// Catches: reads pinned to the old default branch, and a transfer on every open.
test("follows the remote's current default branch and transfers a commit once", (f) =>
  Effect.gen(function* () {
    const { fs, managed, path, store } = f;
    const first = yield* f.commit({ "a.txt": "1" });
    yield* managed.ensureStore(store, REMOTE_URL);
    assert.deepEqual(yield* managed.fetchDefault(store, "origin"), {
      branch: "main",
      commitSha: first,
    });
    assert.equal(yield* f.connections, 2);
    yield* managed.fetchDefault(store, "origin");
    assert.equal(yield* f.connections, 3);

    // A new branch at a commit that is already here only needs its ref.
    git(f.upstream, "branch", "-m", "main", "next");
    assert.deepEqual(yield* managed.fetchDefault(store, "origin"), {
      branch: "next",
      commitSha: first,
    });
    assert.equal(yield* f.connections, 4);
    assert.equal(git(store, "rev-parse", "refs/remotes/origin/next"), first);

    // Renamed after the remote answered and before the fetch.
    const second = yield* f.commit({ "a.txt": "2" });
    yield* fs.writeFileString(
      path.join(f.root, "before-6"),
      `git -C '${f.upstream}' branch -m next trunk\n`,
    );
    assert.deepEqual(yield* managed.fetchDefault(store, "origin"), {
      branch: "trunk",
      commitSha: second,
    });
    assert.equal(yield* f.connections, 8);
    assert.equal(git(store, "for-each-ref", "refs/heads"), "");
  }));

// Catches: an open that moves the user's branches, files or an ongoing pull.
test("fetches into an ordinary checkout without moving its branches", (f) =>
  Effect.gen(function* () {
    const { fs, managed, path } = f;
    const first = yield* f.commit({ "a.txt": "1" });
    const checkout = path.join(f.root, "checkout");
    git(f.root, "clone", "-q", f.upstream, checkout);
    git(checkout, "remote", "set-url", "origin", REMOTE_URL);
    git(checkout, "config", "remote.origin.fetch", "+refs/*:refs/*");
    git(checkout, "switch", "-q", "-c", "mine");
    yield* fs.writeFileString(path.join(checkout, "a.txt"), "local");
    const second = yield* f.commit({ "a.txt": "2" });
    assert.equal((yield* managed.fetchDefault(checkout, "origin")).commitSha, second);
    assert.equal(git(checkout, "rev-parse", "refs/remotes/origin/main"), second);
    assert.equal(git(checkout, "rev-parse", "main"), first);
    assert.equal(git(checkout, "rev-parse", "HEAD"), first);
    assert.equal(yield* fs.readFileString(path.join(checkout, "a.txt")), "local");
    assert.isFalse(yield* fs.exists(path.join(checkout, ".git", "FETCH_HEAD")));
  }));

// Catches: an old copy served as "offline" after access was revoked or the server's key changed.
test("reports only transport failures as offline and never repeats Git's output", (f) =>
  Effect.gen(function* () {
    const { fs, managed, path, store } = f;
    yield* f.commit({ "a.txt": "1" });
    yield* managed.ensureStore(store, REMOTE_URL);
    const suffix =
      "fatal: Could not read from remote repository.\n\nPlease make sure you have the correct access rights\nand the repository exists.\n";
    const cases: ReadonlyArray<readonly [string, boolean]> = [
      ["ssh: Could not resolve hostname forge.test: Name or service not known\r\n", true],
      ["ssh: connect to host forge.test port 22: Connection refused\r\n", true],
      ["ssh: connect to host forge.test port 22: Connection timed out\r\n", true],
      ["ssh: connect to host forge.test port 22: No route to host\r\n", true],
      ["Connection timed out during banner exchange\r\n", true],
      ["Timeout, server forge.test not responding.\r\n", true],
      ["git@forge.test: Permission denied (publickey).\r\n", false],
      ["Host key verification failed.\r\n", false],
      ["ERROR: Repository not found.\n", false],
      ["remote: ssh: Could not resolve hostname secret: no\n", false],
      ["kex_exchange_identification: Connection closed by remote host\r\n", false],
      ["Connection reset by 192.0.2.1 port 22\r\n", false],
      [
        "ssh: connect to host a.test port 22: Connection refused\r\ngit@forge.test: Permission denied (publickey).\r\n",
        false,
      ],
      ["", false],
    ];
    const failureFile = path.join(f.root, "failure");
    for (const [stderr, offline] of cases) {
      yield* fs.writeFileString(failureFile, stderr + suffix);
      const error = yield* Effect.flip(managed.fetchDefault(store, "origin"));
      assert.equal(isOfflineError(error), offline, stderr);
      assert.notMatch(error.message, /forge\.test|secret|192\.0/);
    }
    yield* fs.remove(failureFile);

    // Closed on every machine, so this is curl's real diagnostic.
    const web = path.join(f.root, "web");
    git(f.root, "init", "-q", web);
    git(web, "remote", "add", "origin", "https://user:hunter2@127.0.0.1:1/team/app.git");
    const refused = yield* Effect.flip(managed.fetchDefault(web, "origin"));
    assert.isTrue(isOfflineError(refused));
    assert.notInclude(refused.message, "hunter2");

    git(f.upstream, "symbolic-ref", "HEAD", "refs/heads/missing");
    const missing = yield* Effect.flip(managed.fetchDefault(store, "origin"));
    assert.include(missing.message, "no default branch");
    assert.isFalse(isOfflineError(missing));
  }));

// Catches: host Git settings leaking into a view, or a changed view handed to the next reader.
test("checks out exactly the commit and notices every change to the view", (f) =>
  Effect.gen(function* () {
    const { fs, managed, path, store } = f;
    const first = yield* f.commit({ "a.txt": "0\n" });
    const files = {
      ".gitattributes": "*.txt text eol=lf\n*.bin filter=upper\n",
      ".gitignore": "*.log\n",
      "a.txt": "1\r\n2\r\n",
      "deep/b.bin": "raw\n",
    };
    const second = yield* f.commit(files);
    const hooks = path.join(f.root, "hooks");
    yield* fs.makeDirectory(hooks);
    const hook = path.join(hooks, "post-checkout");
    yield* fs.writeFileString(hook, `#!/bin/sh\ntouch '${path.join(f.root, "hooked")}'\n`);
    yield* fs.chmod(hook, 0o755);
    yield* fs.writeFileString(
      f.globalConfig,
      `[core]\n\thooksPath = ${hooks}\n\tsparseCheckout = true\n\tautocrlf = true\n[filter "upper"]\n\tsmudge = tr a-z A-Z\n\trequired = true\n`,
    );
    yield* managed.ensureStore(store, REMOTE_URL);
    yield* managed.fetchDefault(store, "origin");

    let count = 0;
    const open = Effect.fnUntraced(function* () {
      const cwd = f.view(`v${(count += 1)}`);
      yield* managed.createView(store, cwd, second);
      return cwd;
    });
    const inspect = (cwd: string) => managed.inspectView(store, cwd, second);
    const invalid = { state: "invalid", incomplete: false } as const;

    const view = yield* open();
    for (const [name, content] of Object.entries(files))
      assert.equal(yield* fs.readFileString(path.join(view, name)), content);
    assert.isFalse(yield* fs.exists(path.join(f.root, "hooked")));
    assert.equal((yield* fs.stat(view)).mode & 0o777, 0o700);
    assert.deepEqual(yield* inspect(view), { state: "clean", incomplete: false });
    assert.deepEqual(yield* managed.inspectView(store, view, first), invalid);
    yield* Effect.flip(managed.createView(store, view, second));
    yield* Effect.flip(managed.createView(store, f.view("short"), "main"));
    const absent = f.view("absent");
    yield* Effect.flip(managed.createView(store, absent, "0".repeat(40)));
    assert.isFalse(yield* fs.exists(absent));
    assert.deepEqual(yield* inspect(absent), invalid);

    yield* fs.writeFileString(path.join(view, "cache.log"), "x");
    assert.deepEqual(yield* inspect(view), { state: "extra", incomplete: false });
    yield* fs.remove(path.join(view, "cache.log"));
    yield* fs.writeFileString(path.join(view, "new.txt"), "x");
    assert.deepEqual(yield* inspect(view), { state: "extra", incomplete: false });
    yield* fs.writeFileString(path.join(view, "a.txt"), "changed\n");
    assert.deepEqual(yield* inspect(view), invalid);

    const changes: ReadonlyArray<(cwd: string) => void> = [
      (cwd) => git(cwd, "rm", "-q", "--cached", "a.txt"),
      (cwd) => git(cwd, "switch", "-q", "-c", "work"),
      (cwd) => git(cwd, "checkout", "-q", first),
      (cwd) => git(cwd, "update-index", "--skip-worktree", "a.txt"),
      (cwd) => git(cwd, "update-index", "--assume-unchanged", "a.txt"),
    ];
    for (const change of changes) {
      const cwd = yield* open();
      // Seen clean before, as on every turn, so nothing remembered may hide the change.
      assert.deepEqual(yield* inspect(cwd), { state: "clean", incomplete: false });
      change(cwd);
      assert.deepEqual(yield* inspect(cwd), invalid, String(change));
    }

    // The same files elsewhere, or a repository put in the view's place, are not this view.
    const original = yield* open();
    const copy = f.view("copy");
    yield* fs.copy(original, copy);
    assert.deepEqual(yield* inspect(copy), invalid);
    assert.deepEqual(yield* inspect(original), { state: "clean", incomplete: false });
    yield* fs.remove(original, { recursive: true });
    git(f.root, "clone", "-q", f.upstream, original);
    git(original, "checkout", "-q", "--detach", second);
    assert.deepEqual(yield* inspect(original), invalid);
  }));

// Catches: an agent taking an empty submodule folder or an LFS pointer for the real content.
test("marks views whose submodules or Git LFS files have no contents", (f) =>
  Effect.gen(function* () {
    const { managed, store } = f;
    yield* managed.ensureStore(store, REMOTE_URL);
    const incomplete = Effect.fnUntraced(function* (name: string) {
      const { commitSha } = yield* managed.fetchDefault(store, "origin");
      yield* managed.createView(store, f.view(name), commitSha);
      const result = yield* managed.inspectView(store, f.view(name), commitSha);
      assert.equal(result.state, "clean");
      return result.incomplete;
    });
    // A pointer-shaped file in a repository without LFS is just a file.
    const base = yield* f.commit({ "docs/pointer.txt": LFS_POINTER });
    assert.isFalse(yield* incomplete("plain"));
    git(f.upstream, "update-index", "--add", "--cacheinfo", `160000,${base},module`);
    yield* f.commit({});
    assert.isTrue(yield* incomplete("submodule"));
    git(f.upstream, "update-index", "--force-remove", "module");
    yield* f.commit({ "assets/.gitattributes": "*.png filter=lfs diff=lfs merge=lfs -text\n" });
    yield* f.commit({ "assets/a.png": LFS_POINTER });
    assert.isTrue(yield* incomplete("lfs"));
  }));

// Catches: work based on a newer commit than the one that was read.
test("copies a read commit into an ordinary repository after the remote dropped it", (f) =>
  Effect.gen(function* () {
    const { managed, path, store } = f;
    const base = yield* f.commit({ "a.txt": "1" });
    const checkout = path.join(f.root, "checkout");
    git(f.root, "clone", "-q", f.upstream, checkout);
    const read = yield* f.commit({ "a.txt": "2" });
    yield* managed.ensureStore(store, REMOTE_URL);
    yield* managed.fetchDefault(store, "origin");
    git(f.upstream, "reset", "-q", "--hard", base);
    yield* f.commit({ "a.txt": "3" });
    // No ref in the store names the commit any more.
    yield* managed.fetchDefault(store, "origin");

    const refs = git(checkout, "for-each-ref");
    yield* managed.transferCommit(store, checkout, read);
    assert.equal(git(checkout, "show", `${read}:a.txt`), "2");
    assert.equal(git(checkout, "for-each-ref"), refs);
    assert.equal(git(checkout, "rev-parse", "HEAD"), base);
    assert.equal(git(checkout, "status", "--porcelain"), "");
    yield* Effect.flip(managed.transferCommit(store, checkout, "0".repeat(40)));
  }));

// A restart must finish the exact reservation, even when Git already checked out the files.
for (const stage of ["before", "after"]) {
  test(`recovers a crash ${stage} worktree add without advancing or replacing the view`, (f) =>
    Effect.gen(function* () {
      const { config, fs, path, driver } = f;
      const name = namedReferenceSource(config.baseDir, REMOTE_URL)!;
      const sha = yield* f.commit({ source: "original" });
      const saved: ConversationLocationPreparation[] = [];
      const save = (value: ConversationLocationPreparation) =>
        Effect.sync(() => {
          saved.push(value);
        });
      const interrupted = makeManagedReferences({
        config,
        fs,
        path,
        git: {
          ...driver,
          execute: (input) => {
            if (!input.args.includes("worktree") || !input.args.includes("add"))
              return driver.execute(input);
            const crash = Effect.die(new Error("simulated host crash"));
            return stage === "before" ? crash : driver.execute(input).pipe(Effect.andThen(crash));
          },
        },
      });
      const result = yield* Effect.exit(interrupted.open(name, null, save));
      assert.equal(result._tag, "Failure");
      const prior = saved[0]!;
      const { cwd } = prior;
      const pending = yield* readManagedViewRecord(cwd);
      assert.isTrue(pending?.pending);
      assert.isNull(yield* readManagedView(cwd));
      const store = pending!.store;
      assert.equal(git(store, "rev-parse", managedViewRef(cwd)), sha);
      assert.equal(yield* fs.exists(path.join(cwd, ".git")), stage === "after");

      yield* f.commit({ source: "advanced" });
      const resumed = makeManagedReferences({ config, fs, path, git: driver });
      const moved = cwd + "-moved";
      yield* fs.rename(cwd, moved);
      yield* fs.copy(moved, cwd);
      yield* Effect.flip(resumed.open(name, prior, save));
      assert.isTrue((yield* readManagedViewRecord(cwd))?.pending);
      yield* fs.remove(cwd, { recursive: true });
      yield* fs.rename(moved, cwd);
      const view = yield* resumed.open(name, prior, save);
      assert.equal(view.cwd, cwd);
      assert.equal(view.reference.commitSha, sha);
      assert.equal(yield* fs.readFileString(path.join(cwd, "source")), "original");
      assert.equal((yield* readManagedView(cwd))?.directoryIdentity, pending!.directoryIdentity);
      assert.equal(
        git(store, "for-each-ref", "--format=%(refname)", "refs/seszat/views"),
        managedViewRef(cwd),
      );
      assert.equal(yield* f.connections, 2);
    }));
}

// Catches two racing named reads cloning twice, or a retry advancing to
// the next default branch tip after the preparation record was persisted.
test("shares a simultaneous fetch and resumes the saved revision without another remote check", (f) =>
  Effect.gen(function* () {
    const refs = makeManagedReferences({ config: f.config, fs: f.fs, path: f.path, git: f.driver });
    const name = namedReferenceSource(f.config.baseDir, REMOTE_URL)!;
    const a = yield* f.commit({ source: "one" });
    const saved: ConversationLocationPreparation[] = [];
    const save = (value: ConversationLocationPreparation) =>
      Effect.sync(() => {
        saved.push(value);
      });
    const [one, two] = yield* Effect.all(
      [refs.open(name, null, save), refs.open(name, null, save)],
      { concurrency: 2 },
    );
    assert.equal(one.cwd, two.cwd);
    assert.equal(one.reference.commitSha, a);
    assert.equal(yield* f.connections, 2);
    const b = yield* f.commit({ source: "two" });
    const next = yield* refs.open(name, null, save);
    assert.notEqual(next.cwd, one.cwd);
    assert.equal(next.reference.commitSha, b);
    const replay = yield* refs.open(name, saved[0]!, save);
    assert.equal(replay.cwd, one.cwd);
    assert.equal(yield* f.connections, 4);
    assert.equal(yield* f.fs.readFileString(f.path.join(one.cwd, "source")), "one");
    yield* f.fs.writeFileString(f.path.join(next.cwd, "source"), "edited");
    assert.isNull(yield* refs.inspect(next.cwd, next.reference));
    const replacement = yield* refs.open(name, null, save);
    assert.notEqual(replacement.cwd, next.cwd);
    assert.equal(yield* f.fs.readFileString(f.path.join(next.cwd, "source")), "edited");
  }));

// Catches: GIT_OPTIONAL_LOCKS=0 leaving racy/stat-dirty index entries unrefreshed on every turn.
test("inspectView refreshes stat-dirty index entries in a managed view", (f) =>
  Effect.gen(function* () {
    const { fs, managed, path, store } = f;
    const sha = yield* f.commit({ "a.txt": "hello\n" });
    yield* managed.ensureStore(store, REMOTE_URL);
    yield* managed.fetchDefault(store, "origin");
    const view = f.view("stat-refresh");
    yield* managed.createView(store, view, sha);
    const filePath = path.join(view, "a.txt");
    // Bump file mtime without changing content so the index entry becomes stat-dirty.
    const future = new Date(Date.now() + 60_000);
    yield* fs.utimes(filePath, future, future);
    assert.notEqual(git(view, "diff-files", "--raw"), "");
    assert.deepEqual(yield* managed.inspectView(store, view, sha), {
      state: "clean",
      incomplete: false,
    });
    assert.equal(git(view, "diff-files", "--raw"), "");
  }));
