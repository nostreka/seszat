import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import type { ConversationLocationPreparation } from "@seszat/contracts";
import * as HostProcess from "@seszat/shared/HostProcess";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";

import { layerTest as configLayer } from "../config.ts";
import { type GitVcsDriver, layer as gitLayer } from "../vcs/GitVcsDriver.ts";
import { makeManagedReferences } from "./ManagedReferences.ts";
import { readManagedView, readManagedViewRecord } from "./ManagedReferencePaths.ts";
import { makeFixture, REMOTE_URL } from "./managedRepositoryFixture.ts";
import { namedReferenceSource } from "./RepositoryCheckouts.ts";

type Fixture = Effect.Success<typeof makeFixture>;

const test = <A, E>(name: string, body: (fixture: Fixture) => Effect.Effect<A, E>) =>
  it.effect(
    name,
    () =>
      makeFixture.pipe(
        Effect.flatMap((fixture) =>
          body(fixture).pipe(
            Effect.provideService(HostProcess.Environment, {
              ...fixture.env,
              GIT_ASKPASS: undefined,
              GIT_SSL_CERT: undefined,
            }),
            Effect.provideService(HostProcess.HomeDirectory, fixture.root),
          ),
        ),
        Effect.scoped,
        Effect.provide(
          gitLayer.pipe(
            Layer.provideMerge(configLayer(process.cwd(), { prefix: "managed-login-" })),
            Layer.provideMerge(Layer.merge(NodeServices.layer, NodeCrypto.layer)),
          ),
        ),
      ),
    60_000,
  );

/** `team/app` on github.com: transfers come from the fixture, logins from Git's own helper call. */
const makeGitHub = Effect.fnUntraced(function* (f: Fixture) {
  const { fs, path } = f;
  const loginFile = path.join(f.root, "login");
  yield* fs.writeFileString(f.globalConfig, `[credential]\n\thelper = "!cat '${loginFile}' #"\n`);
  const state = { online: true, remoteReads: 0, loginReads: 0 };
  const hooks: { duringRead: Effect.Effect<void>; afterLogin: Effect.Effect<void> } = {
    duringRead: Effect.void,
    afterLogin: Effect.void,
  };
  const execute: GitVcsDriver["Service"]["execute"] = Effect.fnUntraced(function* (input) {
    if (input.args.includes("credential")) {
      const result = yield* f.driver.execute(input);
      state.loginReads += 1;
      yield* hooks.afterLogin;
      return result;
    }
    const reads = input.args.includes("ls-remote") && !input.args.includes("--get-url");
    if (!reads && !input.args.includes("fetch")) return yield* f.driver.execute(input);
    if (reads) {
      state.remoteReads += 1;
      yield* hooks.duringRead;
    }
    if (state.online)
      return yield* f.driver.execute({
        ...input,
        args: [
          "-c",
          `url.${path.join(f.root, "remotes")}/.insteadOf=https://github.com/`,
          "-c",
          "protocol.file.allow=always",
          ...input.args,
        ],
      });
    const failed = yield* f.driver.execute({
      ...input,
      args: ["rev-parse", "--verify", "--quiet", "refs/heads/absent"],
    });
    return {
      ...failed,
      stderr:
        "fatal: unable to access 'https://github.com/team/app/': Could not resolve host: github.com\n",
    };
  });
  const references = makeManagedReferences({
    config: f.config,
    fs,
    path,
    git: { ...f.driver, execute },
  });
  const source = namedReferenceSource(f.config.baseDir, "team/app")!;
  return {
    state,
    hooks,
    signIn: (username: string, password: string) =>
      fs
        .writeFileString(loginFile, `username=${username}\npassword=${password}\n`)
        .pipe(Effect.orDie),
    signOut: fs.remove(loginFile),
    open: references.open(source, null, () => Effect.void),
    prepare: (
      prior: ConversationLocationPreparation | null,
      save: (value: ConversationLocationPreparation) => Effect.Effect<void, unknown>,
    ) => references.open(source, prior, save),
  };
});

// A restart can leave either an empty reservation or a ready tree awaiting publication.
for (const stage of ["pending", "ready"]) {
  test(`rechecks the Git login before resuming a ${stage} read`, (f) =>
    Effect.gen(function* () {
      const github = yield* makeGitHub(f);
      const sha = yield* f.commit({ file: "original" });
      yield* github.signIn("alice", "secret-one");
      const saved: ConversationLocationPreparation[] = [];
      const prepare = github.prepare(null, (value) => {
        saved.push(value);
        return stage === "pending" ? Effect.fail("interrupted") : Effect.void;
      });
      if (stage === "pending") yield* Effect.flip(prepare);
      else yield* prepare;
      const prior = saved[0]!;
      const record = yield* readManagedViewRecord(prior.cwd);
      assert.equal(record?.pending === true, stage === "pending");
      yield* f.commit({ file: "advanced" });
      github.state.online = false;
      const retry = github.prepare(prior, () => Effect.void);
      yield* github.signIn("bob", "secret-two");
      assert.include((yield* Effect.flip(retry)).message, "Git login");
      yield* github.signIn("alice", "secret-one");
      const config = yield* f.fs.readFileString(f.globalConfig);
      yield* f.fs.writeFileString(f.globalConfig, config + "[http]\n\tcookieFile = /absent\n");
      assert.include((yield* Effect.flip(retry)).message, "Git login");
      assert.deepEqual(yield* readManagedViewRecord(prior.cwd), record);
      yield* f.fs.writeFileString(f.globalConfig, config);
      const view = yield* retry;
      assert.equal(view.reference.commitSha, sha);
      assert.equal(view.cwd, prior.cwd);
      assert.equal(github.state.remoteReads, 1);
    }));
}

// Catches: files verified for one GitHub account served offline after the host switched to another.
test("serves a saved GitHub read offline only to the login that verified it", (f) =>
  Effect.gen(function* () {
    const { fs, path } = f;
    const github = yield* makeGitHub(f);
    const first = yield* f.commit({ "a.txt": "1" });
    yield* github.signIn("alice", "secret-one");
    const alice = yield* github.open;
    assert.equal(alice.reference.commitSha, first);
    const store = (yield* readManagedView(alice.cwd))!.store;
    const saved = yield* fs.readFileString(path.join(path.dirname(store), "last.json"));
    assert.notMatch(saved, /alice|secret-one/);

    github.state.online = false;
    const offline = yield* github.open;
    assert.isTrue(offline.reference.offline);
    assert.equal(offline.reference.commitSha, first);

    yield* github.signIn("bob", "secret-two");
    assert.include((yield* Effect.flip(github.open)).message, "no verified copy");
    // The name is only a label for a token, such as x-access-token.
    yield* github.signIn("alice", "secret-two");
    assert.include((yield* Effect.flip(github.open)).message, "no verified copy");
    yield* github.signOut;
    assert.include((yield* Effect.flip(github.open)).message, "no verified copy");
    yield* github.signIn("alice", "secret-one");
    assert.isTrue((yield* github.open).reference.offline);

    // A login sent by a cookie file cannot be told apart, so nothing saved is used.
    const config = yield* fs.readFileString(f.globalConfig);
    yield* fs.writeFileString(f.globalConfig, `${config}[http]\n\tcookieFile = /absent\n`);
    assert.include((yield* Effect.flip(github.open)).message, "could not confirm");
    yield* fs.writeFileString(f.globalConfig, config);

    // At the same commit, accounts still get separate views, refs and verification records.
    yield* github.signIn("bob", "secret-two");
    github.state.online = true;
    const bob = yield* github.open;
    assert.isFalse(bob.reference.offline);
    assert.notEqual(bob.cwd, alice.cwd);
    assert.notEqual((yield* readManagedView(bob.cwd))!.store, store);
    github.state.online = false;
    assert.isTrue((yield* github.open).reference.offline);
    yield* github.signIn("alice", "secret-one");
    assert.equal((yield* github.open).cwd, alice.cwd);
  }));

// Catches: a request joining another account's transfer, or a result saved under the wrong login.
test("keeps simultaneous reads of different GitHub logins apart", (f) =>
  Effect.gen(function* () {
    const github = yield* makeGitHub(f);
    yield* f.commit({ "a.txt": "1" });
    yield* github.signIn("alice", "secret-one");
    const started = yield* Deferred.make<void>();
    const secondLogin = yield* Deferred.make<void>();
    github.hooks.duringRead = Deferred.succeed(started, undefined).pipe(
      Effect.andThen(Deferred.await(secondLogin)),
    );
    github.hooks.afterLogin = Effect.suspend(() =>
      github.state.loginReads === 2
        ? Deferred.succeed(secondLogin, undefined).pipe(Effect.asVoid)
        : Effect.void,
    );
    const alice = yield* Effect.forkChild(github.open);
    yield* Deferred.await(started);
    yield* github.signIn("bob", "secret-two");
    const bob = yield* Effect.forkChild(github.open);
    assert.include((yield* Effect.flip(Fiber.join(alice))).message, "login changed");
    yield* Fiber.join(bob);
    assert.equal(github.state.remoteReads, 2);
    github.state.online = false;
    assert.isTrue((yield* github.open).reference.offline);
    yield* github.signIn("alice", "secret-one");
    assert.include((yield* Effect.flip(github.open)).message, "no verified copy");

    // Switched while the remote answered: whose access that proved is unknown, so it is not saved.
    github.state.online = true;
    github.hooks.duringRead = github.signIn("carol", "secret-three");
    assert.include((yield* Effect.flip(github.open)).message, "login changed");
    github.hooks.duringRead = Effect.void;
    github.state.online = false;
    for (const [name, password] of [
      ["alice", "secret-one"],
      ["carol", "secret-three"],
    ] as const) {
      yield* github.signIn(name, password);
      assert.include((yield* Effect.flip(github.open)).message, "no verified copy");
    }
  }));

// Catches: the same switch over SSH, where the key alone picks the account.
test("does not serve a saved SSH read offline after the key changed", (f) =>
  Effect.gen(function* () {
    const { fs, path } = f;
    const references = makeManagedReferences({ config: f.config, fs, path, git: f.driver });
    const source = namedReferenceSource(f.config.baseDir, REMOTE_URL)!;
    const open = references.open(source, null, () => Effect.void);
    yield* f.commit({ "a.txt": "1" });
    const key = path.join(f.root, "key");
    yield* fs.writeFileString(key, "one");
    yield* open;
    yield* fs.writeFileString(
      path.join(f.root, "failure"),
      "ssh: Could not resolve hostname forge.test: Name or service not known\n",
    );
    assert.isTrue((yield* open).reference.offline);
    yield* fs.writeFileString(key, "another");
    assert.include((yield* Effect.flip(open)).message, "no verified copy");
  }));

// Catches: a wrapper script around OpenSSH never sharing a view or a saved read between requests.
test("reuses and serves offline an SSH read made through a wrapper script", (f) =>
  Effect.gen(function* () {
    const { fs, path } = f;
    const references = makeManagedReferences({ config: f.config, fs, path, git: f.driver });
    const source = namedReferenceSource(f.config.baseDir, REMOTE_URL)!;
    const wrapper = path.join(f.root, "agent-git-ssh");
    const open = (body: string) =>
      fs.writeFileString(wrapper, `#!/bin/sh\n${body}\n`).pipe(
        Effect.andThen(fs.chmod(wrapper, 0o755)),
        Effect.andThen(references.open(source, null, () => Effect.void)),
        Effect.provideService(HostProcess.Environment, {
          ...f.env,
          WRAPPER_DIR: f.root,
          GIT_SSH_COMMAND: '"$WRAPPER_DIR/agent-git-ssh"',
        }),
      );
    const passOn = `exec '${path.join(f.root, "ssh")}' "$@"`;
    yield* f.commit({ "a.txt": "1" });
    yield* fs.writeFileString(path.join(f.root, "key"), "one");
    const first = yield* open(passOn);
    assert.equal((yield* open(passOn)).cwd, first.cwd);

    // A program that does not answer like OpenSSH still reads, but shares nothing.
    const other = yield* open(`case " $* " in *" -G "*) exit 1;; esac\n${passOn}`);
    assert.notEqual(other.cwd, first.cwd);

    yield* fs.writeFileString(
      path.join(f.root, "failure"),
      "ssh: Could not resolve hostname forge.test: Name or service not known\n",
    );
    assert.isTrue((yield* open(passOn)).reference.offline);
    yield* fs.writeFileString(path.join(f.root, "key"), "another");
    assert.include((yield* Effect.flip(open(passOn))).message, "no verified copy");
  }));
