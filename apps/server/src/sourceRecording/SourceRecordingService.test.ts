import * as NodeChildProcess from "node:child_process";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import { EnvironmentId, RunId, ThreadId } from "@seszat/contracts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Result from "effect/Result";

import * as CheckpointStore from "../checkpointing/CheckpointStore.ts";
import { ServerConfig, layerTest as configLayer } from "../config.ts";
import { ServerEnvironmentIdentity } from "../environment/ServerEnvironment.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as RepositoryIdentityResolver from "../project/RepositoryIdentityResolver.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as VcsDriverRegistry from "../vcs/VcsDriverRegistry.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import { makeForgePathAccess } from "../workspace/ForgePathAccess.ts";
import { gitRecordingHookPaths } from "./GitRecordingHooks.ts";
import * as SourceLocationRegistry from "./SourceLocationRegistry.ts";
import * as SourceLocationStore from "./SourceLocationStore.ts";
import * as SourceRecordingService from "./SourceRecordingService.ts";

const threadId = ThreadId.make("thread:source-recording");

type Hold = {
  readonly entered: Deferred.Deferred<void>;
  readonly release: Deferred.Deferred<void>;
};

/**
 * The real recorder over synthetic repositories. A hold parks the next working-tree
 * snapshot, or the next lookup of a run's baselines, until the test releases it.
 */
function makeHarness(environmentId = "source-recording-test") {
  const holds: { capture: Hold | null; lookup: Hold | null } = { capture: null, lookup: null };
  const park = (step: keyof typeof holds) =>
    Effect.suspend(() => {
      const held = holds[step];
      holds[step] = null;
      return held === null
        ? Effect.void
        : Deferred.succeed(held.entered, undefined).pipe(
            Effect.andThen(Deferred.await(held.release)),
          );
    });
  const checkpoints = Layer.effect(
    CheckpointStore.CheckpointStore,
    Effect.gen(function* () {
      const real = yield* CheckpointStore.CheckpointStore;
      return CheckpointStore.CheckpointStore.of({
        ...real,
        captureCheckpoint: (input) =>
          park("capture").pipe(Effect.andThen(real.captureCheckpoint(input))),
        captureHeadCheckpoint: (input) =>
          park("capture").pipe(Effect.andThen(real.captureHeadCheckpoint(input))),
      });
    }),
  ).pipe(
    Layer.provide(
      CheckpointStore.layer.pipe(
        Layer.provide(VcsDriverRegistry.layer.pipe(Layer.provide(VcsProcess.layer))),
      ),
    ),
  );
  const store = Layer.effect(
    SourceLocationStore.SourceLocationStore,
    Effect.gen(function* () {
      const real = yield* SourceLocationStore.SourceLocationStore;
      return SourceLocationStore.SourceLocationStore.of({
        ...real,
        locationsForRun: (threadId, runId) =>
          real.locationsForRun(threadId, runId).pipe(Effect.tap(() => park("lookup"))),
      });
    }),
  ).pipe(Layer.provide(SourceLocationStore.layer));
  const registry = SourceLocationRegistry.layer.pipe(
    Layer.provide(Layer.mergeAll(SourceLocationStore.layer, GitVcsDriver.layer)),
  );
  const layer = SourceRecordingService.layer.pipe(
    Layer.provideMerge(registry),
    Layer.provideMerge(
      Layer.mergeAll(store, GitVcsDriver.layer, checkpoints, RepositoryIdentityResolver.layer),
    ),
    Layer.provide(
      Layer.succeed(ServerEnvironmentIdentity, {
        getEnvironmentId: Effect.succeed(EnvironmentId.make(environmentId)),
      }),
    ),
    Layer.provide(SqlitePersistence.layerMemory),
    Layer.provideMerge(GitVcsDriver.layer),
    Layer.provide(NodeCrypto.layer),
    Layer.provideMerge(configLayer(process.cwd(), { prefix: "source-recording-" })),
    Layer.provideMerge(NodeServices.layer),
  );
  return {
    layer,
    hold: Effect.fn("SourceRecordingService.test.hold")(function* (step: keyof typeof holds) {
      const held = { entered: yield* Deferred.make<void>(), release: yield* Deferred.make<void>() };
      holds[step] = held;
      return held;
    }),
  };
}

const git = Effect.fn("SourceRecordingService.test.git")(function* (
  cwd: string,
  args: ReadonlyArray<string>,
) {
  const driver = yield* GitVcsDriver.GitVcsDriver;
  return (yield* driver.execute({
    operation: "source recording test",
    cwd,
    args: [
      "-c",
      "user.name=Recording Test",
      "-c",
      "user.email=recording@example.test",
      "-c",
      "commit.gpgsign=false",
      ...args,
    ],
  })).stdout.trim();
});

const makeRepository = Effect.fn("SourceRecordingService.test.makeRepository")(function* (
  root: string,
  name: string,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const cwd = path.join(root, name);
  yield* fs.makeDirectory(cwd);
  yield* git(cwd, ["init", "-b", "main"]);
  yield* git(cwd, ["commit", "--allow-empty", "-m", "initial"]);
  return cwd;
});

const temporaryRoot = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  return yield* fs.realPath(yield* fs.makeTempDirectoryScoped());
});

// Catches unnecessary writes on turn start and stale wrappers blocking final capture after an upgrade.
it.live("leaves a sound recorder untouched and repairs only its stale wrapper", () => {
  const harness = makeHarness();
  return Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const registry = yield* SourceLocationRegistry.SourceLocationRegistry;
    const recording = yield* SourceRecordingService.SourceRecordingService;
    const cwd = yield* makeRepository(yield* temporaryRoot, "repo");
    const location = yield* registry.adopt({ cwd, mode: "working" });
    const prepare = (baselineKey: string) =>
      recording.prepare({ threadId, runId: null, cwd, baselineKey, location });
    const paths = gitRecordingHookPaths({
      gitDirectory: location.gitDirectory!,
      gitCommonDirectory: location.gitCommonDirectory!,
    });
    const first = yield* prepare("first");
    assert.strictEqual(first.locationId, location.id);
    const recorderFiles = [
      ...(yield* fs.readDirectory(paths.hooks)).map((name) => path.join(paths.hooks, name)),
      path.join(paths.common, "runtime.cjs"),
      paths.manifest,
      paths.binding,
      path.join(location.gitCommonDirectory!, "config"),
    ];
    // Every recorder write replaces its file, so an unchanged inode is an unwritten file.
    const inodes = Effect.forEach(recorderFiles, (file) =>
      fs.stat(file).pipe(Effect.map((stat) => `${file}:${Option.getOrThrow(stat.ino)}`)),
    );
    const installed = yield* inodes;
    assert.isAbove(installed.length, 27);

    const second = yield* prepare("second");
    assert.notStrictEqual(second.id, first.id);
    assert.deepStrictEqual(yield* inodes, installed);

    const stale = path.join(paths.hooks, "reference-transaction");
    const wrapper = yield* fs.readFileString(stale);
    yield* fs.writeFileString(stale, `${wrapper}# written by a removed release\n`);
    yield* prepare("third");
    assert.strictEqual(yield* fs.readFileString(stale), wrapper);
    const repaired = yield* inodes;
    assert.deepStrictEqual(
      repaired
        .filter((entry, index) => entry !== installed[index])
        .map((entry) => entry.split(":")[0]),
      [stale],
    );

    yield* fs.writeFileString(stale, "#!/bin/sh\nexit 1\n");
    yield* recording.beforeRemove({ path: cwd });
    assert.strictEqual(yield* fs.readFileString(stale), wrapper);
    yield* git(cwd, ["config", "core.hooksPath", ".other-hooks"]);
    const bypass = yield* recording.beforeRemove({ path: cwd }).pipe(Effect.result);
    assert.isTrue(Result.isFailure(bypass));
    assert.strictEqual(yield* git(cwd, ["config", "core.hooksPath"]), ".other-hooks");
  }).pipe(Effect.scoped, Effect.provide(harness.layer));
});

// Catches prepare trusting a passed location after another directory took its path.
it.live("refuses a known location whose directory was replaced", () => {
  const harness = makeHarness();
  return Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const registry = yield* SourceLocationRegistry.SourceLocationRegistry;
    const recording = yield* SourceRecordingService.SourceRecordingService;
    const root = yield* temporaryRoot;
    const cwd = yield* makeRepository(root, "repo");
    const location = yield* registry.adopt({ cwd, mode: "working" });
    yield* recording.prepare({ threadId, runId: null, cwd, baselineKey: "first", location });

    yield* fs.remove(cwd, { recursive: true });
    yield* makeRepository(root, "repo");
    const replaced = yield* recording
      .prepare({ threadId, runId: null, cwd, baselineKey: "second", location })
      .pipe(Effect.result);
    assert.isTrue(Result.isFailure(replaced));
    assert.isFalse(
      yield* fs.exists(
        gitRecordingHookPaths({
          gitDirectory: location.gitDirectory!,
          gitCommonDirectory: location.gitCommonDirectory!,
        }).manifest,
      ),
    );
  }).pipe(Effect.scoped, Effect.provide(harness.layer));
});

// Catches a turn end in one repository holding up a turn start in another, or the next
// baseline of the same location overtaking that turn end's checkpoint.
it.live("serializes capture and prepare per repository, not across repositories", () => {
  const harness = makeHarness();
  return Effect.gen(function* () {
    const registry = yield* SourceLocationRegistry.SourceLocationRegistry;
    const recording = yield* SourceRecordingService.SourceRecordingService;
    const root = yield* temporaryRoot;
    const busy = yield* registry.adopt({
      cwd: yield* makeRepository(root, "busy"),
      mode: "working",
    });
    const idle = yield* registry.adopt({
      cwd: yield* makeRepository(root, "idle"),
      mode: "working",
    });
    const firstRun = RunId.make("run:first");
    const nextRun = RunId.make("run:next");
    const prepare = (location: typeof busy, runId: RunId) =>
      recording.prepare({
        threadId,
        runId,
        cwd: location.cwd,
        baselineKey: `${runId}:${location.id}`,
        location,
      });
    yield* prepare(busy, firstRun);

    const held = yield* harness.hold("capture");
    const capture = yield* recording
      .capture({ threadId, runId: firstRun })
      .pipe(Effect.forkChild({ startImmediately: true }));
    yield* Deferred.await(held.entered);
    const queued = yield* prepare(busy, nextRun).pipe(Effect.forkChild({ startImmediately: true }));

    yield* prepare(idle, nextRun).pipe(Effect.timeout("20 seconds"));
    assert.isUndefined(queued.pollUnsafe());

    yield* Deferred.succeed(held.release, undefined);
    yield* Fiber.join(capture);
    const baseline = yield* Fiber.join(queued);
    const page = yield* recording.read({ threadId, locationId: busy.id });
    assert.isTrue(
      page.events.some(
        (event) => event.payload.type === "checkpoint" && event.payload.runId === firstRun,
      ),
    );
    assert.strictEqual(baseline.eventSequence, page.latestSequence);
  }).pipe(Effect.scoped, Effect.provide(harness.layer));
});

// Catches a turn start, called while a turn end is still looking up its locations, taking
// the repository first and recording its baseline before that turn end's checkpoint.
it.live("keeps a capture ahead of a prepare called during its baseline lookup", () => {
  const harness = makeHarness();
  return Effect.gen(function* () {
    const registry = yield* SourceLocationRegistry.SourceLocationRegistry;
    const recording = yield* SourceRecordingService.SourceRecordingService;
    const cwd = yield* makeRepository(yield* temporaryRoot, "repo");
    const location = yield* registry.adopt({ cwd, mode: "working" });
    const firstRun = RunId.make("run:first");
    const prepare = (runId: RunId) =>
      recording.prepare({ threadId, runId, cwd, baselineKey: runId, location });
    yield* prepare(firstRun);

    const held = yield* harness.hold("lookup");
    const capture = yield* recording
      .capture({ threadId, runId: firstRun })
      .pipe(Effect.forkChild({ startImmediately: true }));
    yield* Deferred.await(held.entered);
    const next = yield* prepare(RunId.make("run:next")).pipe(
      Effect.forkChild({ startImmediately: true }),
    );
    yield* Deferred.succeed(held.release, undefined);

    yield* Fiber.join(capture);
    const baseline = yield* Fiber.join(next);
    const page = yield* recording.read({ threadId, locationId: location.id });
    assert.isTrue(
      page.events.some(
        (event) => event.payload.type === "checkpoint" && event.payload.runId === firstRun,
      ),
    );
    assert.strictEqual(baseline.eventSequence, page.latestSequence);
  }).pipe(Effect.scoped, Effect.provide(harness.layer));
});

// A release can finish or stop at its durable claim while a capture waits for its repository.
it.live("does not recreate source history after a release overtakes a queued capture", () => {
  const harness = makeHarness();
  return Effect.gen(function* () {
    const registry = yield* SourceLocationRegistry.SourceLocationRegistry;
    const recording = yield* SourceRecordingService.SourceRecordingService;
    const store = yield* SourceLocationStore.SourceLocationStore;
    const root = yield* temporaryRoot;
    const runId = RunId.make("run:release");
    for (const phase of ["shared", "pending", "released"]) {
      const cwd = yield* makeRepository(root, phase);
      const location = yield* registry.adopt({ cwd, mode: "working" });
      yield* recording.prepare({ threadId, runId, cwd, baselineKey: phase, location });
      const other = ThreadId.make("thread:other");
      if (phase === "shared")
        yield* recording.prepare({ threadId: other, runId, cwd, baselineKey: phase, location });
      const held = yield* harness.hold("lookup");
      const capture = yield* recording
        .capture({ threadId, runId })
        .pipe(Effect.forkChild({ startImmediately: true }));
      yield* Deferred.await(held.entered);
      if (phase === "pending") yield* store.beginRelease(location.id, threadId);
      else yield* recording.releaseThread(threadId);
      const prior = yield* store.get(location.id);
      const before = yield* store.latestSequence(location.id);
      const refs = yield* git(cwd, ["show-ref"]);
      yield* Deferred.succeed(held.release, undefined);
      yield* Fiber.join(capture);
      assert.strictEqual(yield* store.latestSequence(location.id), before);
      assert.strictEqual(yield* git(cwd, ["show-ref"]), refs);
      if (phase === "pending") {
        yield* recording.reconcile();
        assert.deepStrictEqual(yield* store.get(location.id), prior);
        yield* recording.releaseThread(threadId);
      }
      if (phase === "shared") yield* recording.releaseThread(other);
      assert.isNull(yield* store.get(location.id));
    }
  }).pipe(Effect.scoped, Effect.provide(harness.layer));
});

// Catches startup recovery rechecking every released folder a host has ever used.
it.live("leaves released folders without Git alone during recovery", () => {
  const harness = makeHarness();
  return Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const registry = yield* SourceLocationRegistry.SourceLocationRegistry;
    const recording = yield* SourceRecordingService.SourceRecordingService;
    const store = yield* SourceLocationStore.SourceLocationStore;
    const root = yield* fs.makeTempDirectoryScoped({ prefix: "source-released-" });
    const adopt = Effect.fnUntraced(function* (name: string) {
      const cwd = path.join(root, name);
      yield* fs.makeDirectory(cwd);
      return yield* registry.adopt({ cwd, mode: "working" });
    });
    const released = yield* adopt("released");
    const removed = yield* adopt("removed");
    yield* recording.beforeRemove({ path: released.cwd, snapshot: false });
    yield* fs.remove(released.cwd, { recursive: true });
    yield* fs.remove(removed.cwd, { recursive: true });
    const before = yield* store.get(released.id);
    assert.strictEqual(before?.health.state, "retained");
    yield* Effect.sleep("5 millis");

    yield* recording.reconcile();

    assert.deepStrictEqual(yield* store.get(released.id), before);
    assert.strictEqual((yield* store.get(removed.id))?.health.state, "retained");
  }).pipe(Effect.scoped, Effect.provide(harness.layer));
});

// Catches reference-transaction preparing phase spawning Node or dropping the original hook's exit code,
// and catches baseline journal files leaking in the spool after SQLite commit.
it.live(
  "skips Node for preparing phase while preserving original hook exit code and cleans baseline journals",
  () => {
    const harness = makeHarness();
    return Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const config = yield* ServerConfig;
      const registry = yield* SourceLocationRegistry.SourceLocationRegistry;
      const recording = yield* SourceRecordingService.SourceRecordingService;
      const store = yield* SourceLocationStore.SourceLocationStore;
      const cwd = yield* makeRepository(yield* temporaryRoot, "hooks");
      const originalHook = path.join(cwd, ".git", "hooks", "reference-transaction");
      yield* fs.writeFileString(
        originalHook,
        '#!/bin/sh\n[ "$1" = "preparing" ] && exit 42\nexit 0\n',
      );
      yield* fs.chmod(originalHook, 0o755);

      const location = yield* registry.adopt({ cwd, mode: "working" });
      const baseline = yield* recording.prepare({
        threadId,
        runId: RunId.make("run:hook-check"),
        cwd,
        baselineKey: "hook-check",
        location,
      });

      const journalPath = path.join(
        config.stateDir,
        "source-recording",
        encodeURIComponent(location.id),
        "baselines",
        `${baseline.id}.json`,
      );
      assert.isFalse(yield* fs.exists(journalPath));

      const paths = gitRecordingHookPaths({
        gitDirectory: location.gitDirectory!,
        gitCommonDirectory: location.gitCommonDirectory!,
      });
      const wrapperPath = path.join(paths.hooks, "reference-transaction");
      // Remove the spool symlink temporarily; if preparing tried mktemp or Node it would fail to launch.
      const spoolTarget = yield* fs.readLink(paths.spool);
      yield* fs.remove(paths.spool);
      try {
        const result = NodeChildProcess.spawnSync(wrapperPath, ["preparing"], {
          cwd,
          input:
            "0000000000000000000000000000000000000000 0000000000000000000000000000000000000000 refs/heads/main\n",
          encoding: "utf8",
        });
        assert.strictEqual(result.status, 42);
        assert.strictEqual(result.stderr, "");
      } finally {
        yield* fs.symlink(spoolTarget, paths.spool);
      }

      yield* recording.capture({ threadId, runId: RunId.make("run:hook-check") });
      const latest = yield* store.latestObservations(location.id);
      assert.strictEqual(latest.latestHead?.oid, baseline.headCommit);
      assert.isNotNull(latest.latestSnapshot?.oid);
    }).pipe(Effect.scoped, Effect.provide(harness.layer));
  },
);

// Catches Git maintenance in one attached repository refusing every turn until it finishes.
it.live("starts a turn while Git still runs in its location", () => {
  const harness = makeHarness();
  return Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const registry = yield* SourceLocationRegistry.SourceLocationRegistry;
    const recording = yield* SourceRecordingService.SourceRecordingService;
    const store = yield* SourceLocationStore.SourceLocationStore;
    const cwd = yield* makeRepository(yield* temporaryRoot, "busy");
    const location = yield* registry.adopt({ cwd, mode: "working" });
    const runId = RunId.make("run:busy");
    const prepare = (baselineKey: string) =>
      recording.prepare({ threadId, runId, cwd, baselineKey, location });
    const state = store.get(location.id).pipe(Effect.map((stored) => stored?.health.state));
    yield* prepare("idle");

    // The launch file of a hook shell that is still alive: this process stands in for it.
    const { spool } = gitRecordingHookPaths({
      gitDirectory: location.gitDirectory!,
      gitCommonDirectory: location.gitCommonDirectory!,
    });
    const launch = path.join(spool, `launch-${process.pid}-running0`);
    yield* fs.writeFileString(launch, "");
    const started = yield* prepare("running");
    assert.strictEqual(started.headCommit, yield* git(cwd, ["rev-parse", "HEAD"]));
    assert.strictEqual(yield* state, "incomplete");
    assert.isTrue(yield* fs.exists(launch));
    // The end of a turn and removal still wait for complete evidence.
    assert.isTrue(
      Result.isFailure(yield* recording.capture({ threadId, runId }).pipe(Effect.result)),
    );
    assert.isTrue(
      Result.isFailure(yield* recording.beforeRemove({ path: cwd }).pipe(Effect.result)),
    );

    yield* fs.remove(launch);
    yield* prepare("finished");
    assert.strictEqual(yield* state, "ready");
  }).pipe(Effect.scoped, Effect.provide(harness.layer));
});

// Catches loose refs piling up until Git packs them through the hooks, and that packing being
// recorded as the deletion of every branch.
it.live("packs refs at the end of a turn and tells packing from deletion", () => {
  const harness = makeHarness();
  return Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const registry = yield* SourceLocationRegistry.SourceLocationRegistry;
    const recording = yield* SourceRecordingService.SourceRecordingService;
    const cwd = yield* makeRepository(yield* temporaryRoot, "packed");
    const location = yield* registry.adopt({ cwd, mode: "working" });
    const runId = RunId.make("run:packed");
    yield* recording.prepare({ threadId, runId, cwd, baselineKey: "packed", location });
    const head = yield* git(cwd, ["rev-parse", "HEAD"]);
    const loose = path.join(cwd, ".git", "refs", "seszat", "backlog");
    yield* fs.makeDirectory(loose, { recursive: true });
    yield* Effect.forEach(
      Array.from({ length: 300 }, (_, index) => index),
      (index) => fs.writeFileString(path.join(loose, `${index}`), `${head}\n`),
    );
    yield* recording.capture({ threadId, runId });
    assert.isFalse(yield* fs.exists(path.join(loose, "0")));
    assert.strictEqual(yield* git(cwd, ["rev-parse", "refs/seszat/backlog/0"]), head);

    yield* git(cwd, ["branch", "kept"]);
    yield* git(cwd, ["branch", "gone"]);
    yield* git(cwd, ["pack-refs", "--all", "--prune"]);
    yield* git(cwd, ["branch", "-D", "gone"]);
    const { events } = yield* recording.read({ threadId, locationId: location.id });
    const removals = (ref: string) =>
      events.flatMap(({ payload }) =>
        payload.type === "reference-transaction" && payload.phase === "committed"
          ? payload.updates.filter(
              (update) => update.ref === ref && /^0+$/.test(update.newOid),
            )
          : [],
      );
    assert.deepStrictEqual(
      removals("refs/heads/kept").map((update) => update.resolvedOid),
      [head],
    );
    assert.isNull(removals("refs/heads/gone").at(-1)?.resolvedOid);
  }).pipe(Effect.scoped, Effect.provide(harness.layer));
});

// Catches dangling symlink cycles causing infinite recursion in ForgePathAccess.resolveTarget.
it.live(
  "terminates on cyclic dangling symlinks and recognizes forge mirrors via single marker stat",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const root = yield* temporaryRoot;
      const access = makeForgePathAccess({ fileSystem: fs, path });

      const cycleA = path.join(root, "cycle-a");
      const cycleB = path.join(root, "cycle-b");
      yield* fs.symlink(cycleB, cycleA);
      yield* fs.symlink(cycleA, cycleB);
      assert.isFalse(yield* access.isForgeMirror(cycleA));

      const nestedA = path.join(root, "nested-a");
      const nestedB = path.join(root, "nested-b");
      yield* fs.symlink(path.join(nestedB, "missing"), nestedA);
      yield* fs.symlink(path.join(nestedA, "missing"), nestedB);
      assert.isFalse(yield* access.isForgeMirror(nestedA));

      const mirror = path.join(root, "mirror");
      yield* fs.makeDirectory(path.join(mirror, ".git"), { recursive: true });
      yield* fs.writeFileString(path.join(mirror, ".git", "seszat-forge.json"), "{}\n");
      const danglingToMirror = path.join(root, "dangling-to-mirror");
      yield* fs.symlink(path.join(mirror, "does-not-exist"), danglingToMirror);
      assert.isTrue(yield* access.isForgeMirror(mirror));
      assert.isTrue(yield* access.isForgeMirror(danglingToMirror));

      const worktree = path.join(root, "worktree");
      yield* fs.makeDirectory(worktree);
      yield* fs.writeFileString(
        path.join(worktree, ".git"),
        "gitdir: ../mirror/.git/worktrees/w\n",
      );
      assert.isFalse(yield* access.isForgeMirror(worktree));
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
);

// Catches a development server being refused in, or taking over, a worktree the installed one records.
it.live("records a worktree another environment already records without disturbing it", () => {
  const installed = makeHarness("env:installed");
  const development = makeHarness("env:development");
  return Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const root = yield* temporaryRoot;
    const repository = yield* makeRepository(root, "repo");
    const cwd = path.join(root, "worktree");
    yield* git(repository, ["worktree", "add", "-b", "feature", cwd]);

    yield* Effect.gen(function* () {
      const registry = yield* SourceLocationRegistry.SourceLocationRegistry;
      const recording = yield* SourceRecordingService.SourceRecordingService;
      const prepare = (baselineKey: string) =>
        recording.prepare({ threadId, runId: null, cwd, baselineKey });
      yield* prepare("first");
      const location = yield* registry.adopt({ cwd, mode: "working" });
      const paths = gitRecordingHookPaths({
        gitDirectory: location.gitDirectory!,
        gitCommonDirectory: location.gitCommonDirectory!,
      });
      // Released versions published one marker for every environment.
      const markers = path.dirname(paths.binding);
      const shared = path.join(markers, "location.json");
      yield* fs.rename(path.join(markers, "location-env%3Ainstalled.json"), shared);
      const files = [
        shared,
        paths.binding,
        paths.manifest,
        path.join(location.gitCommonDirectory!, "config"),
      ];
      const before = yield* Effect.forEach(files, (file) => fs.readFileString(file));

      yield* Effect.gen(function* () {
        const registry = yield* SourceLocationRegistry.SourceLocationRegistry;
        const recording = yield* SourceRecordingService.SourceRecordingService;
        const runId = RunId.make("run:development");
        const baseline = yield* recording.prepare({ threadId, runId, cwd, baselineKey: "dev" });
        assert.notStrictEqual(baseline.locationId, location.id);
        yield* git(cwd, ["commit", "--allow-empty", "-m", "development"]);
        yield* recording.capture({ threadId, runId });
        const read = yield* recording.read({ threadId, locationId: baseline.locationId });
        assert.strictEqual(read.health.state, "incomplete");
        assert.include(read.health.error, "Another Seszat environment");
        assert.includeMembers(
          read.events.map((event) => event.payload.type),
          ["reflog", "checkpoint"],
        );

        // A copied repository carries this environment's marker and stays refused.
        yield* recording.prepare({ threadId, runId: null, cwd: repository, baselineKey: "main" });
        const copy = path.join(root, "copy");
        yield* fs.copy(repository, copy);
        const copied = yield* Effect.result(registry.adopt({ cwd: copy, mode: "working" }));
        assert.isTrue(Result.isFailure(copied));
        if (Result.isFailure(copied))
          assert.include(copied.failure.message, "different directory instance");

        yield* recording.releaseThread(threadId);
      }).pipe(Effect.provide(development.layer, { local: true }));

      assert.deepStrictEqual(
        yield* Effect.forEach(files, (file) => fs.readFileString(file)),
        before,
      );
      yield* registry.validate(location);
      const again = yield* prepare("second");
      assert.strictEqual(again.locationId, location.id);
      const read = yield* recording.read({ threadId, locationId: location.id });
      assert.strictEqual(read.health.state, "ready");
      assert.include(
        read.events.map((event) => event.payload.type),
        "reference-transaction",
      );
    }).pipe(Effect.provide(installed.layer));
  }).pipe(Effect.provide(installed.layer), Effect.scoped);
});

// Catches captures and release failing for good once the environment that owned the recorder leaves.
it.live("keeps recording when the other environment leaves and takes over on the next turn", () => {
  const installed = makeHarness("env:installed");
  const development = makeHarness("env:development");
  return Effect.gen(function* () {
    const cwd = yield* makeRepository(yield* temporaryRoot, "repo");
    const owner = yield* SourceRecordingService.SourceRecordingService;
    yield* owner.prepare({ threadId, runId: null, cwd, baselineKey: "installed" });
    yield* Effect.gen(function* () {
      const recording = yield* SourceRecordingService.SourceRecordingService;
      const runId = RunId.make("run:development");
      const { locationId } = yield* recording.prepare({
        threadId,
        runId,
        cwd,
        baselineKey: "first",
      });
      const health = recording
        .read({ threadId, locationId })
        .pipe(Effect.map((read) => read.health.state));
      yield* owner.releaseThread(threadId);
      yield* recording.capture({ threadId, runId });
      assert.strictEqual(yield* health, "incomplete");
      yield* recording.prepare({ threadId, runId: null, cwd, baselineKey: "second" });
      assert.strictEqual(yield* health, "ready");
      yield* recording.releaseThread(threadId);
    }).pipe(Effect.provide(development.layer, { local: true }));
  }).pipe(Effect.provide(installed.layer), Effect.scoped);
});

it.live("names the branch, remote default and merge base a baseline started from", () => {
  // Catches: one combined ref or status read attributing the wrong commit, branch or changes.
  const harness = makeHarness();
  return Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const root = yield* fs.makeTempDirectoryScoped({ prefix: "source-baseline-" });
    const recording = yield* SourceRecordingService.SourceRecordingService;
    const upstream = yield* makeRepository(root, "upstream");
    const cwd = path.join(root, "clone");
    yield* git(root, ["clone", "-q", upstream, cwd]);
    const base = yield* git(cwd, ["rev-parse", "HEAD"]);
    yield* git(cwd, ["switch", "-q", "-c", "feature/work"]);
    yield* git(cwd, ["commit", "-q", "--allow-empty", "-m", "mine"]);
    const head = yield* git(cwd, ["rev-parse", "HEAD"]);
    yield* git(upstream, ["commit", "-q", "--allow-empty", "-m", "theirs"]);
    yield* git(cwd, ["fetch", "-q"]);
    const target = yield* git(cwd, ["rev-parse", "origin/main"]);
    const prepare = (key: string) =>
      recording.prepare({ threadId, runId: null, cwd, baselineKey: key });

    const clean = yield* prepare("clean");
    assert.deepInclude(clean, {
      branch: "feature/work",
      headCommit: head,
      targetRef: "refs/remotes/origin/main",
      targetCommit: target,
      baseCommit: base,
      dirtyStatus: "",
    });
    assert.strictEqual(yield* git(cwd, ["rev-parse", `${clean.snapshotCommit}^`]), head);

    yield* fs.writeFileString(path.join(cwd, "new.txt"), "new");
    yield* git(cwd, ["checkout", "-q", "--detach"]);
    const dirty = yield* prepare("dirty");
    assert.deepInclude(dirty, { branch: null, headCommit: head, dirtyStatus: "?? new.txt\0" });
    assert.strictEqual(yield* git(cwd, ["show", `${dirty.snapshotCommit}:new.txt`]), "new");

    // The remote deleted its default branch, so nothing names a target any more.
    yield* git(cwd, ["update-ref", "-d", "refs/remotes/origin/main"]);
    assert.deepInclude(yield* prepare("no target"), {
      targetRef: null,
      targetCommit: null,
      baseCommit: head,
    });
  }).pipe(Effect.scoped, Effect.provide(harness.layer));
});
