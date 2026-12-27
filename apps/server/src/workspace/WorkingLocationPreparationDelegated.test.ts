import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it, vi } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  ProviderDriverKind,
  ProviderInstanceId,
  ThreadId,
} from "@seszat/contracts";
import * as HostProcess from "@seszat/shared/HostProcess";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";

import { layerTest as configLayer, type ServerConfig } from "../config.ts";
import {
  ConversationLocationService,
  layer as conversationLocationServiceLayer,
} from "../conversationLocations/ConversationLocationService.ts";
import {
  ConversationLocationStore,
  layer as conversationLocationStoreLayer,
} from "../conversationLocations/ConversationLocationStore.ts";
import { inheritConversationLocations } from "../conversationLocations/InheritConversationLocations.ts";
import { LocationInstructions } from "../conversationLocations/LocationInstructions.ts";
import {
  RepositoryCheckouts,
  namedReferenceSource,
} from "../conversationLocations/RepositoryCheckouts.ts";
import { makeManagedReferences } from "../conversationLocations/ManagedReferences.ts";
import {
  makeFixture,
  git as fixtureGit,
  REMOTE_URL,
} from "../conversationLocations/managedRepositoryFixture.ts";
import { ServerEnvironmentIdentity } from "../environment/ServerEnvironment.ts";
import * as GitWorkflow from "../git/GitWorkflowService.ts";
import { CodexProviderCapabilities } from "../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import { layer as outboxLayer } from "../orchestration-v2/EffectOutbox.ts";
import { layerFromAdapters } from "../orchestration-v2/ProviderAdapterRegistry.ts";
import { ThreadManagementService } from "../orchestration-v2/ThreadManagementService.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import {
  make as makeReservations,
  WorkspaceStorageReservations,
} from "../maintenance/WorkspaceStorageReservations.ts";
import { ManagedProjectFolders } from "../project/ManagedProjectFolders.ts";
import {
  ProjectSetupScriptExecutionError,
  ProjectSetupScriptRunner,
  type ProjectSetupScriptRunnerError,
  type ProjectSetupScriptRunnerInput,
  type ProjectSetupScriptRunnerResult,
} from "../project/ProjectSetupScriptRunner.ts";
import * as RepositoryIdentityResolver from "../project/RepositoryIdentityResolver.ts";
import { SourceRecordingLive } from "../sourceRecording/runtimeLayer.ts";
import { SourceLocationRegistry } from "../sourceRecording/SourceLocationRegistry.ts";
import {
  SourceLocationStore,
  layer as sourceLocationStoreLayer,
} from "../sourceRecording/SourceLocationStore.ts";
import { SourceRecordingService } from "../sourceRecording/SourceRecordingService.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import {
  WorkingLocationPreparation,
  layer as workingLocationPreparationLayer,
} from "./WorkingLocationPreparation.ts";
import type * as ProviderAdapter from "@seszat/provider-core/server/ProviderAdapter";

const makeTestLayer = (
  runSetup: (input: {
    readonly worktreePath: string;
    readonly beforeRun?: ProjectSetupScriptRunnerInput["beforeRun"];
  }) => Effect.Effect<ProjectSetupScriptRunnerResult, ProjectSetupScriptRunnerError>,
  reservations: Layer.Layer<
    WorkspaceStorageReservations,
    never,
    ServerConfig | Path.Path
  > = Layer.mock(WorkspaceStorageReservations)({ reserve: () => Effect.void }),
  ordinary?: string,
) => {
  const git = GitVcsDriver.layer;
  const workflow = Layer.effect(
    GitWorkflow.GitWorkflowService,
    Effect.gen(function* () {
      const driver = yield* GitVcsDriver.GitVcsDriver;
      return GitWorkflow.GitWorkflowService.of({
        hasCommit: ({ cwd, refName }) =>
          driver
            .execute({
              operation: "test.hasCommit",
              cwd,
              args: ["rev-parse", "--verify", `${refName}^{commit}`],
              allowNonZeroExit: true,
            })
            .pipe(Effect.map((result) => result.exitCode === 0)),
        // Real Git behind the default-branch fallback, so reaching it succeeds instead of dying.
        resolvePrimaryRemoteName: driver.resolvePrimaryRemoteName,
        resolveDefaultBranchName: driver.resolveDefaultBranchName,
        resolveWorktreeBaseRemote: driver.resolveWorktreeBaseRemote,
        fetchWorktreeBaseCommit: driver.fetchWorktreeBaseCommit,
      } as GitWorkflow.GitWorkflowService["Service"]);
    }),
  ).pipe(Layer.provide(git));
  const env = Layer.succeed(ServerEnvironmentIdentity, {
    getEnvironmentId: Effect.succeed(EnvironmentId.make("env:delegated-prep-test")),
  });
  const recording = SourceRecordingLive.pipe(Layer.provide(env));
  const setupRunner = Layer.succeed(ProjectSetupScriptRunner, {
    runForThread: runSetup,
  });
  const preparation = workingLocationPreparationLayer.pipe(
    Layer.provide(Layer.mergeAll(git, workflow, recording, setupRunner, reservations)),
  );
  const adapter = {
    instanceId: ProviderInstanceId.make("codex"),
    driver: ProviderDriverKind.make("codex"),
    getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
    planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
    openSession: () => Effect.die("unused"),
  } as ProviderAdapter.ProviderAdapter["Service"];
  const locationService = conversationLocationServiceLayer.pipe(
    Layer.provide(
      Layer.mergeAll(
        conversationLocationStoreLayer,
        sourceLocationStoreLayer,
        recording,
        preparation,
        Layer.mock(LocationInstructions)({ read: () => Effect.succeed([]) }),
        Layer.mock(RepositoryCheckouts)({
          locate: () => (ordinary ? Effect.succeed(ordinary) : Effect.die("unexpected lookup")),
        }),
        Layer.mock(ThreadManagementService)({}),
        layerFromAdapters([adapter]),
        outboxLayer,
        Layer.mock(ManagedProjectFolders)({ namedProjectsRoot: "/tmp/projects" }),
        git,
        RepositoryIdentityResolver.layer.pipe(Layer.provide(git)),
      ),
    ),
  );
  return Layer.mergeAll(
    locationService,
    preparation,
    conversationLocationStoreLayer,
    sourceLocationStoreLayer,
    recording,
    git,
    SqlitePersistence.layerMemory,
  ).pipe(
    Layer.provideMerge(SqlitePersistence.layerMemory),
    Layer.provideMerge(configLayer(process.cwd(), { prefix: "delegated-prep-test-" })),
    Layer.provide(NodeCrypto.layer),
    Layer.provideMerge(NodeServices.layer),
  );
};

const setupSourceRepoAndAttachment = Effect.fn(
  "WorkingLocationPreparationDelegated.test.setupRepo",
)(function* (parentThreadId: ThreadId, label: string) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const git = yield* GitVcsDriver.GitVcsDriver;
  const registry = yield* SourceLocationRegistry;
  const conversationStore = yield* ConversationLocationStore;

  const root = yield* fs.makeTempDirectoryScoped({ prefix: `delegated-repo-${label}-` });
  const bare = path.join(root, "origin.git");
  const repo = path.join(root, "repo");
  yield* fs.makeDirectory(bare, { recursive: true });
  yield* fs.makeDirectory(repo, { recursive: true });
  const runGit = (cwd: string, args: ReadonlyArray<string>) =>
    git.execute({ operation: "test.git", cwd, args });
  yield* runGit(bare, ["init", "--bare", "-b", "main"]);
  yield* runGit(repo, ["init", "-b", "main"]);
  yield* runGit(repo, ["config", "user.name", "Test"]);
  yield* runGit(repo, ["config", "user.email", "test@example.com"]);
  yield* runGit(repo, ["config", "commit.gpgsign", "false"]);
  yield* fs.writeFileString(path.join(repo, ".gitignore"), ".env\n");
  yield* fs.writeFileString(path.join(repo, "README.md"), "hello\n");
  yield* runGit(repo, ["add", ".gitignore", "README.md"]);
  yield* runGit(repo, ["commit", "-m", "initial"]);
  yield* runGit(repo, ["remote", "add", "origin", bare]);
  yield* runGit(repo, ["push", "-u", "origin", "main"]);
  yield* runGit(repo, ["symbolic-ref", "refs/remotes/origin/HEAD", "refs/remotes/origin/main"]);

  const repoReal = yield* fs.realPath(repo);
  const sourceLocation = yield* registry.adopt({ cwd: repoReal, mode: "reference" });
  const attachmentId = CommandId.make(`cmd:attach-${label}`);
  yield* conversationStore.publish({
    attachments: [
      {
        id: attachmentId,
        threadId: parentThreadId,
        locationId: sourceLocation.id,
        role: "reference",
        projectId: null,
        baselineId: null,
        worktreePath: null,
        attachedAt: "2026-12-14T18:00:00.000Z",
        detachedAt: null,
      },
    ],
    snapshot: {
      threadId: parentThreadId,
      revision: 1,
      createdAt: "2026-12-14T18:00:00.000Z",
      executionCwd: "/tmp/parent-scratch",
      locations: [
        {
          attachmentId,
          location: sourceLocation,
          role: "reference",
          baselineId: null,
          instructions: [],
        },
      ],
    },
  });
  return { repo: repoReal, sourceLocation };
});

// A crash on either side of worktree creation must not reselect the base or run setup twice.
for (const existing of [false, true]) {
  it.effect(
    `resumes a pinned ${existing ? "local" : "remote-only"} base ${existing ? "after" : "before"} checkout`,
    () => {
      let setups = 0;
      const layer = makeTestLayer(() => {
        setups++;
        return Effect.succeed({ status: "no-script" });
      });
      return Effect.scoped(
        Effect.gen(function* () {
          const service = yield* ConversationLocationService;
          const git = yield* GitVcsDriver.GitVcsDriver;
          const recorder = yield* SourceRecordingService;
          const store = yield* SourceLocationStore;
          const parentThreadId = ThreadId.make("thread:interrupted");
          const { repo, sourceLocation } = yield* setupSourceRepoAndAttachment(
            parentThreadId,
            "interrupted",
          );
          const run = (...args: string[]) =>
            git
              .execute({ cwd: repo, operation: "test.git", args })
              .pipe(Effect.map((r) => r.stdout.trim()));
          const pinned = yield* run("rev-parse", "HEAD");
          yield* run("branch", "-m", existing ? "stable" : "local");
          if (existing) {
            yield* run("remote", "rename", "origin", "upstream");
            yield* run("push", "-u", "upstream", "stable:release");
          }
          const input = {
            operationId: CommandId.make("delegate-workspace:node:interrupted"),
            parentThreadId,
            sourceLocationId: sourceLocation.id,
            baseRef: existing ? "stable" : "main",
          };
          const fetch = vi.spyOn(git, "fetchRemoteTrackingBranch");
          const stop = existing
            ? vi.spyOn(recorder, "prepare").mockReturnValueOnce(Effect.interrupt)
            : vi.spyOn(git, "createWorktree").mockReturnValueOnce(Effect.interrupt);
          const first = yield* Effect.exit(service.prepareDelegatedWorkspace(input));
          assert.equal(first._tag, "Failure");
          assert.equal(stop.mock.calls.length, 1);
          assert.equal(setups, 0);
          // A local base is read as-is even when it tracks a remote branch; a name the
          // repository lacks starts from the fetched remote branch.
          const target = existing ? "stable" : "origin/main";
          yield* run("commit", "--allow-empty", "-m", "moved");
          if (!existing) yield* run("update-ref", `refs/remotes/${target}`, "HEAD");
          const resumed = yield* service.prepareDelegatedWorkspace(input);
          const baseline = yield* store.baseline(resumed.baselineId!);
          assert.include(baseline, {
            targetRef: target,
            targetCommit: pinned,
            baseCommit: pinned,
            headCommit: pinned,
          });
          assert.equal(
            (yield* service.prepareDelegatedWorkspace(input)).baselineId,
            resumed.baselineId,
          );
          assert.equal(fetch.mock.calls.length, existing ? 0 : 1);
          assert.equal(setups, 1);
        }),
      ).pipe(Effect.provide(layer));
    },
  );
}

// A child can start at the parent's pin, its local branch or the latest remote without
// ever writing its branch, setup files or recording hooks into the private store.
it.live(
  "prepares delegated branches in an ordinary clone from a managed reference",
  () =>
    Effect.gen(function* () {
      const system = yield* FileSystem.FileSystem;
      const ordinary = yield* system.realPath(yield* system.makeTempDirectoryScoped());
      fixtureGit(ordinary, "init", "-q", "-b", "local");
      fixtureGit(ordinary, "remote", "add", "origin", REMOTE_URL);
      fixtureGit(ordinary, "commit", "--allow-empty", "-m", "unpublished");
      const local = fixtureGit(ordinary, "rev-parse", "HEAD");
      const layer = makeTestLayer(
        () => Effect.succeed({ status: "no-script" }),
        undefined,
        ordinary,
      );
      yield* Effect.gen(function* () {
        const fixture = yield* makeFixture;
        const { fs, path, config, driver } = fixture;
        const refs = makeManagedReferences({ fs, path, config, git: driver });
        const source = namedReferenceSource(config.baseDir, REMOTE_URL)!;
        const parentThreadId = ThreadId.make("thread:managed-parent");
        const attachmentId = CommandId.make("parent-reference");
        const service = yield* ConversationLocationService;
        const store = yield* SourceLocationStore;
        yield* Effect.gen(function* () {
          const pinned = yield* fixture.commit({ file: "original" });
          const { cwd, reference } = yield* refs.open(source, null, () => Effect.void);
          const location = yield* (yield* SourceLocationRegistry).adopt({ cwd, mode: "reference" });
          const latest = yield* fixture.commit({ file: "new" });
          const meta = {
            role: "reference" as const,
            baselineId: null,
            managedReference: reference,
          };
          yield* (yield* ConversationLocationStore).publish({
            attachments: [
              {
                ...meta,
                id: attachmentId,
                threadId: parentThreadId,
                locationId: location.id,
                projectId: null,
                worktreePath: null,
                attachedAt: reference.checkedAt,
                detachedAt: null,
              },
            ],
            snapshot: {
              threadId: parentThreadId,
              revision: 1,
              createdAt: reference.checkedAt,
              executionCwd: fixture.root,
              locations: [{ ...meta, attachmentId, location, instructions: [] }],
            },
          });
          for (const [label, baseRef, expected] of [
            ["pinned", pinned, pinned],
            ["branch", "local", local],
            ["latest", undefined, latest],
          ] as const) {
            const prepared = yield* service.prepareDelegatedWorkspace({
              operationId: CommandId.make("delegate-managed-" + label),
              parentThreadId,
              sourceLocationId: location.id,
              branch: "child/" + label,
              baseRef,
            });
            assert.equal(prepared.location.gitCommonDirectory, path.join(ordinary, ".git"));
            assert.equal(fixtureGit(prepared.location.cwd, "rev-parse", "HEAD"), expected);
            assert.equal((yield* store.baseline(prepared.baselineId!))!.baseCommit, expected);
          }
          assert.equal(fixtureGit(cwd, "for-each-ref", "refs/heads"), "");
          assert.equal(fixtureGit(cwd, "config", "core.hooksPath"), "/dev/null");
          assert.equal(yield* fs.readFileString(path.join(cwd, "file")), "original");
        }).pipe(Effect.provideService(HostProcess.Environment, fixture.env));
      }).pipe(Effect.provide(layer));
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  120_000,
);

// Catches delegated preparation fetching a parent's unpushed base from the remote, which
// failed every stacked delegation with "couldn't find remote ref".
it.effect("prepares a delegated worktree from the parent's unpushed branch", () => {
  const layer = makeTestLayer(() => Effect.succeed({ status: "no-script" as const }));
  return Effect.scoped(
    Effect.gen(function* () {
      const service = yield* ConversationLocationService;
      const git = yield* GitVcsDriver.GitVcsDriver;
      const store = yield* SourceLocationStore;
      const parentThreadId = ThreadId.make("thread:stacked");
      const { repo, sourceLocation } = yield* setupSourceRepoAndAttachment(
        parentThreadId,
        "stacked",
      );
      const run = (...args: string[]) =>
        git
          .execute({ cwd: repo, operation: "test.git", args })
          .pipe(Effect.map((r) => r.stdout.trim()));
      yield* run("switch", "-c", "parent/stack");
      yield* run("commit", "--allow-empty", "-m", "parent work");
      const head = yield* run("rev-parse", "HEAD");
      const fetch = vi.spyOn(git, "fetchRemoteTrackingBranch");
      const prepared = yield* service.prepareDelegatedWorkspace({
        operationId: CommandId.make("delegate-workspace:node:stacked"),
        parentThreadId,
        sourceLocationId: sourceLocation.id,
        baseRef: "parent/stack",
        branch: "child/stack",
      });
      assert.include(yield* store.baseline(prepared.baselineId!), {
        targetRef: "parent/stack",
        baseCommit: head,
      });
      assert.equal(prepared.branch, "child/stack");
      assert.equal(fetch.mock.calls.length, 0);
    }),
  ).pipe(Effect.provide(layer));
});

// Catches a worktree cut from an outdated local default branch, which quietly reverts landed work.
it.effect("prepares a named default branch from the remote unless it has its own commits", () => {
  const layer = makeTestLayer(() => Effect.succeed({ status: "no-script" as const }));
  return Effect.scoped(
    Effect.gen(function* () {
      const service = yield* ConversationLocationService;
      const git = yield* GitVcsDriver.GitVcsDriver;
      const store = yield* SourceLocationStore;
      const parentThreadId = ThreadId.make("thread:default-branch");
      const { repo, sourceLocation } = yield* setupSourceRepoAndAttachment(
        parentThreadId,
        "default-branch",
      );
      const run = (...args: string[]) =>
        git
          .execute({ cwd: repo, operation: "test.git", args })
          .pipe(Effect.map((r) => r.stdout.trim()));
      yield* run("commit", "--allow-empty", "-m", "landed");
      const landed = yield* run("rev-parse", "HEAD");
      yield* run("push", "origin", "main");
      yield* run("reset", "--hard", "HEAD~1");
      yield* run("update-ref", "refs/remotes/origin/main", "HEAD");
      const baseCommit = Effect.fn(function* (branch: string) {
        const prepared = yield* service.prepareDelegatedWorkspace({
          operationId: CommandId.make(`delegate-workspace:node:${branch}`),
          parentThreadId,
          sourceLocationId: sourceLocation.id,
          baseRef: "main",
          branch,
        });
        return (yield* store.baseline(prepared.baselineId!))?.baseCommit;
      });
      assert.equal(yield* baseCommit("from-remote"), landed);
      yield* run("commit", "--allow-empty", "-m", "unpushed");
      assert.equal(yield* baseCommit("from-local"), yield* run("rev-parse", "HEAD"));
    }),
  ).pipe(Effect.provide(layer));
});

// Catches a missing commit ID silently starting the worktree from the default branch.
it.effect("refuses a missing commit instead of falling back to the default branch", () => {
  const layer = makeTestLayer(() => Effect.succeed({ status: "no-script" as const }));
  return Effect.scoped(
    Effect.gen(function* () {
      const preparation = yield* WorkingLocationPreparation;
      const threadId = ThreadId.make("thread:missing-commit");
      const { repo } = yield* setupSourceRepoAndAttachment(threadId, "missing-commit");
      for (const startFromOrigin of [false, true]) {
        const failure = yield* preparation
          .prepare({
            operationId: `missing-commit:${startFromOrigin}`,
            threadId,
            source: {
              type: "worktree",
              repositoryRoot: repo,
              baseRef: "0".repeat(40),
              startFromOrigin,
            },
            runSetup: false,
          })
          .pipe(Effect.flip);
        assert.equal(failure.reason, "ref_not_found");
      }
    }),
  ).pipe(Effect.provide(layer));
});

// Catches concurrent setups sharing the same free space, and refusing work that needs none of it.
it.effect("reserves space for setup but not for source-only or read-only locations", () => {
  const GiB = 1024 ** 3;
  const setupEntered = Deferred.makeUnsafe<void>();
  let hasScript = true;
  const layer = makeTestLayer(
    ({ beforeRun }) =>
      hasScript
        ? (beforeRun ?? Effect.void).pipe(
            Effect.andThen(Deferred.succeed(setupEntered, undefined)),
            Effect.andThen(Effect.never),
          )
        : Effect.succeed({ status: "no-script" }),
    Layer.effect(
      WorkspaceStorageReservations,
      makeReservations({
        setupBytes: Effect.succeed(10 * GiB),
        disk: () => Effect.succeed({ freeBytes: 26 * GiB, totalBytes: 100 * GiB, used: 0 }),
      }),
    ),
  );
  return Effect.scoped(
    Effect.gen(function* () {
      const preparation = yield* WorkingLocationPreparation;
      const fs = yield* FileSystem.FileSystem;
      const threadId = ThreadId.make("thread:storage");
      const { repo } = yield* setupSourceRepoAndAttachment(threadId, "storage");
      const worktree = (operationId: string, runSetup?: false) =>
        preparation.prepare({
          operationId,
          threadId,
          source: {
            type: "worktree",
            repositoryRoot: repo,
            baseRef: "main",
            startFromOrigin: false,
          },
          ...(runSetup === undefined ? {} : { runSetup }),
        });
      const running = yield* worktree("running").pipe(Effect.forkChild);
      yield* Deferred.await(setupEntered);

      assert.include((yield* worktree("refused").pipe(Effect.flip)).message, "other preparations");
      const source = yield* worktree("source", false);
      yield* preparation.prepare({
        operationId: "read",
        threadId,
        source: { type: "reference", path: repo },
      });
      const attach = preparation.prepare({
        operationId: "attach",
        threadId,
        source: { type: "directory", path: source.cwd },
      });
      assert.include((yield* Effect.flip(attach)).message, "other preparations");
      hasScript = false;
      yield* attach;

      yield* Fiber.interrupt(running);
      const next = yield* worktree("refused");
      assert.isTrue(yield* fs.exists(next.cwd));
    }),
  ).pipe(Effect.provide(layer));
});

// Catches retries either repeating already-confirmed setup scripts or wrongly skipping setup
// that failed or was never confirmed completed.
it.effect(
  "resumes delegated workspace preparation from the last completed step without repeating confirmed setup",
  () => {
    let setupCalls = 0;
    const layer = makeTestLayer(({ worktreePath }) => {
      setupCalls += 1;
      if (setupCalls === 1) {
        return Effect.fail(
          new ProjectSetupScriptExecutionError({
            threadId: "thread:parent",
            worktreePath,
            terminalId: "term-1",
            scriptName: "setup",
            detail: "failed with exit code 1",
          }),
        );
      }
      if (setupCalls === 2) {
        return Effect.succeed({
          status: "started" as const,
          scriptId: "setup",
          scriptName: "setup",
          scriptCommand: "echo setup",
          terminalId: "term-2",
          cwd: worktreePath,
          async: true,
        });
      }
      return Effect.succeed({
        status: "completed" as const,
        scriptId: "setup",
        scriptName: "setup",
        scriptCommand: "echo setup",
        terminalId: "term-3",
        cwd: worktreePath,
        async: false,
      });
    });

    return Effect.scoped(
      Effect.gen(function* () {
        const service = yield* ConversationLocationService;
        const parentThreadId = ThreadId.make("thread:resume-parent");
        const operationId = CommandId.make("delegate-workspace:node:resume");
        const { sourceLocation } = yield* setupSourceRepoAndAttachment(parentThreadId, "resume");

        // Attempt 1: setup fails after worktree + baseline creation.
        const first = yield* Effect.result(
          service.prepareDelegatedWorkspace({
            operationId,
            parentThreadId,
            sourceLocationId: sourceLocation.id,
          }),
        );
        assert.strictEqual(first._tag, "Failure");
        assert.strictEqual(setupCalls, 1);

        // Attempt 2: reuses worktree + baseline, runs setup, returns unconfirmed "started".
        const second = yield* service.prepareDelegatedWorkspace({
          operationId,
          parentThreadId,
          sourceLocationId: sourceLocation.id,
        });
        assert.strictEqual(setupCalls, 2);

        // Attempt 3: setup was NOT confirmed completed on attempt 2, so it MUST still run.
        const third = yield* service.prepareDelegatedWorkspace({
          operationId,
          parentThreadId,
          sourceLocationId: sourceLocation.id,
        });
        assert.strictEqual(setupCalls, 3);
        assert.strictEqual(third.executionCwd, second.executionCwd);
        assert.strictEqual(third.baselineId, second.baselineId);

        // Attempt 4: setup WAS confirmed completed on attempt 3, so retry skips setup cleanly.
        const fourth = yield* service.prepareDelegatedWorkspace({
          operationId,
          parentThreadId,
          sourceLocationId: sourceLocation.id,
        });
        assert.strictEqual(setupCalls, 3);
        assert.strictEqual(fourth.executionCwd, third.executionCwd);
        assert.strictEqual(fourth.baselineId, third.baselineId);
      }),
    ).pipe(Effect.provide(layer));
  },
);

// Catches cancel cleanup either leaking unmodified prepared worktrees/branches/recordings or
// destroying worktrees that contain ignored/modified files or are already owned by a child.
it.effect(
  "cleans up unmodified prepared worktrees on cancel while protecting ignored, modified, and child-owned ones",
  () => {
    const layer = makeTestLayer(() => Effect.succeed({ status: "no-script" as const }));

    return Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const git = yield* GitVcsDriver.GitVcsDriver;
        const service = yield* ConversationLocationService;
        const conversationStore = yield* ConversationLocationStore;
        const sourceStore = yield* SourceLocationStore;

        const parentThreadId = ThreadId.make("thread:cleanup-parent");
        const { repo, sourceLocation } = yield* setupSourceRepoAndAttachment(
          parentThreadId,
          "cleanup",
        );

        const branchExists = (branch: string) =>
          git
            .execute({
              operation: "test.branchExists",
              cwd: repo,
              args: ["show-ref", "--verify", "--quiet", `refs/heads/${branch}`],
              allowNonZeroExit: true,
            })
            .pipe(Effect.map((result) => result.exitCode === 0));

        // 1. Unmodified worktree cancelled before child creation: worktree, generated branch, and recording are removed.
        const cleanOp = CommandId.make("delegate-workspace:node:clean");
        const clean = yield* service.prepareDelegatedWorkspace({
          operationId: cleanOp,
          parentThreadId,
          sourceLocationId: sourceLocation.id,
        });
        assert.isTrue(yield* fs.exists(clean.executionCwd));
        assert.isNotNull(clean.branch);
        assert.isTrue(yield* branchExists(clean.branch!));
        assert.isNotNull(yield* sourceStore.get(clean.location.id));

        yield* service.cleanupDelegatedWorkspace({ operationId: cleanOp, parentThreadId });
        assert.isFalse(yield* fs.exists(clean.executionCwd));
        assert.isFalse(yield* branchExists(clean.branch!));
        assert.isNull(yield* sourceStore.get(clean.location.id));
        assert.isNull(yield* sourceStore.baseline(clean.baselineId!));

        // 2. Ignored file (.env) present in worktree: MUST BE PROTECTED (not deleted).
        const ignoredOp = CommandId.make("delegate-workspace:node:ignored");
        const withIgnored = yield* service.prepareDelegatedWorkspace({
          operationId: ignoredOp,
          parentThreadId,
          sourceLocationId: sourceLocation.id,
        });
        yield* fs.writeFileString(path.join(withIgnored.executionCwd, ".env"), "SECRET=1\n");
        yield* service.cleanupDelegatedWorkspace({ operationId: ignoredOp, parentThreadId });
        assert.isTrue(yield* fs.exists(withIgnored.executionCwd));
        assert.isTrue(yield* branchExists(withIgnored.branch!));
        assert.isNotNull(yield* sourceStore.get(withIgnored.location.id));

        // 3. Modified tracked file present in worktree: MUST BE PROTECTED.
        const dirtyOp = CommandId.make("delegate-workspace:node:dirty");
        const dirty = yield* service.prepareDelegatedWorkspace({
          operationId: dirtyOp,
          parentThreadId,
          sourceLocationId: sourceLocation.id,
        });
        yield* fs.writeFileString(path.join(dirty.executionCwd, "README.md"), "changed\n");
        yield* service.cleanupDelegatedWorkspace({ operationId: dirtyOp, parentThreadId });
        assert.isTrue(yield* fs.exists(dirty.executionCwd));
        assert.isTrue(yield* branchExists(dirty.branch!));
        assert.isNotNull(yield* sourceStore.get(dirty.location.id));

        // 4. Child already created and owns the prepared workspace: MUST BE PROTECTED.
        const ownedOp = CommandId.make("delegate-workspace:node:owned");
        const owned = yield* service.prepareDelegatedWorkspace({
          operationId: ownedOp,
          parentThreadId,
          sourceLocationId: sourceLocation.id,
        });
        const childThreadId = ThreadId.make("thread:cleanup-child");
        yield* inheritConversationLocations(
          conversationStore,
          sourceStore,
          { preparedWorkspace: owned },
          childThreadId,
          "2026-12-14T18:05:00.000Z",
          "/tmp/child-scratch",
          parentThreadId,
        );
        yield* service.cleanupDelegatedWorkspace({ operationId: ownedOp, parentThreadId });
        assert.isTrue(yield* fs.exists(owned.executionCwd));
        assert.isNotNull(yield* sourceStore.get(owned.location.id));
        assert.strictEqual(
          (yield* sourceStore.baseline(owned.baselineId!))?.threadId,
          childThreadId,
        );
      }),
    ).pipe(Effect.provide(layer));
  },
);

// Catches a worktree prepared from a non-primary remote (explicit remoteName or Forge mirror)
// dropping its recorded merge base when origin lacks that branch.
it.effect(
  "records the remote branch base when preparing from a non-primary remote or Forge mirror",
  () => {
    const layer = makeTestLayer(() => Effect.succeed({ status: "no-script" as const }));
    return Effect.scoped(
      Effect.gen(function* () {
        const preparation = yield* WorkingLocationPreparation;
        const git = yield* GitVcsDriver.GitVcsDriver;
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const threadId = ThreadId.make("thread:two-remotes");
        const { repo } = yield* setupSourceRepoAndAttachment(threadId, "two-remotes");
        const upstreamBare = path.join(path.dirname(repo), "upstream.git");
        yield* fs.makeDirectory(upstreamBare, { recursive: true });
        const run = (cwd: string, ...args: string[]) =>
          git
            .execute({ cwd, operation: "test.git", args })
            .pipe(Effect.map((r) => r.stdout.trim()));

        yield* run(upstreamBare, "init", "--bare", "-b", "release");
        yield* run(repo, "remote", "add", "upstream", upstreamBare);
        yield* run(repo, "checkout", "-b", "stable");
        yield* run(repo, "commit", "--allow-empty", "-m", "upstream release");
        const releaseCommit = yield* run(repo, "rev-parse", "HEAD");
        yield* run(repo, "push", "-u", "upstream", "stable:release");
        yield* run(repo, "checkout", "main");

        // 1. Explicit remoteName on a repository with both origin and upstream (origin lacks release).
        const fromExplicitRemote = yield* preparation.prepare({
          operationId: "two-remotes:explicit",
          threadId,
          source: {
            type: "worktree",
            repositoryRoot: repo,
            baseRef: "release",
            remoteName: "upstream",
          },
          runSetup: false,
        });
        assert.equal(fromExplicitRemote.baseCommit, releaseCommit);
        assert.equal(
          yield* git.readBranchBase(fromExplicitRemote.cwd, fromExplicitRemote.branch!),
          "release",
        );
        assert.equal(
          yield* git.readConfigValue(
            fromExplicitRemote.cwd,
            `branch.${fromExplicitRemote.branch!}.t3-merge-base-ref`,
          ),
          "refs/remotes/upstream/release",
        );

        // 2. Forge mirror where local branch `stable` tracks `upstream/release` (origin lacks release).
        yield* fs.writeFileString(path.join(repo, ".git", "seszat-forge.json"), "{}\n");
        const fromForgeMirror = yield* preparation.prepare({
          operationId: "two-remotes:forge",
          threadId,
          source: {
            type: "worktree",
            repositoryRoot: repo,
            baseRef: "stable",
          },
          runSetup: false,
        });
        assert.equal(fromForgeMirror.baseCommit, releaseCommit);
        assert.equal(
          yield* git.readBranchBase(fromForgeMirror.cwd, fromForgeMirror.branch!),
          "release",
        );
        assert.equal(
          yield* git.readConfigValue(
            fromForgeMirror.cwd,
            `branch.${fromForgeMirror.branch!}.t3-merge-base-ref`,
          ),
          "refs/remotes/upstream/release",
        );
      }),
    ).pipe(Effect.provide(layer));
  },
);
