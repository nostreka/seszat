import { execFileSync } from "node:child_process";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { CommandId, EnvironmentId, RunId, ThreadId } from "@seszat/contracts";
import { formatConversationContext } from "@seszat/shared/conversationContext";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";

import * as CheckpointStore from "../checkpointing/CheckpointStore.ts";
import * as ServerConfig from "../config.ts";
import { ServerEnvironmentIdentity } from "../environment/ServerEnvironment.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as RepositoryIdentityResolver from "../project/RepositoryIdentityResolver.ts";
import * as SourceLocationRegistry from "../sourceRecording/SourceLocationRegistry.ts";
import * as SourceLocationStore from "../sourceRecording/SourceLocationStore.ts";
import * as SourceRecordingService from "../sourceRecording/SourceRecordingService.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as VcsDriverRegistry from "../vcs/VcsDriverRegistry.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import * as ConversationContextService from "./ConversationContextService.ts";
import * as ConversationLocationStore from "./ConversationLocationStore.ts";
import * as LocationInstructions from "./LocationInstructions.ts";

const threadId = ThreadId.make("thread:expired-scratch");

const git = (cwd: string, ...args: Array<string>) =>
  execFileSync(
    "git",
    ["-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false", ...args],
    { cwd },
  );
const initRepository = (cwd: string) => {
  git(cwd, "init", "-q");
  git(cwd, "commit", "-q", "--allow-empty", "-m", "init");
};

const layer = ConversationContextService.layer.pipe(
  Layer.provideMerge(LocationInstructions.layer),
  Layer.provideMerge(SourceRecordingService.layer),
  Layer.provideMerge(SourceLocationRegistry.layer),
  Layer.provideMerge(
    Layer.mergeAll(
      ConversationLocationStore.layer,
      SourceLocationStore.layer,
      RepositoryIdentityResolver.layer,
      CheckpointStore.layer.pipe(
        Layer.provide(VcsDriverRegistry.layer.pipe(Layer.provide(VcsProcess.layer))),
      ),
      Layer.succeed(ServerEnvironmentIdentity, {
        getEnvironmentId: Effect.succeed(EnvironmentId.make("expired-scratch-test")),
      }),
    ),
  ),
  Layer.provideMerge(GitVcsDriver.layer),
  Layer.provide(SqlitePersistence.layerMemory),
  Layer.provide(NodeCrypto.layer),
  Layer.provideMerge(ServerConfig.layerTest(process.cwd(), { prefix: "expired-scratch-" })),
  Layer.provideMerge(NodeServices.layer),
);

it.live("resumes in a fresh folder after maintenance deleted the thread's scratch folder", () =>
  // Catches: the recreated folder being refused as a replaced location, which fails every later
  // turn of the thread, and a clone deleted with the folder blocking a restart or the purge.
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const registry = yield* SourceLocationRegistry.SourceLocationRegistry;
    const recording = yield* SourceRecordingService.SourceRecordingService;
    const store = yield* ConversationLocationStore.ConversationLocationStore;
    const sources = yield* SourceLocationStore.SourceLocationStore;
    const context = yield* ConversationContextService.ConversationContextService;
    const { baseDir } = yield* ServerConfig.ServerConfig;
    const scratch = path.join(yield* fs.realPath(baseDir), "scratch", "folder");
    const clone = path.join(scratch, "clone");
    yield* fs.makeDirectory(clone, { recursive: true });
    initRepository(clone);

    const createdAt = "2026-12-25T00:00:00.000Z";
    const entries = yield* Effect.forEach([scratch, clone], (cwd, index) =>
      registry.adopt({ cwd, mode: "working" }).pipe(
        Effect.map((location) => ({
          location,
          attachmentId: CommandId.make(`attach-${String(index)}`),
        })),
      ),
    );
    yield* store.publish({
      attachments: entries.map(({ location, attachmentId }) => ({
        id: attachmentId,
        threadId,
        locationId: location.id,
        role: "working" as const,
        projectId: null,
        baselineId: null,
        worktreePath: null,
        attachedAt: createdAt,
        detachedAt: null,
      })),
      snapshot: {
        threadId,
        revision: 1,
        createdAt,
        executionCwd: scratch,
        locations: entries.map(({ location, attachmentId }) => ({
          attachmentId,
          location,
          role: "working" as const,
          baselineId: null,
          instructions: [],
        })),
      },
    });
    const capture = (run: string) =>
      context
        .captureForRun({ threadId, runId: RunId.make(run) })
        .pipe(Effect.map((snapshot) => snapshot?.locations.map((entry) => entry.location.cwd)));
    expect(yield* capture("before")).toEqual([scratch, clone]);

    for (const round of ["first", "second"]) {
      yield* recording.beforeRemove({ path: scratch, snapshot: false });
      yield* fs.remove(scratch, { recursive: true });
      // A server restart in between checks every registered location.
      yield* recording.reconcile();
      expect(yield* capture(`${round}-resume`)).toEqual([scratch]);
      expect(yield* capture(`${round}-next`)).toEqual([scratch]);
    }

    // Another repository at the clone's path is not the recorded one, whose history is gone.
    yield* fs.makeDirectory(clone);
    initRepository(clone);
    yield* recording.reconcile();
    yield* recording.releaseThread(threadId);
    expect(yield* sources.forThread(threadId)).toEqual([]);
  }).pipe(Effect.scoped, Effect.provide(layer)),
);

it.live("starts a new run without a missing reference and preserves earlier runs", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const registry = yield* SourceLocationRegistry.SourceLocationRegistry;
    const store = yield* ConversationLocationStore.ConversationLocationStore;
    const context = yield* ConversationContextService.ConversationContextService;
    const root = yield* fs.realPath(yield* fs.makeTempDirectoryScoped());
    const clone = path.join(root, "reference");
    const working = path.join(root, "work");
    yield* fs.makeDirectory(working);
    yield* fs.makeDirectory(clone);
    initRepository(clone);
    yield* fs.writeFileString(path.join(clone, "AGENTS.md"), "Old reference rules");
    const createdAt = "2026-12-25T00:00:00.000Z";
    const locations = yield* Effect.forEach(["working", "reference"] as const, (role) =>
      registry.adopt({ cwd: role === "working" ? working : clone, mode: role }).pipe(
        Effect.map((location) => ({
          location,
          role,
          attachmentId: CommandId.make(`attach-${role}`),
          baselineId: null,
          instructions: [],
        })),
      ),
    );
    yield* store.publish({
      attachments: locations.map(({ location, attachmentId, role }) => ({
        id: attachmentId,
        threadId,
        locationId: location.id,
        role,
        projectId: null,
        baselineId: null,
        worktreePath: null,
        attachedAt: createdAt,
        detachedAt: null,
      })),
      snapshot: { threadId, revision: 1, createdAt, executionCwd: root, locations },
    });
    const capture = (run: string) => context.captureForRun({ threadId, runId: RunId.make(run) });
    const before = (yield* capture("before"))!;
    expect(formatConversationContext(before)).toContain("Old reference rules");
    yield* fs.rename(clone, path.join(root, "moved"));
    yield* fs.makeDirectory(clone);
    initRepository(clone);
    // An unrelated checkout at the old path still requires an explicit decision.
    yield* Effect.flip(capture("replaced"));
    expect(yield* store.attachments(threadId)).toHaveLength(2);
    yield* fs.remove(clone, { recursive: true });
    yield* Effect.flip(capture("before"));
    const after = (yield* capture("after"))!;
    expect(after.locations.map((entry) => entry.location.cwd)).toEqual([working]);
    expect(after.revision).toBe(before.revision + 1);
    expect(formatConversationContext(after)).toContain(JSON.stringify(clone));
    expect(formatConversationContext(after)).not.toContain("Old reference rules");
    expect(yield* store.forRun(threadId, RunId.make("before"))).toEqual(before);
    expect((yield* store.attachments(threadId)).map((item) => item.role)).toEqual(["working"]);
    expect((yield* store.attachments(threadId, true))[1]?.detachedAt).toBeTruthy();
    expect(yield* capture("next")).toEqual(after);
  }).pipe(Effect.scoped, Effect.provide(layer)),
);

it.live("never puts an empty folder in place of a removed worktree", () =>
  // Catches: a thread that runs in its worktree continuing in an empty folder there, without its
  // repository, and a worktree recovery restored being refused as a replaced location.
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const registry = yield* SourceLocationRegistry.SourceLocationRegistry;
    const recording = yield* SourceRecordingService.SourceRecordingService;
    const store = yield* ConversationLocationStore.ConversationLocationStore;
    const context = yield* ConversationContextService.ConversationContextService;
    const root = yield* fs.realPath(yield* fs.makeTempDirectoryScoped());
    const repository = path.join(root, "repo");
    const worktree = path.join(root, "worktree");
    yield* fs.makeDirectory(repository);
    initRepository(repository);
    git(repository, "worktree", "add", "-q", "-b", "topic", worktree);
    const location = yield* registry.adopt({ cwd: worktree, mode: "working" });
    const remove = Effect.gen(function* () {
      yield* recording.beforeRemove({ path: worktree, snapshot: false });
      git(repository, "worktree", "remove", "--force", worktree);
    });
    const capture = (thread: ThreadId, run: string) =>
      context
        .captureForRun({ threadId: thread, runId: RunId.make(run) })
        .pipe(Effect.map((snapshot) => snapshot?.locations.map((entry) => entry.location.cwd)));

    for (const thread of ["restored", "lost"].map((id) => ThreadId.make(id))) {
      const attachmentId = CommandId.make(`attach-${thread}`);
      const createdAt = "2026-12-25T00:00:00.000Z";
      yield* store.publish({
        attachments: [
          {
            id: attachmentId,
            threadId: thread,
            locationId: location.id,
            role: "working",
            projectId: null,
            baselineId: null,
            worktreePath: worktree,
            attachedAt: createdAt,
            detachedAt: null,
          },
        ],
        snapshot: {
          threadId: thread,
          revision: 1,
          createdAt,
          executionCwd: worktree,
          locations: [
            { attachmentId, location, role: "working", baselineId: null, instructions: [] },
          ],
        },
      });
    }

    yield* remove;
    expect(yield* capture(ThreadId.make("lost"), "lost")).toEqual([]);
    expect(yield* fs.exists(worktree)).toBe(false);
    // Turn start restores the worktree of a thread with a project before reading its locations.
    git(repository, "worktree", "add", "-q", worktree, "topic");
    expect(yield* capture(ThreadId.make("restored"), "restored")).toEqual([worktree]);
  }).pipe(Effect.scoped, Effect.provide(layer)),
);
