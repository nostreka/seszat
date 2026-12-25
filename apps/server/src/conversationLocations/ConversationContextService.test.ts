import { execFileSync } from "node:child_process";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { CommandId, EnvironmentId, RunId, ThreadId } from "@seszat/contracts";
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
    const scratch = path.join(yield* fs.realPath(yield* fs.makeTempDirectoryScoped()), "scratch");
    const clone = path.join(scratch, "clone");
    yield* fs.makeDirectory(clone, { recursive: true });
    const git = (...args: Array<string>) =>
      execFileSync("git", ["-c", "user.name=t", "-c", "user.email=t@t", ...args], { cwd: clone });
    git("init", "-q");
    git("-c", "commit.gpgsign=false", "commit", "-q", "--allow-empty", "-m", "init");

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

    yield* recording.releaseThread(threadId);
    expect(yield* sources.forThread(threadId)).toEqual([]);
  }).pipe(Effect.scoped, Effect.provide(layer)),
);
