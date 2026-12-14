import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  LocationId,
  ThreadId,
  type RepositoryIdentity,
  type SourceLocation,
} from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";

import * as CheckpointStore from "../checkpointing/CheckpointStore.ts";
import { layerTest as configLayer } from "../config.ts";
import {
  ConversationLocationStore,
  layer as conversationLocationStoreLayer,
} from "../conversationLocations/ConversationLocationStore.ts";
import { inheritConversationLocations } from "../conversationLocations/InheritConversationLocations.ts";
import { ServerEnvironmentIdentity } from "../environment/ServerEnvironment.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as VcsDriverRegistry from "../vcs/VcsDriverRegistry.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import { SourceRecordingLive } from "./runtimeLayer.ts";
import { SourceLocationRegistry } from "./SourceLocationRegistry.ts";
import {
  SourceLocationRestoreService,
  make as makeRestoreService,
} from "./SourceLocationRestoreService.ts";
import { SourceLocationStore, layer as sourceLocationStoreLayer } from "./SourceLocationStore.ts";
import { SourceRecordingService } from "./SourceRecordingService.ts";

const makeLayer = () => {
  const git = GitVcsDriver.layer;
  const checkpoints = CheckpointStore.layer.pipe(
    Layer.provide(VcsDriverRegistry.layer.pipe(Layer.provide(VcsProcess.layer))),
  );
  const env = Layer.succeed(ServerEnvironmentIdentity, {
    getEnvironmentId: Effect.succeed(EnvironmentId.make("env:ownership-test")),
  });
  const recording = SourceRecordingLive.pipe(Layer.provide(env));
  const restore = Layer.effect(
    SourceLocationRestoreService,
    makeRestoreService({
      processCwds: Effect.succeed({ available: true, cwds: [], reason: null }),
    }),
  ).pipe(
    Layer.provide(
      Layer.mergeAll(
        recording,
        sourceLocationStoreLayer,
        conversationLocationStoreLayer,
        git,
        checkpoints,
        ProcessRunner.layer,
      ),
    ),
  );
  return Layer.mergeAll(
    recording,
    restore,
    sourceLocationStoreLayer,
    conversationLocationStoreLayer,
    git,
    SqlitePersistence.layerMemory,
  ).pipe(
    Layer.provideMerge(SqlitePersistence.layerMemory),
    Layer.provide(configLayer(process.cwd(), { prefix: "ownership-test-" })),
    Layer.provide(NodeCrypto.layer),
    Layer.provideMerge(NodeServices.layer),
  );
};

const insertProjectionThread = (input: {
  readonly threadId: ThreadId;
  readonly parentThreadId?: ThreadId | null;
  readonly workspaceRoot?: string;
}) =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const now = "2026-12-14T18:00:00.000Z";
    const payload = JSON.stringify({
      id: input.threadId,
      workspaceRoot: input.workspaceRoot ?? "/tmp/neutral-scratch",
      worktreePath: null,
      lineage: {
        rootThreadId: input.parentThreadId ?? input.threadId,
        parentThreadId: input.parentThreadId ?? null,
        relationshipToParent: input.parentThreadId ? "subagent" : null,
      },
    });
    yield* sql`
      INSERT INTO orchestration_v2_projection_threads (
        thread_id, project_id, title, default_provider, provider_instance_id,
        runtime_mode, interaction_mode, active_provider_thread_id,
        created_at, updated_at, archived_at, deleted_at, payload_json
      ) VALUES (
        ${input.threadId}, NULL, 'Test thread', 'codex', 'codex',
        'auto', 'default', NULL,
        ${now}, ${now}, NULL, NULL, ${payload}
      )
    `;
  });

const initGitRepoWithWorktree = Effect.fn("SourceLocationOwnership.test.initGitRepo")(function* (
  label: string,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const git = yield* GitVcsDriver.GitVcsDriver;
  const root = yield* fs.makeTempDirectoryScoped({ prefix: `ownership-${label}-` });
  const repo = path.join(root, "repo");
  const worktree = path.join(root, "prepared-wt");
  yield* fs.makeDirectory(repo, { recursive: true });
  const runGit = (cwd: string, args: ReadonlyArray<string>) =>
    git.execute({ operation: "test.git", cwd, args });
  yield* runGit(repo, ["init", "-b", "main"]);
  yield* runGit(repo, ["config", "user.name", "Test"]);
  yield* runGit(repo, ["config", "user.email", "test@example.com"]);
  yield* runGit(repo, ["config", "commit.gpgsign", "false"]);
  yield* fs.writeFileString(path.join(repo, "file.txt"), "initial\n");
  yield* runGit(repo, ["add", "file.txt"]);
  yield* runGit(repo, ["commit", "-m", "initial"]);
  yield* runGit(repo, ["worktree", "add", "-b", `wt-${label}`, worktree, "HEAD"]);
  return {
    repo: yield* fs.realPath(repo),
    worktree: yield* fs.realPath(worktree),
  };
});

// Catches prepared worktree baselines staying on the parent after child creation, which blocked
// child restore as "shared", blocked child release, and dropped referenceRepository on inherited refs.
it.effect(
  "atomically assigns initial prepared baseline to the child, enables restore/release, and preserves referenceRepository",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const recording = yield* SourceRecordingService;
        const registry = yield* SourceLocationRegistry;
        const sourceStore = yield* SourceLocationStore;
        const conversationStore = yield* ConversationLocationStore;
        const restore = yield* SourceLocationRestoreService;
        const parentThreadId = ThreadId.make("thread:parent-atomic");
        const childThreadId = ThreadId.make("thread:child-atomic");
        const inheritedChildId = ThreadId.make("thread:child-inherited");
        const { repo, worktree } = yield* initGitRepoWithWorktree("atomic");

        yield* insertProjectionThread({ threadId: parentThreadId });
        yield* insertProjectionThread({ threadId: childThreadId, parentThreadId });
        yield* insertProjectionThread({ threadId: inheritedChildId, parentThreadId });

        // Preparation records the initial pre-setup baseline under parentThreadId before child exists.
        const baseline = yield* recording.prepare({
          threadId: parentThreadId,
          runId: null,
          cwd: worktree,
          baselineKey: "delegate-workspace:node:atomic",
        });
        const location = yield* registry.adopt({ cwd: worktree, mode: "working" });
        assert.strictEqual(baseline.threadId, parentThreadId);

        // Child creation atomically transfers the initial baseline from parent to child.
        yield* inheritConversationLocations(
          conversationStore,
          sourceStore,
          {
            preparedWorkspace: {
              location,
              executionCwd: worktree,
              projectId: null,
              baselineId: baseline.id,
              worktreePath: worktree,
              branch: "wt-atomic",
            },
          },
          childThreadId,
          "2026-12-14T18:01:00.000Z",
          "/tmp/child-scratch",
          parentThreadId,
        );

        const transferred = yield* sourceStore.baseline(baseline.id);
        assert.isNotNull(transferred);
        assert.strictEqual(transferred!.threadId, childThreadId);
        assert.deepStrictEqual(
          (yield* sourceStore.forThread(parentThreadId)).map((entry) => entry.location.id),
          [],
        );
        assert.deepStrictEqual(
          (yield* sourceStore.forThread(childThreadId)).map((entry) => entry.location.id),
          [location.id],
        );

        // Restore is writable (not falsely "shared" with parent) and exposes the initial baseline.
        const preview = yield* restore.read({ threadId: childThreadId, locationId: location.id });
        assert.strictEqual(preview.availability, "writable");
        assert.isTrue(preview.targets.some((target) => target.id === `baseline:${baseline.id}`));

        // Child release sees exclusive ownership and can claim release cleanly.
        const releasable = yield* sourceStore.releasableForThread(childThreadId);
        assert.deepStrictEqual(
          releasable.map((entry) => entry.id),
          [location.id],
        );
        yield* sourceStore.beginRelease(location.id, childThreadId);

        // Inheriting a reference location preserves referenceRepository on the child attachment.
        const refLocation = yield* registry.adopt({ cwd: repo, mode: "reference" });
        const refRepo: RepositoryIdentity = {
          canonicalKey: "example.test/team/repo",
          displayName: "team/repo",
          locator: {
            source: "git-remote",
            remoteName: "origin",
            remoteUrl: "https://example.test/team/repo.git",
          },
        };
        const parentRefAttachmentId = CommandId.make("cmd:parent-ref");
        yield* conversationStore.publish({
          attachments: [
            {
              id: parentRefAttachmentId,
              threadId: parentThreadId,
              locationId: refLocation.id,
              role: "reference",
              projectId: null,
              referenceRepository: refRepo,
              baselineId: null,
              worktreePath: null,
              attachedAt: "2026-12-14T18:02:00.000Z",
              detachedAt: null,
            },
          ],
          snapshot: {
            threadId: parentThreadId,
            revision: 1,
            createdAt: "2026-12-14T18:02:00.000Z",
            executionCwd: "/tmp/parent-scratch",
            locations: [
              {
                attachmentId: parentRefAttachmentId,
                location: refLocation,
                role: "reference",
                baselineId: null,
                instructions: [],
              },
            ],
          },
        });
        yield* inheritConversationLocations(
          conversationStore,
          sourceStore,
          { threadId: parentThreadId, revision: 1 },
          inheritedChildId,
          "2026-12-14T18:03:00.000Z",
          "/tmp/inherited-scratch",
          parentThreadId,
        );
        const childAttachments = yield* conversationStore.attachments(inheritedChildId);
        assert.lengthOf(childAttachments, 1);
        assert.deepStrictEqual(childAttachments[0]!.referenceRepository, refRepo);
      }),
    ).pipe(Effect.provide(makeLayer())),
);

// Catches persisted pre-fix prepared:* baselines blocking restore/release or being lost when the
// parent is purged, while failing closed for unproven owners and preserving real sharing blocks.
it.effect(
  "reconciles proven legacy prepared baselines, fails closed on unknown provenance, and keeps real sharing blocks",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const recording = yield* SourceRecordingService;
        const registry = yield* SourceLocationRegistry;
        const sourceStore = yield* SourceLocationStore;
        const conversationStore = yield* ConversationLocationStore;
        const restore = yield* SourceLocationRestoreService;

        const insertLegacyPreparedAttachment = (
          childThreadId: ThreadId,
          location: SourceLocation,
          baselineId: string,
        ) =>
          conversationStore.publish({
            attachments: [
              {
                id: CommandId.make(`prepared:${childThreadId}:${location.id}`),
                threadId: childThreadId,
                locationId: location.id,
                role: "working",
                projectId: null,
                baselineId,
                worktreePath: location.cwd,
                attachedAt: "2026-12-14T18:00:00.000Z",
                detachedAt: null,
              },
            ],
            snapshot: {
              threadId: childThreadId,
              revision: 1,
              createdAt: "2026-12-14T18:00:00.000Z",
              executionCwd: "/tmp/legacy-scratch",
              locations: [
                {
                  attachmentId: CommandId.make(`prepared:${childThreadId}:${location.id}`),
                  location,
                  role: "working",
                  baselineId,
                  instructions: [],
                },
              ],
            },
          });

        // 1. Proven via subagents row (parent still exists): restore & release succeed, and purging parent keeps child's baseline.
        const parentA = ThreadId.make("thread:legacy-parent-a");
        const childA = ThreadId.make("thread:legacy-child-a");
        const { worktree: wtA } = yield* initGitRepoWithWorktree("legacy-a");
        yield* insertProjectionThread({ threadId: parentA });
        yield* insertProjectionThread({ threadId: childA, parentThreadId: null });
        yield* sql`
          INSERT INTO orchestration_v2_projection_subagents (
            subagent_id, thread_id, run_id, parent_node_id, provider, provider_thread_id,
            child_thread_id, origin, status, started_at, completed_at, updated_at, payload_json
          ) VALUES (
            'node:sub-a', ${parentA}, NULL, 'node:parent', 'codex', NULL,
            ${childA}, 'app_owned', 'completed', NULL, NULL, '2026-12-14T18:00:00.000Z', '{}'
          )
        `;
        const baselineA = yield* recording.prepare({
          threadId: parentA,
          runId: null,
          cwd: wtA,
          baselineKey: "delegate-workspace:legacy-a",
        });
        const locA = yield* registry.adopt({ cwd: wtA, mode: "working" });
        yield* insertLegacyPreparedAttachment(childA, locA, baselineA.id);

        // Purging parentA first reconciles childA's baseline out of parentA instead of deleting it.
        assert.deepStrictEqual(yield* sourceStore.releasableForThread(parentA), []);
        yield* sourceStore.forgetThread(parentA, []);
        assert.strictEqual((yield* sourceStore.baseline(baselineA.id))?.threadId, childA);
        const previewA = yield* restore.read({ threadId: childA, locationId: locA.id });
        assert.strictEqual(previewA.availability, "writable");
        assert.deepStrictEqual(
          (yield* sourceStore.releasableForThread(childA)).map((entry) => entry.id),
          [locA.id],
        );

        // 2. Proven via child's lineage.parentThreadId when subagents row is gone (parent already purged).
        const purgedParentB = ThreadId.make("thread:legacy-purged-parent-b");
        const childB = ThreadId.make("thread:legacy-child-b");
        const { worktree: wtB } = yield* initGitRepoWithWorktree("legacy-b");
        yield* insertProjectionThread({ threadId: childB, parentThreadId: purgedParentB });
        const baselineB = yield* recording.prepare({
          threadId: purgedParentB,
          runId: null,
          cwd: wtB,
          baselineKey: "delegate-workspace:legacy-b",
        });
        const locB = yield* registry.adopt({ cwd: wtB, mode: "working" });
        yield* insertLegacyPreparedAttachment(childB, locB, baselineB.id);

        const previewB = yield* restore.read({ threadId: childB, locationId: locB.id });
        assert.strictEqual(previewB.availability, "writable");
        assert.strictEqual((yield* sourceStore.baseline(baselineB.id))?.threadId, childB);

        // 3. Unknown provenance (no subagent link and no matching lineage.parentThreadId): MUST FAIL CLOSED.
        const unrelated = ThreadId.make("thread:legacy-unrelated");
        const childC = ThreadId.make("thread:legacy-child-c");
        const { worktree: wtC } = yield* initGitRepoWithWorktree("legacy-c");
        yield* insertProjectionThread({ threadId: unrelated });
        yield* insertProjectionThread({ threadId: childC, parentThreadId: null });
        const baselineC = yield* recording.prepare({
          threadId: unrelated,
          runId: null,
          cwd: wtC,
          baselineKey: "delegate-workspace:legacy-c",
        });
        const locC = yield* registry.adopt({ cwd: wtC, mode: "working" });
        yield* insertLegacyPreparedAttachment(childC, locC, baselineC.id);

        assert.strictEqual(
          yield* sourceStore.reconcilePreparedBaselines({ locationId: locC.id }),
          0,
        );
        assert.strictEqual((yield* sourceStore.baseline(baselineC.id))?.threadId, unrelated);
        const previewC = yield* restore.read({ threadId: childC, locationId: locC.id });
        assert.strictEqual(previewC.availability, "shared");
        assert.deepStrictEqual(yield* sourceStore.releasableForThread(childC), []);

        // 4. Real sharing with another thread still blocks restore and release even after reconciliation.
        const coOwner = ThreadId.make("thread:legacy-co-owner");
        yield* insertProjectionThread({ threadId: coOwner });
        yield* recording.prepare({
          threadId: coOwner,
          runId: null,
          cwd: wtA,
          baselineKey: "other-thread-baseline",
        });
        const sharedPreviewA = yield* restore.read({ threadId: childA, locationId: locA.id });
        assert.strictEqual(sharedPreviewA.availability, "shared");
        assert.deepStrictEqual(yield* sourceStore.releasableForThread(childA), []);
      }),
    ).pipe(Effect.provide(makeLayer())),
);
