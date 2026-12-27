// @effect-diagnostics nodeBuiltinImport:off - Builds a real folder with links and an ignore file.
import { execFileSync } from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { afterAll, expect, it } from "@effect/vitest";
import {
  AuthOrchestrationOperateScope,
  EnvironmentAuthorizationError,
  ThreadId,
} from "@seszat/contracts";
import { Effect, Layer } from "effect";
import { AssetSigner } from "../assets/AssetSigner.ts";
import { ServerConfig } from "../config.ts";
import { ConversationLocationService } from "../conversationLocations/ConversationLocationService.ts";
import { ProjectionStoreV2 } from "../orchestration-v2/ProjectionStore.ts";
import { RuntimePolicyV2 } from "../orchestration-v2/RuntimePolicy.ts";
import { ProviderInstanceRegistry } from "../provider/ProviderInstanceRegistry.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import * as KnownWorkspaces from "../workspace/KnownWorkspaces.ts";
import * as WorkspaceEntries from "../workspace/WorkspaceEntries.ts";
import * as WorkspaceFileSystem from "../workspace/WorkspaceFileSystem.ts";
import * as WorkspacePaths from "../workspace/WorkspacePaths.ts";
import { ConversationChangesService } from "./ConversationChangesService.ts";
import { ReviewService } from "./ReviewService.ts";
import { makeThreadReader } from "./ThreadResources.ts";

const threadId = ThreadId.make("conversation");
const base = NodeFS.realpathSync(
  NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "thread-search-")),
);
const cwd = NodePath.join(base, "work");
const shared = NodePath.join(base, "shared");
// Neither folder exists any more. The thread worked only in the first one.
const expired = NodePath.join(base, "expired");
const unrelated = NodePath.join(base, "unrelated");
const write = (file: string) => {
  NodeFS.mkdirSync(NodePath.dirname(file), { recursive: true });
  NodeFS.writeFileSync(file, "x");
};
for (const name of ["src/note.ts", "secret/note.key", "build/note.js"])
  write(NodePath.join(cwd, name));
write(NodePath.join(shared, "note-shared.ts"));
NodeFS.writeFileSync(NodePath.join(cwd, ".gitignore"), "build/\n");
NodeFS.symlinkSync(NodePath.join(shared, "note-shared.ts"), NodePath.join(cwd, "note-link.ts"));
NodeFS.symlinkSync(NodePath.join(cwd, "secret/note.key"), NodePath.join(cwd, "note-alias.ts"));
execFileSync("git", ["init", "-q"], { cwd });

const instance = {
  enabled: true,
  snapshot: { getSnapshot: Effect.succeed({ enabled: true, installed: true }) },
  // The agent may read a second folder, and has a rule against one path in its own.
  threadReadScope: () =>
    Effect.succeed({
      roots: "workspace",
      refused: { matches: (file: string) => file.includes("/secret/"), rules: ["secret"] },
    }),
};
const lookups = Layer.mergeAll(
  Layer.mock(ProjectionStoreV2)({
    getThreadReadContext: () =>
      Effect.succeed({ thread: { modelSelection: { instanceId: "codex" } } } as never),
  }),
  Layer.mock(ProviderInstanceRegistry)({ getInstance: () => Effect.succeed(instance as never) }),
  Layer.mock(RuntimePolicyV2)({
    resolve: () => Effect.succeed({ cwd, workspace: { extraRoots: [shared] } } as never),
  }),
  Layer.mock(ConversationChangesService)({
    read: (_, allowLocal) =>
      Effect.filter([expired, unrelated], (folder) => allowLocal!(folder)).pipe(
        Effect.map(
          (folders) =>
            ({
              repositories: folders.map((folder) => ({
                name: "work",
                locations: [
                  {
                    threadId,
                    locationId: folder,
                    origin: "conversation",
                    kind: "git-worktree",
                    availability: "retained",
                    cwd: folder,
                    ranges: [{ id: "range", title: "Commits since main" }],
                  },
                ],
              })),
            }) as never,
        ),
      ),
  }),
  Layer.mock(ConversationLocationService)({
    read: () =>
      Effect.succeed({
        attachments: [
          { attachment: { role: "working", detachedAt: "2026-12-26" }, location: { cwd: expired } },
        ],
      } as never),
  }),
  Layer.mock(ReviewService)({}),
  Layer.mock(AssetSigner)({} as never),
);
const paths = WorkspacePaths.layer;
const entries = WorkspaceEntries.layer.pipe(Layer.provide(paths), Layer.provide(VcsProcess.layer));
const files = WorkspaceFileSystem.layer.pipe(
  Layer.provide([paths, entries, Layer.mock(KnownWorkspaces.KnownWorkspaces)({})]),
);
const layer = Layer.mergeAll(lookups, entries, files).pipe(
  Layer.provideMerge(ServerConfig.layerTest(cwd, NodePath.join(base, "server"))),
  Layer.provideMerge(NodeServices.layer),
);

// A name is information too: search must not list what reading by path refuses, or anything
// another folder, the ignore rules or another person's thread keep out.
it.effect("search names only files of this folder that the thread can read", () =>
  Effect.gen(function* () {
    const read = yield* makeThreadReader;
    const search = (query: string) => read({ threadId, kind: "search", query }, Effect.void);
    const found = yield* search("note");
    // Matching is loose, so the ignore file itself may follow.
    expect(found.kind === "search" && found.files.filter((file) => file !== ".gitignore")).toEqual([
      "src/note.ts",
    ]);
    // The second folder stays readable by path, so only search leaves it out.
    expect(
      yield* read({ threadId, kind: "file", path: "note-link.ts" }, Effect.void),
    ).toMatchObject({ kind: "file" });
    expect(yield* search("../shared/note")).toMatchObject({ files: [] });

    const denied = new EnvironmentAuthorizationError({
      message: "Another person's thread.",
      requiredScope: AuthOrchestrationOperateScope,
    });
    expect(
      yield* Effect.isFailure(
        read({ threadId, kind: "search", query: "note" }, Effect.fail(denied)),
      ),
    ).toBe(true);

    const list = (directoryPath: string) =>
      read({ threadId, kind: "list", directoryPath }, Effect.void);
    const root = yield* list("");
    expect(root.kind).toBe("list");
    if (root.kind === "list") {
      expect(root.entries.map((entry) => entry.path)).toContain("src");
      expect(root.entries.map((entry) => entry.path)).not.toContain("secret");
      expect(root.entries.map((entry) => entry.path)).not.toContain("note-link.ts");
      expect(root.entries.map((entry) => entry.path)).not.toContain("note-alias.ts");
    }
    expect(yield* list("src")).toMatchObject({
      kind: "list",
      entries: [{ path: "src/note.ts", kind: "file" }],
    });
    expect(yield* list("secret")).toEqual({ kind: "unavailable", reason: "missing" });
    expect(yield* list("../shared")).toEqual({ kind: "unavailable", reason: "missing" });
    expect(
      yield* Effect.isFailure(
        read({ threadId, kind: "list", directoryPath: "" }, Effect.fail(denied)),
      ),
    ).toBe(true);
  }).pipe(Effect.provide(layer)),
);

it.effect("keeps the commits of an expired work folder readable until another takes its path", () =>
  Effect.gen(function* () {
    const read = yield* makeThreadReader;
    const ranges = read({ threadId, kind: "changes" }, Effect.void).pipe(
      Effect.map((result) =>
        result.kind === "changes"
          ? result.sources.filter((source) => source.rangeId).map((source) => source.cwd)
          : result,
      ),
    );
    expect(yield* ranges).toEqual([expired]);
    NodeFS.mkdirSync(expired);
    expect(yield* ranges).toEqual([]);
  }).pipe(Effect.provide(layer)),
);

afterAll(() => NodeFS.rmSync(base, { recursive: true, force: true }));
