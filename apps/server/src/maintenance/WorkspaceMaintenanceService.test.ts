import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { ThreadId } from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";

import * as ServerConfig from "../config.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProcessRunner from "../processRunner.ts";
import { SourceRecordingService } from "../sourceRecording/SourceRecordingService.ts";
import { GitVcsDriver } from "../vcs/GitVcsDriver.ts";
import * as WorkspaceMaintenanceService from "./WorkspaceMaintenanceService.ts";

it.effect(
  "deduplicates worktree discovery, skips fingerprinting active/in-use worktrees, and queries retained owners narrowly",
  () =>
    // Catches: repeated git worktree list per worktree, expensive ls-files/merge-base on active worktrees, or LIKE escaping bugs in cleanupOwnedWorkspace.
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const sql = yield* SqlClient.SqlClient;
        const root = yield* fs.makeTempDirectoryScoped({ prefix: "ws-maint-test-" });
        const repoRoot = path.join(root, "repo");
        const wtActive = path.join(root, "wt_active");
        const wtInUse = path.join(root, "wt_inuse");
        const wtLikeTarget = path.join(root, "wt_100%foo");
        for (const dir of [repoRoot, wtActive, wtInUse]) {
          yield* fs.makeDirectory(path.join(dir, ".git"), { recursive: true });
        }
        yield* fs.makeDirectory(wtLikeTarget, { recursive: true });

        const nowIso = "2026-11-15T12:00:00.000Z";
        const nowMs = Date.parse(nowIso);
        yield* sql`INSERT INTO projection_projects (project_id, title, workspace_root, scripts_json, created_at, updated_at) VALUES ('p-1', 'Repo', ${repoRoot}, '[]', ${nowIso}, ${nowIso})`;
        yield* sql`
          INSERT INTO orchestration_v2_projection_threads
            (thread_id, project_id, title, default_provider, runtime_mode, interaction_mode, created_at, updated_at, payload_json)
          VALUES ('t-active', 'p-1', 'Active', 'codex', 'full-access', 'default', ${nowIso}, ${nowIso}, ${JSON.stringify({ workspaceRoot: wtActive, branch: "feat/a" })})
        `;
        yield* sql`
          INSERT INTO orchestration_v2_projection_runs
            (run_id, thread_id, ordinal, provider, status, requested_at, payload_json)
          VALUES ('r-1', 't-active', 1, 'codex', 'running', ${nowIso}, '{}')
        `;
        yield* sql`
          INSERT INTO orchestration_v2_projection_threads
            (thread_id, project_id, title, default_provider, runtime_mode, interaction_mode, created_at, updated_at, payload_json)
          VALUES ('t-other-sub', 'p-1', 'Other', 'codex', 'full-access', 'default', ${nowIso}, ${nowIso}, ${JSON.stringify({ workspaceRoot: path.join(wtLikeTarget, "nested"), branch: "feat/sub" })})
        `;

        const porcelain = [
          `worktree ${repoRoot}`,
          "HEAD 1111111111111111111111111111111111111111",
          "branch refs/heads/main",
          "",
          `worktree ${wtActive}`,
          "HEAD 2222222222222222222222222222222222222222",
          "branch refs/heads/feat/a",
          "",
          `worktree ${wtInUse}`,
          "HEAD 3333333333333333333333333333333333333333",
          "branch refs/heads/feat/b",
          "",
        ].join("\0");

        let listWorktreesCalls = 0;
        let lsFilesCalls = 0;
        let resolveRemoteCalls = 0;

        const gitLayer = Layer.mock(GitVcsDriver)({
          execute: (input) => {
            if (input.args[0] === "worktree" && input.args[1] === "list") {
              listWorktreesCalls += 1;
              return Effect.succeed({
                code: 0,
                exitCode: 0,
                stdout: porcelain,
                stderr: "",
                stdoutTruncated: false,
                stderrTruncated: false,
              } as never);
            }
            if (input.args[0] === "ls-files") {
              lsFilesCalls += 1;
            }
            return Effect.succeed({
              code: 0,
              exitCode: 0,
              stdout: "",
              stderr: "",
              stdoutTruncated: false,
              stderrTruncated: false,
            } as never);
          },
          resolvePrimaryRemoteName: () => {
            resolveRemoteCalls += 1;
            return Effect.succeed("origin");
          },
          resolveDefaultBranchName: () => Effect.succeed("main"),
        });

        const service = yield* WorkspaceMaintenanceService.make({
          homeDir: root,
          nowMs: Effect.succeed(nowMs),
          processCwds: Effect.succeed({ available: true, cwds: [wtInUse], reason: null }),
        }).pipe(
          Effect.provide(
            Layer.mergeAll(
              ServerConfig.ServerConfig.layerTest(root, root),
              gitLayer,
              Layer.mock(SourceRecordingService)({ beforeRemove: () => Effect.void }),
              Layer.mock(ProcessRunner.ProcessRunner)({}),
            ),
          ),
        );

        const report = yield* service.run({ apply: false });
        expect(report.status).toBe("completed");
        expect(listWorktreesCalls).toBe(1);
        expect(lsFilesCalls).toBe(0);
        expect(resolveRemoteCalls).toBe(0);
        expect(report.entries.map((entry) => [entry.path, entry.status, entry.reason])).toEqual([
          [wtActive, "protected", "An owning Seszat thread is active."],
          [wtInUse, "protected", "A running process references a path inside this workspace."],
        ]);

        // Narrow SQL owner check finds a retained thread owning a subdirectory even with '_' and '%' in the path.
        const retained = yield* service.cleanupOwnedWorkspace({
          workspacePath: wtLikeTarget,
          repositoryRoot: repoRoot,
          branch: "feat/like",
          ownerThreadId: ThreadId.make("t-deleted"),
        });
        expect(retained.status).toBe("retained");
        expect(retained.reason).toContain("t-other-sub");
      }),
    ).pipe(Effect.provide(Layer.mergeAll(NodeServices.layer, SqlitePersistence.layerMemory))),
);
