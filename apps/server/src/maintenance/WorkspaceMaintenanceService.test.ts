import { execFileSync } from "node:child_process";
import { link } from "node:fs/promises";
import * as NodeNet from "node:net";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { DEFAULT_SERVER_SETTINGS, ThreadId } from "@seszat/contracts";
import * as HostProcess from "@seszat/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";

import * as ServerConfig from "../config.ts";
import {
  managedDirectoryIdentity,
  managedStoreRoot,
  managedViewRef,
  managedViewRoot,
} from "../conversationLocations/ManagedReferencePaths.ts";
import { MANAGED_REFERENCE_MARKER } from "../workspace/ForgePathAccess.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProcessRunner from "../processRunner.ts";
import { SourceRecordingService } from "../sourceRecording/SourceRecordingService.ts";
import { GitVcsDriver, layer as GitVcsDriverLayer } from "../vcs/GitVcsDriver.ts";
import { withTerminalLease, withTurnStartReservation } from "../workspace/workspaceLease.ts";
import { ensureThreadTempDir, threadTempKey, threadTempRoot } from "../workspace/threadTempDir.ts";
import { managedStoragePreview, make as makeReservations } from "./WorkspaceStorageReservations.ts";
import * as ThreadTempRetention from "./ThreadTempRetention.ts";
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

const managedSweep = (trigger: "pressure" | "budget") =>
  // Catches: background cleanup deleting an ignored .env, an unreachable detached commit,
  // a retained thread's checkpoint ref, a live attachment or personal and recent scratch data.
  Effect.scoped(
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const sql = yield* SqlClient.SqlClient;
      const root = yield* fs.realPath(
        yield* fs.makeTempDirectoryScoped({ prefix: "ws-maint-managed-" }),
      );
      const git = (cwd: string, ...args: Array<string>) =>
        execFileSync(
          "git",
          ["-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false", ...args],
          {
            cwd,
            encoding: "utf8",
          },
        );
      const repo = path.join(root, "repo");
      const wt = (name: string) => path.join(root, "worktrees", "repo", name);
      yield* fs.makeDirectory(repo, { recursive: true });
      git(repo, "init", "-q", "-b", "main");
      yield* fs.writeFileString(
        path.join(repo, ".gitignore"),
        ".env\nnode_modules/\n/dist/\n/upstream/\n/.t3/\n/.seszat/\n",
      );
      git(repo, "add", ".");
      git(repo, "commit", "-qm", "init");
      git(repo, "worktree", "add", "-q", "-b", "feat/env", wt("env"));
      yield* fs.writeFileString(path.join(wt("env"), ".env"), "KEEP=personal\n");
      for (const dir of [".t3", ".seszat", "node_modules"]) {
        yield* fs.makeDirectory(path.join(wt("env"), dir));
        yield* fs.writeFileString(path.join(wt("env"), dir, "setup-done"), "");
      }
      git(repo, "worktree", "add", "-q", "--detach", wt("detached"));
      git(wt("detached"), "commit", "-q", "--allow-empty", "-m", "only here");
      git(repo, "worktree", "add", "-q", "-b", "feat/idle", wt("idle"));
      for (const name of ["old", "new"]) {
        git(repo, "worktree", "add", "-q", "-b", `feat/${name}`, wt(name));
        git(wt(name), "commit", "-q", "--allow-empty", "-m", name);
      }
      // The marker is source in this checkout, so its dependencies have to stay too.
      yield* fs.makeDirectory(path.join(wt("new"), ".t3"));
      yield* fs.writeFileString(path.join(wt("new"), ".t3", "setup-done"), "tracked");
      git(wt("new"), "add", "-f", ".t3/setup-done");
      git(wt("new"), "commit", "-qm", "keep tracked setup marker");
      yield* fs.makeDirectory(path.join(wt("new"), "node_modules"));
      yield* fs.writeFileString(path.join(wt("new"), "node_modules", "keep"), "keep");
      // A tagged download folder is recreated on demand, so it must not keep an expired worktree.
      yield* fs.makeDirectory(path.join(wt("old"), "upstream"));
      yield* fs.writeFileString(
        path.join(wt("old"), "upstream", "CACHEDIR.TAG"),
        "Signature: 8a477f597d28d172789f06886806bc55\n",
      );
      const checkpointRef = "refs/t3/orchestration-v2/checkpoints/t-old/1";
      git(repo, "update-ref", checkpointRef, "feat/old");
      const scratch = (name: string) => path.join(root, "scratch", name);
      for (const name of ["user", "child", "unowned"]) {
        yield* fs.makeDirectory(path.join(scratch(name), "node_modules"), { recursive: true });
        yield* fs.writeFileString(
          path.join(scratch(name), "node_modules", ".modules.yaml"),
          "{}\n",
        );
        yield* fs.writeFileString(path.join(scratch(name), "notes.txt"), "personal\n");
      }

      for (const name of ["settled", "pinned", "personal-pin", "idle"]) {
        if (name !== "idle") git(repo, "worktree", "add", "-q", "-b", `feat/${name}`, wt(name));
        for (const dir of ["node_modules", "dist"]) {
          yield* fs.makeDirectory(path.join(wt(name), dir));
          yield* fs.writeFileString(path.join(wt(name), dir, "output"), "data");
        }
      }
      // Every file on disk is four days old from the sweep's point of view.
      const nowMs = Date.now() + 4 * 86_400_000;
      const ago = (hours: number) => new Date(nowMs - hours * 3_600_000).toISOString();
      const thread = (id: string, payload: object, at: string, deletedAt: string | null = null) =>
        sql`INSERT INTO orchestration_v2_projection_threads
          (thread_id, project_id, title, default_provider, runtime_mode, interaction_mode, created_at, updated_at, deleted_at, payload_json)
          VALUES (${id}, NULL, ${id}, 'codex', 'full-access', 'default', ${at}, ${at}, ${deletedAt}, ${JSON.stringify(payload)})`;
      yield* thread("t-settled", { workspaceRoot: wt("settled"), settledAt: ago(3) }, ago(3));
      yield* thread(
        "t-pinned",
        { workspaceRoot: wt("pinned"), settledAt: ago(80), pinnedAt: ago(80) },
        ago(80),
      );
      yield* thread(
        "t-personal",
        {
          workspaceRoot: wt("personal-pin"),
          settledAt: ago(80),
          personalStates: { guest: { pinnedAt: ago(80) } },
        },
        ago(80),
      );
      yield* thread("t-env", { workspaceRoot: wt("env"), branch: "feat/env" }, ago(200), ago(120));
      yield* thread("t-det", { workspaceRoot: wt("detached") }, ago(200), ago(120));
      yield* thread("t-old", { workspaceRoot: wt("old"), branch: "feat/old" }, ago(72));
      yield* thread("t-new", { workspaceRoot: wt("new"), branch: "feat/new" }, ago(48));
      yield* thread("t-live", { workspaceRoot: path.join(root, "elsewhere") }, ago(240));
      yield* sql`INSERT INTO orchestration_v2_projection_runs (run_id, thread_id, ordinal, provider, status, requested_at, payload_json)
        VALUES ('r-live', 't-live', 1, 'codex', 'running', ${ago(240)}, '{}')`;
      yield* sql`INSERT INTO source_locations (location_id, environment_id, cwd, payload_json, health_json)
        VALUES ('l-idle', 'local', ${wt("idle")}, '{}', '{}')`;
      yield* sql`INSERT INTO conversation_location_attachments (attachment_id, thread_id, location_id, payload_json)
        VALUES ('a-idle', 't-live', 'l-idle', ${JSON.stringify({ role: "working", attachedAt: ago(240) })})`;
      yield* sql`INSERT INTO orchestration_v2_projection_checkpoints
        (checkpoint_id, thread_id, scope_id, node_id, ordinal_within_scope, status, captured_at, payload_json)
        VALUES ('c-old', 't-old', 's', 'n', 1, 'ready', ${ago(72)}, ${JSON.stringify({ ref: checkpointRef })})`;
      yield* thread("t-user", { workspaceRoot: scratch("user"), settledAt: ago(72) }, ago(72));
      yield* thread(
        "t-child",
        {
          workspaceRoot: scratch("child"),
          settledAt: ago(30),
          lineage: { parentThreadId: "t-user" },
        },
        ago(30),
      );

      // 90% at both sweep starts, then 80% after nothing and 70% after the first removal.
      const usage = trigger === "pressure" ? [0.9, 0.9, 0.8, 0.7] : [];
      const service = yield* WorkspaceMaintenanceService.make({
        homeDir: root,
        nowMs: Effect.succeed(nowMs),
        processCwds: Effect.succeed({ available: true, cwds: [], reason: null }),
        disk: Effect.sync(() => ({ freeBytes: 0, totalBytes: 1, used: usage.shift() ?? 0.7 })),
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            GitVcsDriverLayer,
            Layer.mock(SourceRecordingService)({ beforeRemove: () => Effect.void }),
            Layer.mock(ProcessRunner.ProcessRunner)({}),
          ).pipe(Layer.provideMerge(ServerConfig.ServerConfig.layerTest(root, root))),
        ),
      );

      const sweep = { apply: true, managedOnly: true, retention: { buildHours: 2 } };
      if (trigger === "budget") {
        const source = path.join(wt("settled"), "node_modules", "output");
        yield* Effect.promise(() => link(source, path.join(wt("settled"), "dist", "alias")));
        const reservations = yield* makeReservations().pipe(
          Effect.provide(ServerConfig.ServerConfig.layerTest(root, root)),
        );
        const preview = yield* managedStoragePreview(service, reservations, {
          ...DEFAULT_SERVER_SETTINGS.storageCleanup,
          managedRetention: sweep.retention,
        });
        expect(preview.expiredBuildBytes).toBeGreaterThanOrEqual(8);
        expect(
          preview.largest.find((entry) => entry.threadId === "t-settled")?.reclaimableBytes,
        ).toBeNull();
        expect(
          preview.removals?.find((entry) => entry.threads[0]?.threadId === "t-settled"),
        ).toMatchObject({ kind: "generated", path: wt("settled"), bytesComplete: true });
        // Its .env stays ignored after the trim, so the applied sweep below keeps the checkout.
        expect(preview.removals?.find((entry) => entry.path === wt("env"))?.kind).toBe("generated");
        expect(yield* fs.exists(source)).toBe(true);
      }
      yield* service.run(sweep);
      if (trigger === "budget") {
        const saved = yield* service.run({ ...sweep, apply: false });
        expect(saved.entries.find((entry) => entry.path === wt("old"))?.status).toBe("retained");
        expect(saved.idleLogicalBytes).toBeGreaterThan(0);
        const preview = yield* service.run({ ...sweep, apply: false, budgetGiB: 0 });
        expect(preview.entries.find((entry) => entry.path === wt("old"))?.status).toBe("eligible");
        expect(preview.entries.find((entry) => entry.path === wt("personal-pin"))?.status).toBe(
          "protected",
        );
        const preparing = yield* service.run({
          ...sweep,
          apply: false,
          budgetGiB: 0,
          preparing: wt("old"),
        });
        expect(preparing.entries.find((entry) => entry.path === wt("old"))?.status).toBe(
          "protected",
        );
      }
      const report = yield* service.run({
        ...sweep,
        ...(trigger === "budget" && { budgetGiB: 0 }),
      });
      for (const name of ["pinned", "personal-pin", "idle", "settled"]) {
        expect(yield* fs.exists(path.join(wt(name), "node_modules", "output"))).toBe(true);
        expect(yield* fs.exists(path.join(wt(name), "dist", "output"))).toBe(name !== "settled");
      }
      const status = Object.fromEntries(
        report.entries.map((entry) => [
          path.relative(root, entry.path),
          `${entry.status}: ${entry.reason}`,
        ]),
      );
      expect(status).toEqual({
        "worktrees/repo/detached": "protected: A detached HEAD must be preserved before cleanup.",
        "worktrees/repo/env": "protected: The workspace still contains ignored files.",
        "worktrees/repo/personal-pin": "protected: An owning Seszat thread is pinned.",
        "worktrees/repo/pinned": "protected: An owning Seszat thread is pinned.",
        "worktrees/repo/settled":
          "retained: The workspace has not reached its inactivity threshold.",
        "worktrees/repo/idle": "protected: An owning Seszat thread is active.",
        "worktrees/repo/new":
          "retained: Generated dependencies are retained because the setup marker cannot be safely invalidated.",
        "worktrees/repo/old":
          "removed: Removed the expired registered worktree; its local branch was preserved.",
      });
      expect(git(repo, "rev-parse", "--verify", "-q", checkpointRef).trim()).toBe(
        git(repo, "rev-parse", "feat/old").trim(),
      );
      expect(yield* fs.exists(path.join(wt("new"), "node_modules", "keep"))).toBe(true);
      expect(yield* fs.exists(path.join(wt("env"), ".env"))).toBe(true);
      for (const dir of [".t3", ".seszat", "node_modules"]) {
        expect(yield* fs.exists(path.join(wt("env"), dir, "setup-done"))).toBe(false);
      }
      expect(yield* fs.exists(path.join(scratch("user"), "node_modules"))).toBe(false);
      expect(yield* fs.exists(path.join(scratch("user"), "notes.txt"))).toBe(true);
      expect(yield* fs.exists(path.join(scratch("child"), "node_modules"))).toBe(true);
      expect(yield* fs.exists(path.join(scratch("unowned"), "node_modules"))).toBe(true);
    }),
  ).pipe(
    Effect.provide(
      Layer.mergeAll(NodeServices.layer, NodeCrypto.layer, SqlitePersistence.layerMemory),
    ),
  );

it.effect.each(["pressure", "budget"] as const)(
  "managed sweep under %s keeps personal files, unreachable commits and retained checkpoints",
  managedSweep,
);

it.effect("managed sweep cleans idle worktrees when the macOS process scan exceeds 4 MiB", () =>
  // Catches: a busy Mac protecting every idle worktree, or an incomplete scan losing its protection or warning.
  Effect.scoped(
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const sql = yield* SqlClient.SqlClient;
      const runner = yield* ProcessRunner.ProcessRunner;
      const root = yield* fs.realPath(
        yield* fs.makeTempDirectoryScoped({ prefix: "ws-maint-scan-" }),
      );
      const git = (...args: Array<string>) =>
        execFileSync(
          "git",
          ["-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false", ...args],
          { cwd: repo, encoding: "utf8" },
        );
      const repo = path.join(root, "repo");
      const wt = (name: string) => path.join(root, "worktrees", "repo", name);
      yield* fs.makeDirectory(repo, { recursive: true });
      git("init", "-q", "-b", "main");
      git("commit", "-q", "--allow-empty", "-m", "init");
      const nowMs = Date.now() + 30 * 86_400_000;
      const old = new Date(nowMs - 20 * 86_400_000).toISOString();
      for (const name of ["idle", "live"]) {
        git("worktree", "add", "-q", "-b", name, wt(name));
        yield* sql`INSERT INTO orchestration_v2_projection_threads
          (thread_id, project_id, title, default_provider, runtime_mode, interaction_mode, created_at, updated_at, payload_json)
          VALUES (${name}, NULL, ${name}, 'codex', 'full-access', 'default', ${old}, ${old}, ${JSON.stringify({ workspaceRoot: wt(name), branch: name, settledAt: old })})`;
      }

      // The live path comes last, so losing any of the output would lose its protection.
      const emit = `
        const [size, last, stderr] = process.argv.slice(1);
        process.stderr.write(stderr);
        process.stdout.write(("n/" + "x".repeat(125) + "\\n").repeat(Number(size) / 128) + last + "\\n");
      `;
      let scan = { bytes: 5 * 1024 * 1024, stderr: "lsof: WARNING: output may be incomplete" };
      const service = yield* WorkspaceMaintenanceService.make({
        homeDir: root,
        nowMs: Effect.succeed(nowMs),
        disk: Effect.succeed({ freeBytes: 1, totalBytes: 2, used: 0.5 }),
      }).pipe(
        Effect.provideService(HostProcess.Platform, "darwin"),
        Effect.provide(
          Layer.mergeAll(
            GitVcsDriverLayer,
            Layer.mock(SourceRecordingService)({ beforeRemove: () => Effect.void }),
            Layer.succeed(ProcessRunner.ProcessRunner, {
              run: (input) =>
                runner.run({
                  ...input,
                  command: process.execPath,
                  args:
                    input.command === "lsof"
                      ? ["-e", emit, String(scan.bytes), `n${wt("live")}/file`, scan.stderr]
                      : [
                          "-e",
                          emit,
                          "0",
                          input.command === "/sbin/mount" ? "dev on / (apfs, local)" : "0 launchd",
                          "",
                        ],
                }),
            }),
          ).pipe(Layer.provideMerge(ServerConfig.ServerConfig.layerTest(root, root))),
        ),
      );
      const sweep = service.run({ apply: true, managedOnly: true });
      const statuses = (report: Effect.Success<typeof sweep>) =>
        Object.fromEntries(
          report.entries.map((entry) => [path.basename(entry.path), entry.status]),
        );

      for (const incomplete of [scan, { bytes: 33 * 1024 * 1024, stderr: "" }]) {
        scan = incomplete;
        const report = yield* sweep;
        expect(statuses(report)).toEqual({ idle: "protected", live: "protected" });
        expect(report.warnings).toEqual([
          expect.stringContaining("macOS process path scan was unavailable or incomplete"),
        ]);
        expect(report.entries[0]?.reason).toBe(report.warnings[0]);
      }

      scan = { bytes: 5 * 1024 * 1024, stderr: "" };
      const report = yield* sweep;
      expect(statuses(report)).toEqual({ idle: "removed", live: "protected" });
      expect(report.warnings).toEqual([]);
      expect(yield* fs.exists(wt("live"))).toBe(true);
    }),
  ).pipe(
    Effect.provide(
      Layer.mergeAll(
        ProcessRunner.layer.pipe(Layer.provideMerge(NodeServices.layer)),
        NodeCrypto.layer,
        SqlitePersistence.layerMemory,
      ),
    ),
  ),
);
it.effect("only expires a known private temp directory after a fresh owner and process check", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const sql = yield* SqlClient.SqlClient;
      const root = yield* fs.realPath(
        yield* fs.makeTempDirectoryScoped({ prefix: "ws-maint-temp-" }),
      );
      const folder = (id: string) => path.join(threadTempRoot(root, path), threadTempKey(id));
      const now = Date.now();
      const at = new Date(now - 45 * 60_000).toISOString();
      const ids = [
        "child",
        "parent",
        "pinned",
        "personal-pin",
        "terminal",
        "busy",
        "git",
        "link",
        "socket",
        "pipe",
        "open",
        "resuming",
        "unknown",
      ];
      for (const id of ids) {
        yield* fs.makeDirectory(folder(id), { recursive: true, mode: 0o700 });
        yield* fs.writeFileString(path.join(folder(id), "data"), "temp");
        const old = new Date(at);
        yield* fs.utimes(path.join(folder(id), "data"), old, old);
        yield* fs.utimes(folder(id), old, old);
        if (id === "unknown") continue;
        const payload = {
          settledAt: id === "open" ? null : at,
          ...(id === "pinned" && { pinnedAt: at }),
          personalStates: { guest: { pinnedAt: id === "personal-pin" ? at : null } },
          ...(id !== "parent" && { lineage: { parentThreadId: "parent" } }),
        };
        yield* sql`INSERT INTO orchestration_v2_projection_threads
          (thread_id, project_id, title, default_provider, runtime_mode, interaction_mode, created_at, updated_at, payload_json)
          VALUES (${id}, NULL, ${id}, 'codex', 'full-access', 'default', ${at}, ${at}, ${JSON.stringify(payload)})`;
      }
      yield* fs.makeDirectory(path.join(folder("git"), ".git"));
      // Exit without closing the listener to leave a real stale Unix socket.
      execFileSync(
        process.execPath,
        ["-e", 'require("node:net").createServer().listen("test.sock", () => process.exit())'],
        { cwd: folder("socket") },
      );
      expect((yield* fs.stat(path.join(folder("socket"), "test.sock"))).type).toBe("Socket");
      execFileSync("mkfifo", [path.join(folder("pipe"), "connect")]);
      yield* fs.symlink(folder("parent"), path.join(folder("link"), "symlink"));
      const old = new Date(at);
      for (const id of ["git", "link"]) yield* fs.utimes(folder(id), old, old);
      yield* fs.utimes(path.join(folder("git"), ".git"), old, old);
      let available = false;
      let scans = 0;
      const make = ThreadTempRetention.make({
        processes: Effect.gen(function* () {
          if (available && ++scans === 2) {
            yield* sql`INSERT INTO orchestration_v2_projection_runs (run_id, thread_id, ordinal, provider, status, requested_at, payload_json)
            VALUES ('r-resumed', 'resuming', 1, 'codex', 'running', ${at}, '{}')`.pipe(
              Effect.orDie,
            );
          }
          return { available, cwds: [path.join(folder("busy"), "data")], reason: null };
        }),
        terminalThreads: Effect.succeed(new Set(["terminal"])),
      }).pipe(Effect.provide(ServerConfig.ServerConfig.layerTest(root, root)));
      const sweep = yield* make;
      const apply = { now, apply: true };
      expect((yield* sweep(apply)).removed).toEqual([]);
      available = true;
      expect((yield* sweep({ ...apply, threadId: "resuming" })).removed).toEqual([]);
      expect(scans).toBe(2);
      expect((yield* sweep({ ...apply, apply: false })).removed).toEqual([]);
      expect(yield* fs.exists(folder("child"))).toBe(true);
      expect(yield* ensureThreadTempDir(root, "child")).toBe(folder("child"));
      expect((yield* sweep({ ...apply, threadId: "child" })).removed).toEqual([]);
      // Rebuild the service to simulate restarting after a failed scan.
      const restarted = yield* make;
      const expired = { ...apply, now: now + 31 * 60_000 };
      expect((yield* restarted(expired)).removed.sort()).toEqual([
        "child",
        "link",
        "pipe",
        "socket",
      ]);
      for (const id of ids)
        expect(yield* fs.exists(path.join(folder(id), "data"))).toBe(
          !["child", "link", "pipe", "socket"].includes(id),
        );
      expect(yield* fs.readFileString(path.join(folder("parent"), "data"))).toBe("temp");
      expect(
        (yield* restarted({ ...expired, retention: { discardLocalChanges: true } })).removed,
      ).toEqual([]);
      const deadline = Date.parse(at) + 48 * 3_600_000;
      const gitSweep = { apply: true, threadId: "git", now: deadline };
      expect((yield* restarted(gitSweep)).removed).toEqual([]);
      expect(
        (yield* restarted({ ...gitSweep, retention: { discardLocalChanges: true } })).removed,
      ).toEqual(["git"]);
      expect(yield* fs.exists(folder("git"))).toBe(false);
      expect(
        (yield* restarted({ ...apply, now: now + 2 * 3_600_000, threadId: "parent" })).removed,
      ).toEqual(["parent"]);
    }),
  ).pipe(
    Effect.provide(
      Layer.mergeAll(NodeServices.layer, NodeCrypto.layer, SqlitePersistence.layerMemory),
    ),
  ),
);

it.effect(
  "keeps a main thread temp repository for 48 hours and while another checkout uses it",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const sql = yield* SqlClient.SqlClient;
        const root = yield* fs.realPath(
          yield* fs.makeTempDirectoryScoped({ prefix: "ws-temp-repo-" }),
        );
        const folder = path.join(threadTempRoot(root, path), threadTempKey("closed"));
        const repo = path.join(folder, "repo");
        const outside = path.join(root, "other");
        yield* fs.makeDirectory(folder, { recursive: true, mode: 0o700 });
        yield* fs.makeDirectory(repo);
        const git = (...args: string[]) =>
          execFileSync(
            "git",
            ["-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false", ...args],
            { cwd: repo },
          );
        git("init", "-q");
        git("commit", "-qm", "initial", "--allow-empty");
        const now = Date.now();
        const at = new Date(now).toISOString();
        const settledAt = new Date(now - 3_600_000).toISOString();
        for (const id of ["closed", "open"]) {
          yield* sql`INSERT INTO orchestration_v2_projection_threads
          (thread_id, project_id, title, default_provider, runtime_mode, interaction_mode, created_at, updated_at, payload_json)
          VALUES (${id}, NULL, ${id}, 'codex', 'full-access', 'default', ${settledAt}, ${at},
            ${id === "closed" ? JSON.stringify({ settledAt }) : "{}"})`;
        }
        yield* sql`INSERT INTO source_locations (location_id, environment_id, cwd, payload_json, health_json)
        VALUES ('checkout', 'local', ${repo}, '{}', '{}')`;
        let attachOnScan = 0;
        const sweep = yield* ThreadTempRetention.make({
          processes: Effect.gen(function* () {
            if (--attachOnScan === 0) {
              yield* sql`INSERT INTO conversation_location_attachments (attachment_id, thread_id, location_id, payload_json)
              VALUES ('using', 'open', 'checkout', '{}')`.pipe(Effect.orDie);
            }
            return { available: true, cwds: [], reason: null };
          }),
          terminalThreads: Effect.succeed(new Set<string>()),
        }).pipe(Effect.provide(ServerConfig.ServerConfig.layerTest(root, root)));
        const expired = {
          now: now + 48 * 3_600_000,
          apply: true,
          retention: { discardLocalChanges: true },
        };
        expect((yield* sweep({ ...expired, now: expired.now - 1 })).removed).toEqual([]);
        git("worktree", "add", "-q", "--detach", outside);
        expect((yield* sweep(expired)).removed).toEqual([]);
        git("worktree", "remove", outside);
        const broken = path.join(repo, ".git", "worktrees", "broken");
        yield* fs.makeDirectory(broken, { recursive: true });
        expect((yield* sweep(expired)).removed).toEqual([]);
        yield* fs.remove(broken, { recursive: true });
        // A new attachment appears between the initial scan and the check under the lease.
        attachOnScan = 2;
        expect((yield* sweep(expired)).removed).toEqual([]);
        expect((yield* sweep(expired)).removed).toEqual([]);
        yield* sql`UPDATE conversation_location_attachments SET detached_at = ${at} WHERE attachment_id = 'using'`;
        expect((yield* sweep(expired)).removed).toEqual(["closed"]);
        expect(yield* fs.exists(folder)).toBe(false);
      }),
    ).pipe(
      Effect.provide(
        Layer.mergeAll(NodeServices.layer, NodeCrypto.layer, SqlitePersistence.layerMemory),
      ),
    ),
);

it.effect("expires subagent temp only after the configured delay and a fresh parent check", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const sql = yield* SqlClient.SqlClient;
      const root = yield* fs.realPath(
        yield* fs.makeTempDirectoryScoped({ prefix: "ws-child-temp-" }),
      );
      const folder = path.join(threadTempRoot(root, path), threadTempKey("child"));
      yield* fs.makeDirectory(folder, { recursive: true, mode: 0o700 });
      const closed = Date.now() + 1000;
      const at = new Date(closed).toISOString();
      const deadline = closed + 48 * 3_600_000;
      const parent = JSON.stringify({ settledAt: at });
      const child = JSON.stringify({
        lineage: { parentThreadId: "parent", relationshipToParent: "subagent" },
      });
      for (const [id, payload] of [
        ["parent", parent],
        ["child", child],
      ] as const) {
        yield* sql`INSERT INTO orchestration_v2_projection_threads
          (thread_id, project_id, title, default_provider, runtime_mode, interaction_mode, created_at, updated_at, payload_json)
          VALUES (${id}, NULL, ${id}, 'codex', 'full-access', 'default', ${at}, ${at}, ${payload})`;
      }
      let scans = 0;
      const sweep = yield* ThreadTempRetention.make({
        processes: Effect.gen(function* () {
          if (++scans === 2) {
            yield* sql`UPDATE orchestration_v2_projection_threads SET payload_json = '{}' WHERE thread_id = 'parent'`.pipe(
              Effect.orDie,
            );
          }
          return { available: true, cwds: [], reason: null };
        }),
        terminalThreads: Effect.succeed(new Set<string>()),
      }).pipe(Effect.provide(ServerConfig.ServerConfig.layerTest(root, root)));
      const apply = { apply: true, now: deadline, retention: { childTempMinutes: 2880 } };
      expect((yield* sweep({ apply: true, now: deadline })).removed).toEqual([]);
      expect((yield* sweep({ ...apply, now: deadline - 1 })).removed).toEqual([]);
      expect(scans).toBe(0);
      expect((yield* sweep(apply)).removed).toEqual([]);
      expect(scans).toBe(2);
      expect(yield* fs.exists(folder)).toBe(true);
      yield* sql`UPDATE orchestration_v2_projection_threads SET payload_json = ${parent} WHERE thread_id = 'parent'`;
      yield* sql`UPDATE orchestration_v2_projection_threads SET updated_at = ${new Date(closed + 1000).toISOString()} WHERE thread_id = 'child'`;
      expect((yield* sweep(apply)).removed).toEqual([]);
      expect((yield* sweep({ ...apply, now: deadline + 1000 })).removed).toEqual(["child"]);
      expect(yield* fs.exists(folder)).toBe(false);
    }),
  ).pipe(
    Effect.provide(
      Layer.mergeAll(NodeServices.layer, NodeCrypto.layer, SqlitePersistence.layerMemory),
    ),
  ),
);

it.effect("deletes closed threads' folders whole only when the settings say so", () =>
  // Catches: a setting that is off deleting personal files, an open, live, pinned, shared or busy
  // owner losing its folder, a subagent outliving the thread it worked for, and a dry run promising anything but what the next applied run deletes.
  Effect.scoped(
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const sql = yield* SqlClient.SqlClient;
      const root = yield* fs.realPath(
        yield* fs.makeTempDirectoryScoped({ prefix: "ws-maint-discard-" }),
      );
      const git = (cwd: string, ...args: Array<string>) =>
        execFileSync(
          "git",
          ["-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false", ...args],
          { cwd, encoding: "utf8" },
        );
      const repo = path.join(root, "repo");
      const wt = (name: string) => path.join(root, "worktrees", "repo", name);
      const scratch = (name: string) => path.join(root, "scratch", name);
      yield* fs.makeDirectory(repo);
      git(repo, "init", "-q", "-b", "main");
      yield* fs.writeFileString(path.join(repo, ".gitignore"), ".env\n");
      git(repo, "add", ".");
      git(repo, "commit", "-qm", "init");

      const nowMs = Date.now() + 4 * 86_400_000;
      const ago = (hours: number) => new Date(nowMs - hours * 3_600_000).toISOString();
      const thread = (id: string, workspaceRoot: string, hours: number, payload: object = {}) =>
        sql`INSERT INTO orchestration_v2_projection_threads
          (thread_id, project_id, title, default_provider, runtime_mode, interaction_mode, created_at, updated_at, payload_json)
          VALUES (${id}, NULL, ${`Title ${id}`}, 'codex', 'full-access', 'default', ${ago(hours)}, ${ago(hours)}, ${JSON.stringify({ workspaceRoot, settledAt: ago(hours), ...payload })})`;
      const running = (id: string) =>
        sql`INSERT INTO orchestration_v2_projection_runs (run_id, thread_id, ordinal, provider, status, requested_at, payload_json)
          VALUES (${`run-${id}`}, ${id}, 1, 'codex', 'running', ${ago(72)}, '{}')`;
      const project = (id: string, workspaceRoot: string) =>
        sql`INSERT INTO projection_projects (project_id, title, workspace_root, scripts_json, created_at, updated_at)
          VALUES (${id}, ${id}, ${workspaceRoot}, '[]', ${ago(72)}, ${ago(72)})`;

      const kept = [
        ...["open", "open-child", "just-closed", "pinned", "running", "queued", "busy", "shared"],
        ...["recent", "project"],
      ];
      const child = (parentThreadId: string) => ({
        settledAt: null,
        lineage: { parentThreadId, relationshipToParent: "subagent" },
      });
      yield* thread("closed", path.join(root, "elsewhere"), 72);
      yield* thread("open", path.join(root, "elsewhere"), 720, { settledAt: null });
      for (const place of ["w", "s"] as const) {
        const folder = place === "w" ? wt : scratch;
        for (const name of ["idle", "child", ...kept]) {
          const id = `${place}-${name}`;
          if (place === "w") git(repo, "worktree", "add", "-q", "-b", name, wt(name));
          else {
            yield* fs.makeDirectory(scratch(name), { recursive: true });
            git(scratch(name), "clone", "-q", repo, "clone");
          }
          const checkout = place === "w" ? wt(name) : path.join(scratch(name), "clone");
          yield* fs.writeFileString(path.join(checkout, ".gitignore"), ".env\nchanged\n");
          yield* fs.writeFileString(path.join(checkout, "untracked"), "x".repeat(5000));
          yield* fs.writeFileString(path.join(checkout, ".env"), "KEEP=personal\n");
          yield* thread(id, folder(name), name === "recent" ? 47 : 72, {
            ...(name === "pinned" && { pinnedAt: ago(72) }),
            ...(name === "open" && { settledAt: null }),
            ...(name === "just-closed" && { settledAt: ago(47) }),
            ...(name === "child" && child("closed")),
            ...(name === "open-child" && child("open")),
            ...(name === "idle" && { ownerSubject: "someone-else" }),
          });
          if (name === "shared") yield* thread(`${id}-2`, path.join(folder(name), "sub"), 2);
          if (name === "running") yield* running(id);
          if (name === "queued") {
            yield* running(id);
            yield* sql`UPDATE orchestration_v2_projection_runs SET status = 'queued' WHERE thread_id = ${id}`;
          }
          if (name === "project") yield* project(id, path.join(folder(name), "inner"));
        }
      }
      git(repo, "worktree", "add", "-q", "--detach", wt("detached"));
      git(wt("detached"), "commit", "-q", "--allow-empty", "-m", "only here");
      yield* thread("w-detached", wt("detached"), 72);
      git(repo, "worktree", "add", "-q", "--detach", wt("locked"));
      git(repo, "worktree", "lock", wt("locked"));
      yield* thread("w-locked", wt("locked"), 72);
      // Outside the managed folder nothing is disposable, whatever its owner looks like.
      git(repo, "worktree", "add", "-q", "-b", "outside", path.join(root, "outside"));
      yield* fs.writeFileString(path.join(root, "outside", "untracked"), "personal");
      yield* thread("w-outside", path.join(root, "outside"), 72);
      yield* fs.makeDirectory(scratch("unowned"));
      yield* fs.symlink(repo, scratch("link"));
      yield* thread("s-link", scratch("link"), 72);
      // A worktree of a repository elsewhere, whose .git is a file.
      git(repo, "worktree", "add", "-q", "--detach", path.join(scratch("idle"), "checkout"));
      // A read-only tree, as Go's module cache writes it.
      const readOnly = path.join(scratch("idle"), "module");
      yield* fs.makeDirectory(readOnly);
      yield* fs.writeFileString(path.join(readOnly, "file"), "data");
      yield* fs.chmod(readOnly, 0o555);
      // A clone outlives its own idle thread while any worktree that stays depends on it.
      for (const [name, linked] of [
        ["source", path.join(root, "linked")],
        ["spent", wt("spent")],
      ] as const) {
        yield* fs.makeDirectory(scratch(name));
        git(scratch(name), "clone", "-q", repo, "clone");
        git(path.join(scratch(name), "clone"), "worktree", "add", "-q", "-b", name, linked);
        yield* thread(`s-${name}`, scratch(name), 72);
      }
      yield* thread("w-spent", wt("spent"), 72);

      const snapshots: Array<readonly [string, boolean | undefined]> = [];
      let available = true;
      const service = yield* WorkspaceMaintenanceService.make({
        homeDir: root,
        nowMs: Effect.succeed(nowMs),
        processCwds: Effect.sync(() => ({
          available,
          cwds: [path.join(wt("busy"), "file"), path.join(scratch("busy"), "file")],
          reason: available ? null : "Process scan unavailable",
        })),
        disk: Effect.succeed({ freeBytes: 1, totalBytes: 2, used: 0.5 }),
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            GitVcsDriverLayer,
            Layer.mock(SourceRecordingService)({
              beforeRemove: ({ path: removed, snapshot }) =>
                Effect.sync(() => void snapshots.push([path.relative(root, removed), snapshot])),
            }),
            ProcessRunner.layer,
          ).pipe(Layer.provideMerge(ServerConfig.ServerConfig.layerTest(root, root))),
        ),
      );
      const folders = [
        ...["idle", "child", "detached", "locked", "spent", ...kept].map(wt),
        ...["idle", "child", "unowned", "link", "source", "spent", ...kept].map(scratch),
        path.join(root, "outside"),
      ];
      const present = Effect.filter(folders, (folder) => fs.exists(folder));
      const off = { managedOnly: true, retention: { finishedHours: 48 } };
      const on = {
        managedOnly: true,
        retention: { finishedHours: 48, discardLocalChanges: true, scratchHours: 48 },
      };

      expect(
        (yield* service.run({ ...off, apply: false })).entries.flatMap((entry) =>
          entry.removal ? [entry.path] : [],
        ),
      ).toEqual([wt("spent")]);
      git(path.join(scratch("spent"), "clone"), "worktree", "lock", wt("spent"));
      yield* service.run({ ...off, apply: true });
      expect(yield* present).toEqual(folders);

      available = false;
      yield* service.run({ ...on, apply: true });
      expect(yield* present).toEqual(folders);
      available = true;
      expect(
        (yield* service.run({ ...on, apply: false })).entries.find(
          (entry) => entry.path === scratch("spent"),
        )?.reason,
      ).toBe(`A repository in the scratch folder serves the worktree ${wt("spent")}.`);
      git(path.join(scratch("spent"), "clone"), "worktree", "unlock", wt("spent"));

      const observations = path.join(root, "userdata", "workspace-maintenance.json");
      const before = yield* fs.readFileString(observations).pipe(Effect.option);
      const dry = yield* service.run({ ...on, apply: false, measureMs: 60_000 });
      expect(yield* present).toEqual(folders);
      expect(yield* fs.readFileString(observations).pipe(Effect.option)).toEqual(before);
      const promised = dry.entries.filter((entry) => entry.removal);
      expect(
        promised.map((entry) => [path.relative(root, entry.path), entry.removal?.kind]).toSorted(),
      ).toEqual([
        ["scratch/child", "scratch"],
        ["scratch/idle", "scratch"],
        ["scratch/spent", "scratch"],
        ["worktrees/repo/child", "worktree"],
        ["worktrees/repo/detached", "worktree"],
        ["worktrees/repo/idle", "worktree"],
        ["worktrees/repo/spent", "worktree"],
      ]);
      for (const entry of promised) {
        expect(entry.removal?.bytesComplete).toBe(true);
        if (path.basename(entry.path) !== "idle") continue;
        expect(entry.removal?.bytes).toBeGreaterThanOrEqual(5000);
        expect(entry.removal?.threads).toEqual([
          expect.objectContaining({
            title: expect.stringMatching(/^Title [ws]-idle$/),
            ownerSubject: "someone-else",
          }),
        ]);
      }

      const applied = yield* service.run({ ...on, apply: true });
      expect(
        applied.entries
          .filter((entry) => entry.status === "removed")
          .map((entry) => entry.path)
          .toSorted(),
      ).toEqual(promised.map((entry) => entry.path).toSorted());
      expect(applied.status).toBe("completed");
      const gone = new Set(promised.map((entry) => entry.path));
      expect(yield* present).toEqual(folders.filter((folder) => !gone.has(folder)));
      expect(yield* fs.readDirectory(path.join(root, "scratch"))).not.toContainEqual(
        expect.stringContaining(".removing-"),
      );
      for (const name of kept)
        for (const checkout of [wt(name), path.join(scratch(name), "clone")])
          expect(yield* fs.exists(path.join(checkout, ".env"))).toBe(true);
      expect(git(repo, "rev-parse", "--verify", "-q", "refs/heads/idle").trim()).not.toBe("");
      expect(snapshots.toSorted()).toEqual([
        ["scratch/child", false],
        ["scratch/idle", false],
        ["scratch/spent", false],
        ["worktrees/repo/child", false],
        ["worktrees/repo/detached", false],
        ["worktrees/repo/idle", false],
        ["worktrees/repo/spent", false],
      ]);
    }),
  ).pipe(
    Effect.provide(
      Layer.mergeAll(
        ProcessRunner.layer.pipe(Layer.provideMerge(NodeServices.layer)),
        NodeCrypto.layer,
        SqlitePersistence.layerMemory,
      ),
    ),
  ),
);

/** A repository, settled threads and a service over a fixed clock for one disposable Seszat home. */
const retentionFixture = Effect.fn(function* (options?: {
  readonly symlinkedBase?: boolean;
  /** Keeps worktrees and scratch folders in `disk`, as on a machine with a separate work disk. */
  readonly symlinkedFolders?: boolean;
  readonly beforeRemove?: (folder: string) => Effect.Effect<void>;
  readonly beforeProcessScan?: () => Effect.Effect<void>;
}) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const sql = yield* SqlClient.SqlClient;
  const root = yield* fs.realPath(yield* fs.makeTempDirectoryScoped({ prefix: "ws-maint-" }));
  const base = options?.symlinkedBase ? `${root}-link` : root;
  if (options?.symlinkedBase) {
    yield* fs.symlink(root, base);
    yield* Effect.addFinalizer(() => fs.remove(base).pipe(Effect.ignore));
  }
  if (options?.symlinkedFolders)
    for (const name of ["worktrees", "scratch"]) {
      yield* fs.makeDirectory(path.join(root, "disk", name), { recursive: true });
      yield* fs.symlink(path.join(root, "disk", name), path.join(root, name));
    }
  const git = (cwd: string, ...args: Array<string>) =>
    execFileSync(
      "git",
      ["-c", "user.name=t", "-c", "user.email=t@t", "-c", "commit.gpgsign=false", ...args],
      { cwd, encoding: "utf8" },
    );
  const repo = path.join(root, "repo");
  yield* fs.makeDirectory(repo);
  git(repo, "init", "-q", "-b", "main");
  yield* fs.writeFileString(path.join(repo, ".gitignore"), "node_modules/\n");
  git(repo, "add", ".");
  git(repo, "commit", "-qm", "init");
  const clock = { nowMs: Date.now() + 4 * 86_400_000 };
  const busy: Array<string> = [];
  const thread = (id: string, workspaceRoot: string, hours: number, settled = true) => {
    const at = new Date(clock.nowMs - hours * 3_600_000).toISOString();
    return sql`INSERT INTO orchestration_v2_projection_threads
      (thread_id, project_id, title, default_provider, runtime_mode, interaction_mode, created_at, updated_at, payload_json)
      VALUES (${id}, NULL, ${id}, 'codex', 'full-access', 'default', ${at}, ${at}, ${JSON.stringify({ workspaceRoot, settledAt: settled ? at : null })})`;
  };
  const service = yield* WorkspaceMaintenanceService.make({
    homeDir: root,
    nowMs: Effect.sync(() => clock.nowMs),
    processCwds: Effect.gen(function* () {
      yield* options?.beforeProcessScan?.() ?? Effect.void;
      return { available: true, cwds: [...busy], reason: null };
    }),
    disk: Effect.succeed({ freeBytes: 1, totalBytes: 2, used: 0.5 }),
  }).pipe(
    Effect.provide(
      Layer.mergeAll(
        GitVcsDriverLayer,
        Layer.mock(SourceRecordingService)({
          beforeRemove: (input) => options?.beforeRemove?.(input.path) ?? Effect.void,
        }),
        ProcessRunner.layer,
      ).pipe(Layer.provideMerge(ServerConfig.ServerConfig.layerTest(root, base))),
    ),
  );
  return { fs, path, sql, root, base, repo, git, clock, busy, thread, service };
});
const retentionLayer = Layer.mergeAll(
  ProcessRunner.layer.pipe(Layer.provideMerge(NodeServices.layer)),
  NodeCrypto.layer,
  SqlitePersistence.layerMemory,
);

const referenceFixture = Effect.fn(function* (beforeProcessScan?: () => Effect.Effect<void>) {
  const fixture = yield* retentionFixture({
    symlinkedFolders: true,
    ...(beforeProcessScan && { beforeProcessScan }),
  });
  const { root, repo, fs, path, sql, clock, git } = fixture;
  const views = managedViewRoot(yield* fs.realPath(path.join(root, "worktrees")));
  const stores = managedStoreRoot(root);
  const store = path.join(stores, "key", "repository");
  for (const dir of [views, stores]) {
    yield* fs.makeDirectory(dir);
    yield* fs.writeFileString(path.join(dir, MANAGED_REFERENCE_MARKER), "");
  }
  git(root, "clone", "-q", "--no-checkout", repo, store);
  const sha = git(store, "rev-parse", "HEAD").trim();
  const ago = (hours: number) => new Date(clock.nowMs - hours * 3_600_000).toISOString();
  const createView = Effect.fn(function* (name: string, pending?: "before-add" | "after-add") {
    const cwd = path.join(views, name);
    const ref = managedViewRef(cwd);
    git(store, "update-ref", ref, sha);
    if (pending === "before-add") yield* fs.makeDirectory(cwd);
    else git(store, "worktree", "add", "-q", "--detach", cwd, sha);
    yield* fs.writeFileString(
      cwd + ".json",
      JSON.stringify({
        ...(pending && {
          pending: true,
          reference: { commitSha: sha, branch: "main", checkedAt: ago(96), offline: false },
        }),
        cwd,
        store,
        ref,
        commitSha: sha,
        createdAt: ago(96),
        directoryIdentity: yield* managedDirectoryIdentity(cwd),
        gitCommonDirectoryIdentity: yield* managedDirectoryIdentity(path.join(store, ".git")),
      }),
    );
    yield* sql`INSERT INTO source_locations (location_id, environment_id, cwd, payload_json, health_json)
      VALUES (${name}, 'local', ${cwd}, '{}', '{}')`;
    return cwd;
  });
  const attach = (name: string, id: string, detachedAt: string | null = null) =>
    sql`INSERT INTO conversation_location_attachments
      (attachment_id, thread_id, location_id, detached_at, payload_json)
      VALUES (${id + "-" + name}, ${id}, ${name}, ${detachedAt},
        ${JSON.stringify({ role: "reference", attachedAt: ago(90), managedReference: { commitSha: sha } })})`;
  return { ...fixture, views, store, sha, ago, createView, attach };
});

it.effect(
  "expires only released managed reads, keeping the offline ref and all location history",
  () =>
    Effect.gen(function* () {
      const { fs, path, root, thread, git, sha, sql, store, createView, attach, ago, service } =
        yield* referenceFixture();
      const old = yield* createView("old");
      const shared = yield* createView("shared");
      const recent = yield* createView("recent");
      const unused = yield* createView("unused");
      const inherited = yield* createView("inherited");
      const legacy = yield* createView("legacy");
      yield* thread("settled", root, 72);
      yield* thread("open", root, 72, false);
      yield* thread("child", root, 72, false);
      yield* sql`UPDATE orchestration_v2_projection_threads SET payload_json =
        json_set(payload_json, '$.lineage', json_object('parentThreadId','settled','relationshipToParent','subagent'))
        WHERE thread_id = 'child'`;
      yield* attach("inherited", "child");
      yield* attach("legacy", "settled");
      yield* sql`UPDATE conversation_location_attachments
        SET payload_json = json_remove(payload_json, '$.managedReference') WHERE location_id = 'legacy'`;
      yield* attach("old", "settled");
      yield* attach("shared", "settled");
      yield* attach("shared", "open");
      yield* attach("recent", "open", ago(47));
      yield* attach("unused", "open", ago(49));
      // A force-push left the old commit reachable only through its detached views and pins.
      const next = git(store, "commit-tree", "HEAD^{tree}", "-m", "unrelated").trim();
      for (const ref of [
        "refs/heads/main",
        "refs/remotes/origin/main",
        "refs/seszat/last-verified",
      ])
        git(store, "update-ref", ref, next);
      const request = { managedOnly: true, retention: { finishedHours: 48 }, budgetGiB: 0 };
      const preview = yield* service.run({ ...request, apply: false, measureGenerated: true });
      expect(preview.referenceStoreLogicalBytes).toBeGreaterThan(0);
      expect(
        preview.entries
          .filter((e) => e.status === "eligible")
          .map((e) => e.path)
          .sort(),
      ).toEqual([inherited, old, unused]);
      expect(yield* fs.exists(old)).toBe(true);
      // The standalone maintenance command cannot synchronize with server publications.
      yield* service.run({ apply: true });
      expect(yield* fs.exists(old)).toBe(true);
      const applied = yield* service.run({ ...request, apply: true });
      expect(
        applied.entries
          .filter((e) => e.status === "removed")
          .map((e) => e.path)
          .sort(),
      ).toEqual([inherited, old, unused]);
      expect(yield* fs.exists(legacy)).toBe(true);
      expect(yield* fs.exists(old + ".json")).toBe(false);
      expect(yield* fs.exists(unused)).toBe(false);
      expect(yield* fs.exists(path.join(shared, ".git"))).toBe(true);
      expect(yield* fs.exists(recent)).toBe(true);
      expect(git(store, "worktree", "list", "--porcelain")).not.toContain(old);
      expect(git(store, "for-each-ref", managedViewRef(old))).toBe("");
      expect(git(store, "rev-parse", managedViewRef(shared)).trim()).toBe(sha);
      expect(git(store, "rev-parse", "refs/seszat/last-verified").trim()).toBe(next);
      expect(
        yield* sql`SELECT detached_at FROM conversation_location_attachments AS a
      JOIN source_locations AS l ON l.location_id = a.location_id WHERE l.cwd = ${old}`,
      ).toEqual([{ detached_at: null }]);
    }).pipe(Effect.scoped, Effect.provide(retentionLayer)),
);

it.effect(
  "old run snapshots and pending inheritance protect detached reads until the last release",
  () =>
    Effect.gen(function* () {
      const { root, thread, sql, createView, attach, ago, service, clock, fs } =
        yield* referenceFixture();
      yield* thread("parent", root, 72);
      const cwd = yield* createView("prior");
      yield* attach("prior", "parent", ago(70));
      yield* sql`INSERT INTO conversation_context_snapshots
      (thread_id, revision, payload_json, publication_json)
      VALUES ('parent', 1, ${JSON.stringify({ locations: [{ location: { cwd, id: "prior" } }] })}, '{}')`;
      yield* sql`INSERT INTO conversation_context_runs (thread_id, run_id, revision)
      VALUES ('parent', 'run', 1)`;
      yield* sql`INSERT INTO orchestration_v2_projection_runs
      (run_id, thread_id, ordinal, provider, status, requested_at, payload_json)
      VALUES ('run', 'parent', 1, 'codex', 'running', ${ago(75)}, '{}')`;
      const sweep = service.run({ managedOnly: true, apply: true });
      yield* sweep;
      expect(yield* fs.exists(cwd)).toBe(true);
      yield* sql`UPDATE orchestration_v2_projection_runs SET status='completed', completed_at=${ago(1)}`;
      yield* sweep;
      expect(yield* fs.exists(cwd)).toBe(true);
      yield* sql`INSERT INTO orchestration_v2_projection_subagents
      (subagent_id, thread_id, parent_node_id, provider, origin, status, updated_at, payload_json)
      VALUES ('task','parent','node','codex','app_owned','pending',${ago(1)},
        ${JSON.stringify({ contextRevision: 1, locationIds: ["prior"] })})`;
      clock.nowMs += 48 * 3_600_000;
      yield* sweep;
      expect(yield* fs.exists(cwd)).toBe(true);
      yield* sql`UPDATE orchestration_v2_projection_subagents SET status='cancelled', completed_at=${ago(25)}`;
      yield* sweep;
      expect(yield* fs.exists(cwd)).toBe(false);
    }).pipe(Effect.scoped, Effect.provide(retentionLayer)),
);

it.effect("rechecks pending publication after the last process scan", () =>
  Effect.gen(function* () {
    let scan = 0;
    let publish = Effect.void;
    const { createView, sql, service, ago, fs } = yield* referenceFixture(() =>
      ++scan === 2 ? publish : Effect.void,
    );
    const cwd = yield* createView("racing");
    publish = sql`INSERT INTO conversation_location_operations
      (command_id, thread_id, requested_at, status, request_json, payload_json)
      VALUES ('change', 'reader', ${ago(0)}, 'preparing', '{}', ${JSON.stringify({ preparation: { cwd } })})`.pipe(
      Effect.asVoid,
      Effect.orDie,
    );
    const result = yield* service.run({ apply: true, managedOnly: true });
    expect(result.entries.find((entry) => entry.path === cwd)?.reason).toContain(
      "ownership changed",
    );
    expect(yield* fs.exists(cwd)).toBe(true);
  }).pipe(Effect.scoped, Effect.provide(retentionLayer)),
);

it.effect(
  "retires abandoned preparations after grace while preserving claims and uncertain data",
  () =>
    Effect.gen(function* () {
      const { fs, path, sql, clock, ago, git, sha, store, createView, service } =
        yield* referenceFixture();
      const empty = yield* createView("empty", "before-add");
      const unpinned = yield* createView("unpinned", "before-add");
      git(store, "update-ref", "-d", managedViewRef(unpinned));
      const complete = yield* createView("complete", "after-add");
      const active = yield* createView("active", "before-add");
      yield* sql`INSERT INTO conversation_location_operations
      (command_id, thread_id, requested_at, status, request_json, payload_json)
      VALUES ('change', 'reader', ${ago(96)}, 'preparing', '{}', ${JSON.stringify({ preparation: { cwd: active } })})`;
      const replaced = yield* createView("replaced", "before-add");
      yield* fs.rename(replaced, replaced + "-original");
      yield* fs.makeDirectory(replaced);
      const redirected = yield* createView("redirected", "before-add");
      git(store, "symbolic-ref", managedViewRef(redirected), "refs/heads/main");
      const dirty = yield* createView("dirty", "after-add");
      yield* fs.writeFileString(path.join(dirty, "user-file"), "keep");
      const request = {
        managedOnly: true,
        retention: { finishedHours: 120, discardLocalChanges: true },
      };
      yield* service.run({ ...request, apply: true });
      for (const cwd of [empty, complete]) {
        expect(yield* fs.exists(cwd)).toBe(true);
        expect(git(store, "rev-parse", managedViewRef(cwd)).trim()).toBe(sha);
      }
      clock.nowMs += 25 * 3_600_000;
      yield* service.run({ ...request, apply: false });
      expect(yield* fs.exists(empty)).toBe(true);
      yield* service.run({ ...request, apply: true });
      for (const cwd of [empty, unpinned, complete]) {
        expect(yield* fs.exists(cwd)).toBe(false);
        expect(yield* fs.exists(cwd + ".json")).toBe(false);
        expect(git(store, "for-each-ref", managedViewRef(cwd))).toBe("");
      }
      for (const cwd of [active, replaced, redirected, dirty]) {
        expect(yield* fs.exists(cwd)).toBe(true);
        expect(yield* fs.exists(cwd + ".json")).toBe(true);
        expect(git(store, "rev-parse", managedViewRef(cwd)).trim()).toBe(sha);
      }
      expect(yield* fs.readFileString(path.join(dirty, "user-file"))).toBe("keep");
    }).pipe(Effect.scoped, Effect.provide(retentionLayer)),
);

it.effect("finishes an interrupted ref release only after Git dropped the registration", () =>
  Effect.gen(function* () {
    const { fs, git, sha, store, createView, service } = yield* referenceFixture();
    const removed = yield* createView("removed");
    const registered = yield* createView("registered");
    git(store, "worktree", "remove", "--", removed);
    yield* fs.rename(registered, registered + "-moved");
    yield* service.run({ apply: true, managedOnly: true });
    expect(yield* fs.exists(removed + ".json")).toBe(false);
    expect(git(store, "for-each-ref", managedViewRef(removed))).toBe("");
    expect(yield* fs.exists(registered + ".json")).toBe(true);
    expect(git(store, "rev-parse", managedViewRef(registered)).trim()).toBe(sha);
  }).pipe(Effect.scoped, Effect.provide(retentionLayer)),
);

it.effect(
  "discard permits only extra files, preserving nested repositories, replaced views and edits",
  () =>
    Effect.gen(function* () {
      const { root, fs, path, git, createView, service, busy, store } = yield* referenceFixture();
      const extra = yield* createView("extra");
      const external = path.join(root, "outside");
      yield* fs.writeFileString(external, "keep");
      yield* fs.makeDirectory(path.join(extra, "node_modules"));
      yield* fs.writeFileString(path.join(extra, "node_modules", "ignored"), "x".repeat(4096));
      yield* fs.symlink(external, path.join(extra, "node_modules", "link"));
      const nested = yield* createView("nested");
      git(nested, "init", "-q", "--bare", "node_modules/inner");
      const modified = yield* createView("modified");
      yield* fs.writeFileString(path.join(modified, ".gitignore"), "edit");
      const staged = yield* createView("staged");
      yield* fs.writeFileString(path.join(staged, "file"), "edit");
      git(staged, "add", "file");
      const replaced = yield* createView("replaced");
      yield* fs.rename(replaced, path.join(root, "original"));
      yield* fs.copy(path.join(root, "original"), replaced);
      const orphan = yield* createView("orphan");
      yield* fs.remove(orphan + ".json");
      const inUse = yield* createView("in-use");
      busy.push(path.join(inUse, "file"));
      const missingRef = yield* createView("missing-ref");
      git(store, "update-ref", "-d", managedViewRef(missingRef));
      const first = yield* service.run({ apply: true, managedOnly: true });
      const kept = first.entries.find((entry) => entry.path === extra);
      expect(kept?.reason).toContain("ignored");
      expect(kept?.logicalBytes).toBeGreaterThanOrEqual(4096);
      const applied = yield* service.run({
        apply: true,
        managedOnly: true,
        retention: { discardLocalChanges: true },
      });
      expect(
        applied.entries.filter((entry) => entry.status === "removed").map((e) => e.path),
      ).toEqual([extra]);
      expect(yield* fs.exists(extra)).toBe(false);
      expect(yield* fs.readFileString(external)).toBe("keep");
      for (const folder of [modified, staged, nested, replaced, orphan, inUse, missingRef])
        expect(yield* fs.exists(folder)).toBe(true);
    }).pipe(Effect.scoped, Effect.provide(retentionLayer)),
);

it.effect("keeps a folder whose thread resumes before the removal and holds later turns back", () =>
  // Catches: a turn recorded while the final snapshot waits losing its folder, and a turn that
  // starts during the removal running in a folder that is about to disappear.
  Effect.gen(function* () {
    const resume = (id: string) =>
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* sql`INSERT INTO orchestration_v2_projection_runs (run_id, thread_id, ordinal, provider, status, requested_at, payload_json)
          VALUES (${`run-${id}`}, ${id}, 1, 'codex', 'starting', '2026-12-25T00:00:00.000Z', '{}')`;
      }).pipe(Effect.orDie);
    const context = yield* Effect.context<SqlClient.SqlClient>();
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const turns: Array<Fiber.Fiber<boolean>> = [];
    const fixture = yield* retentionFixture({
      beforeRemove: (folder) =>
        Effect.gen(function* () {
          const name = path.basename(folder);
          if (name.startsWith("resumed")) return yield* resume(name);
          turns.push(
            yield* withTurnStartReservation(
              fs,
              path,
              folder,
              fs.exists(folder).pipe(Effect.orDie),
            ).pipe(Effect.forkDetach),
          );
          yield* Effect.promise(() => new Promise((resolve) => setTimeout(resolve, 50)));
        }).pipe(Effect.provideContext(context)),
    });
    const { root, repo, git, thread, service } = fixture;
    const folders = ["scratch", "worktrees/repo"].flatMap((place) =>
      ["resumed", "later"].map((name) => path.join(root, place, `${name}-${place.slice(0, 1)}`)),
    );
    for (const folder of folders) {
      if (folder.includes("scratch")) yield* fs.makeDirectory(folder, { recursive: true });
      else git(repo, "worktree", "add", "-q", "-b", path.basename(folder), folder);
      yield* thread(path.basename(folder), folder, 72);
    }
    yield* service.run({
      apply: true,
      managedOnly: true,
      retention: { finishedHours: 48, discardLocalChanges: true, scratchHours: 48 },
    });
    expect(yield* Effect.filter(folders, (folder) => fs.exists(folder))).toEqual(
      folders.filter((folder) => path.basename(folder).startsWith("resumed")),
    );
    expect(yield* Effect.forEach(turns, (turn) => Fiber.join(turn))).toEqual([false, false]);
  }).pipe(Effect.scoped, Effect.provide(retentionLayer)),
);

it.effect.each([
  ["the limit", { retention: { finishedHours: 48 } }, ["plain"]],
  ["the budget", { budgetGiB: 0 }, ["open", "plain"]],
] as const)("promises exactly what a sweep under %s then removes", ([, settings, removable]) =>
  // Catches: a preview that counts a repository nested in dependencies as cleared, or forgets
  // that clearing dependencies is what makes a checkout removable, or a limit reaching an open thread.
  Effect.gen(function* () {
    const { fs, path, sql, root, repo, git, thread, service } = yield* retentionFixture();
    const wt = (name: string) => path.join(root, "worktrees", "repo", name);
    for (const name of ["plain", "nested", "project", "open"]) {
      git(repo, "worktree", "add", "-q", "-b", name, wt(name));
      const modules = path.join(wt(name), "node_modules");
      yield* fs.makeDirectory(path.join(modules, "package"), { recursive: true });
      yield* fs.writeFileString(path.join(modules, "package", "index.js"), "");
      if (name === "nested") {
        git(path.join(modules, "package"), "init", "-q");
        git(path.join(modules, "package"), "commit", "-q", "--allow-empty", "-m", "local");
      }
      yield* thread(name, wt(name), 72, name !== "open");
    }
    yield* sql`INSERT INTO projection_projects (project_id, title, workspace_root, scripts_json, created_at, updated_at)
      VALUES ('p', 'p', ${path.join(wt("project"), "app")}, '[]', '2026-12-25', '2026-12-25')`;
    // A budget only considers checkouts an earlier sweep has seen.
    yield* service.run({
      apply: true,
      managedOnly: true,
      retention: { buildHours: 999, dependencyHours: 999, finishedHours: 999, inactiveHours: 999 },
    });
    const dry = yield* service.run({ ...settings, apply: false, managedOnly: true });
    const applied = yield* service.run({ ...settings, apply: true, managedOnly: true });
    // The preview inspects checkouts concurrently, so its entries come in no fixed order.
    const whole = dry.entries
      .flatMap((entry) => (entry.removal?.kind === "worktree" ? [entry.path] : []))
      .toSorted();
    expect(whole).toEqual(removable.map(wt));
    expect(
      applied.entries
        .flatMap((entry) => (entry.status === "removed" ? [entry.path] : []))
        .toSorted(),
    ).toEqual(whole);
    expect(yield* fs.exists(path.join(wt("project"), "node_modules", "package"))).toBe(true);
  }).pipe(Effect.scoped, Effect.provide(retentionLayer)),
);

it.effect("counts idle time from the last activity, whatever the thread changed before it", () =>
  // Catches: the first reading of files after an active spell passing for new activity, which
  // would keep a worktree for up to twice its limit.
  Effect.gen(function* () {
    const { fs, path, root, repo, git, clock, thread, service } = yield* retentionFixture();
    const folder = path.join(root, "worktrees", "repo", "worked");
    git(repo, "worktree", "add", "-q", "-b", "worked", folder);
    git(folder, "commit", "-q", "--allow-empty", "-m", "unmerged");
    yield* thread("worked", folder, 30);
    const sweep = service.run({
      apply: true,
      managedOnly: true,
      retention: { finishedHours: 48, discardLocalChanges: true },
    });
    yield* sweep;
    yield* fs.writeFileString(path.join(folder, "result"), "work");
    const sql = yield* SqlClient.SqlClient;
    const active = new Date(clock.nowMs).toISOString();
    yield* sql`UPDATE orchestration_v2_projection_threads SET updated_at = ${active}`;
    yield* sweep;
    for (const hours of [30, 47]) {
      clock.nowMs = Date.parse(active) + hours * 3_600_000;
      yield* sweep;
      expect(yield* fs.exists(folder)).toBe(true);
    }
    clock.nowMs = Date.parse(active) + 49 * 3_600_000;
    yield* sweep;
    expect(yield* fs.exists(folder)).toBe(false);
  }).pipe(Effect.scoped, Effect.provide(retentionLayer)),
);

it.effect("protects folders used through their real path when the home is a symlink", () =>
  Effect.gen(function* () {
    const { fs, path, sql, root, base, busy, thread, service } = yield* retentionFixture({
      symlinkedBase: true,
    });
    const names = ["idle", "busy", "project", ".removing-busy", ".removing-done"];
    for (const name of names) {
      yield* fs.makeDirectory(path.join(root, "scratch", name), { recursive: true });
      yield* thread(name, path.join(base, "scratch", name), 72);
    }
    yield* fs.symlink(path.join(root, "repo"), path.join(root, "scratch", ".removing-link"));
    busy.push(
      ...["busy", ".removing-busy"].map((name) => path.join(root, "scratch", name, "file")),
    );
    yield* sql`INSERT INTO projection_projects (project_id, title, workspace_root, scripts_json, created_at, updated_at)
      VALUES ('p', 'p', ${path.join(base, "scratch", "project")}, '[]', '2026-12-25', '2026-12-25')`;
    yield* service.run({ apply: true, managedOnly: true, retention: { scratchHours: 48 } });
    expect((yield* fs.readDirectory(path.join(root, "scratch"))).toSorted()).toEqual([
      ".removing-busy",
      ".removing-link",
      "busy",
      "project",
    ]);
    expect(yield* fs.exists(path.join(root, "repo", ".git"))).toBe(true);
  }).pipe(Effect.scoped, Effect.provide(retentionLayer)),
);

it.effect.each(["cleanup after a settle", "regular sweep"] as const)(
  "a %s takes files given up with the settlement at once",
  (trigger) =>
    // Catches: the flag reaching a folder that anything else protects or that the settings keep, a
    // flag that outlives its settlement, and a cleanup that looks at or forgets other folders.
    Effect.gen(function* () {
      const { fs, path, sql, root, repo, git, clock, busy, thread, service } =
        yield* retentionFixture();
      const at = (minutes: number) => new Date(clock.nowMs - minutes * 60_000).toISOString();
      const settled = at(5);
      const attach = (id: string, folder: string, attachedAt: string) =>
        Effect.gen(function* () {
          yield* sql`INSERT INTO source_locations (location_id, environment_id, cwd, payload_json, health_json)
            VALUES (${id}, 'local', ${folder}, '{}', '{}')`;
          yield* sql`INSERT INTO conversation_location_attachments (attachment_id, thread_id, location_id, payload_json)
            VALUES (${id}, ${id}, ${id}, ${JSON.stringify({ role: "working", attachedAt })})`;
        });
      const message = (id: string, createdBy: string) =>
        sql`INSERT INTO orchestration_v2_projection_messages (message_id, thread_id, role, streaming, created_at, updated_at, payload_json)
          VALUES (${`${id}-${createdBy}`}, ${id}, 'user', 0, ${at(20)}, ${at(20)}, ${JSON.stringify({ createdBy })})`;
      const patch = (id: string, payload: object) =>
        sql`UPDATE orchestration_v2_projection_threads
          SET payload_json = json_patch(payload_json, ${JSON.stringify(payload)}) WHERE thread_id = ${id}`;
      const run = (id: string, status: string, requestedAt: string) =>
        sql`INSERT INTO orchestration_v2_projection_runs (run_id, thread_id, ordinal, provider, status, requested_at, payload_json)
          VALUES (${`run-${id}`}, ${id}, 1, 'codex', ${status}, ${requestedAt}, '{}')`;
      const flagged = { settledAt: settled, settledOverride: "settled", discardFilesAt: settled };
      const child = (parentThreadId: string) => ({
        settledAt: null,
        settledOverride: null,
        discardFilesAt: null,
        lineage: { parentThreadId, relationshipToParent: "subagent" },
      });
      const gone = ["given", "child", "grandchild", "own-settled-child", "attached"];
      const kept = [
        ...["unflagged", "open-parent-child", "mixed", "mixed-open", "reopened", "settled-again"],
        ...["resumed-child", "reopened-child", "running", "queued", "pinned", "personal-pin"],
        ...["script", "busy", "project", "moved", "attached-later", "person-wrote-child"],
        "below-person-wrote-child",
      ];
      yield* thread("parent", path.join(root, "elsewhere"), 1);
      yield* patch("parent", flagged);
      yield* thread("open-parent", path.join(root, "elsewhere"), 1, false);
      const folders: Array<string> = [];
      for (const place of ["w", "s"] as const) {
        for (const name of [...gone, ...kept]) {
          const id = `${place}-${name}`;
          const folder =
            place === "w"
              ? path.join(root, "worktrees", "repo", name)
              : path.join(root, "scratch", name);
          if (place === "w") git(repo, "worktree", "add", "-q", "-b", name, folder);
          else yield* fs.makeDirectory(folder, { recursive: true });
          yield* fs.writeFileString(path.join(folder, "untracked"), "personal");
          folders.push(folder);
          yield* thread(id, folder, 1);
          yield* patch(id, flagged);
          if (name === "unflagged") yield* patch(id, { discardFilesAt: null });
          // The agent's own brief is a user message too.
          if (name === "child") {
            yield* patch(id, child("parent"));
            yield* message(id, "agent");
          }
          if (name === "person-wrote-child") {
            yield* patch(id, child("parent"));
            yield* message(id, "user");
          }
          if (name === "below-person-wrote-child")
            yield* patch(id, child(`${place}-person-wrote-child`));
          // A thread that moved here after it was settled, and folders attached before and after.
          if (name === "moved")
            yield* sql`UPDATE orchestration_v2_projection_threads SET updated_at = ${at(4)} WHERE thread_id = ${id}`;
          if (name === "attached" || name === "attached-later") {
            yield* patch(id, { workspaceRoot: path.join(root, "elsewhere") });
            yield* attach(id, folder, at(name === "attached" ? 30 : 4));
          }
          if (name === "grandchild") yield* patch(id, child(`${place}-child`));
          if (name === "own-settled-child")
            yield* patch(id, { ...child("parent"), settledAt: at(30), settledOverride: "settled" });
          if (name === "open-parent-child") yield* patch(id, child("open-parent"));
          if (name.startsWith("mixed"))
            yield* thread(`${id}-other`, path.join(folder, "sub"), 1, name === "mixed");
          // What settling, reopening and settling again leave behind.
          if (name === "reopened") yield* patch(id, { settledAt: null, settledOverride: null });
          if (name === "settled-again") yield* patch(id, { settledAt: at(3) });
          if (name === "resumed-child") {
            yield* patch(id, child("parent"));
            yield* run(id, "completed", at(4));
          }
          if (name === "reopened-child")
            yield* patch(id, { ...child("parent"), settledOverride: "active" });
          if (name === "running" || name === "queued") yield* run(id, name, at(10));
          if (name === "pinned") yield* patch(id, { pinnedAt: settled });
          if (name === "personal-pin")
            yield* patch(id, { personalStates: { guest: { pinnedAt: settled } } });
          if (name === "script")
            yield* sql`INSERT INTO pending_settle_scripts (thread_id, settled_at) VALUES (${id}, ${settled})`;
          if (name === "busy") busy.push(path.join(folder, "file"));
          if (name === "project")
            yield* sql`INSERT INTO projection_projects (project_id, title, workspace_root, scripts_json, created_at, updated_at)
              VALUES (${id}, ${id}, ${path.join(folder, "app")}, '[]', ${settled}, ${settled})`;
        }
      }
      // A clone in a given-up folder still serves a worktree elsewhere.
      const serving = path.join(root, "scratch", "serving");
      yield* fs.makeDirectory(serving);
      git(serving, "clone", "-q", repo, "clone");
      git(
        path.join(serving, "clone"),
        "worktree",
        "add",
        "-q",
        "--detach",
        path.join(root, "linked"),
      );
      yield* thread("s-serving", serving, 1);
      yield* patch("s-serving", flagged);
      folders.push(serving);
      const present = Effect.filter(folders, (folder) => fs.exists(folder));

      const scope = {
        managedOnly: true,
        ...(trigger === "cleanup after a settle" && { discardedOnly: true }),
      };
      const off = { finishedHours: 48 };
      yield* service.run({ ...scope, apply: true, retention: off });
      expect(yield* present).toEqual(folders);

      const retention = { ...off, discardLocalChanges: true, scratchHours: 48 };
      const expected = folders.filter((folder) => gone.includes(path.basename(folder)));
      const observations = path.join(root, "userdata", "workspace-maintenance.json");
      yield* service.run({ apply: true, managedOnly: true, retention: off });
      const before = JSON.parse(yield* fs.readFileString(observations));
      for (const preview of [scope, { managedOnly: true }]) {
        const dry = yield* service.run({ ...preview, apply: false, retention });
        expect(
          dry.entries.flatMap((entry) => (entry.removal ? [entry.path] : [])).toSorted(),
        ).toEqual(expected.toSorted());
      }
      expect(yield* present).toEqual(folders);
      const applied = yield* service.run({ ...scope, apply: true, retention });
      expect(
        applied.entries
          .flatMap((entry) => (entry.status === "removed" ? [entry.path] : []))
          .toSorted(),
      ).toEqual(expected.toSorted());
      expect(yield* present).toEqual(folders.filter((folder) => !expected.includes(folder)));
      if (trigger === "cleanup after a settle") {
        expect(applied.entries.map((entry) => path.basename(entry.path))).not.toContain(
          "unflagged",
        );
        const after = JSON.parse(yield* fs.readFileString(observations));
        const unflagged = path.join(root, "worktrees", "repo", "unflagged");
        expect(after.workspaces[unflagged]).toEqual(before.workspaces[unflagged]);
        expect(Object.keys(after.workspaces).toSorted()).toEqual(
          Object.keys(before.workspaces)
            .filter((folder) => !expected.includes(folder))
            .toSorted(),
        );
      }
    }).pipe(Effect.scoped, Effect.provide(retentionLayer)),
);

it.effect("keeps given-up files when the thread is opened again right before the removal", () =>
  Effect.gen(function* () {
    const context = yield* Effect.context<SqlClient.SqlClient>();
    const reopened: Array<string> = [];
    const { fs, path, sql, root, repo, git, thread, service } = yield* retentionFixture({
      beforeRemove: (folder) =>
        Effect.gen(function* () {
          const sql = yield* SqlClient.SqlClient;
          reopened.push(folder);
          // Opened and settled again without the flag: closed at both ends of the removal.
          yield* sql`UPDATE orchestration_v2_projection_threads
            SET payload_json = json_remove(payload_json, '$.discardFilesAt') WHERE thread_id = 'given'`;
        }).pipe(Effect.orDie, Effect.provideContext(context)),
    });
    const worktree = path.join(root, "worktrees", "repo", "given");
    const scratch = path.join(root, "scratch", "given");
    git(repo, "worktree", "add", "-q", "-b", "given", worktree);
    yield* fs.makeDirectory(scratch, { recursive: true });
    yield* thread("given", worktree, 1);
    yield* sql`INSERT INTO source_locations (location_id, environment_id, cwd, payload_json, health_json)
      VALUES ('l', 'local', ${scratch}, '{}', '{}')`;
    yield* sql`INSERT INTO conversation_location_attachments (attachment_id, thread_id, location_id, payload_json)
      VALUES ('a', 'given', 'l', ${JSON.stringify({ role: "working", attachedAt: "2026-12-25T00:00:00.000Z" })})`;
    yield* sql`UPDATE orchestration_v2_projection_threads
      SET payload_json = json_set(payload_json, '$.discardFilesAt', json_extract(payload_json, '$.settledAt'))`;
    yield* service.run({
      apply: true,
      managedOnly: true,
      discardedOnly: true,
      retention: { finishedHours: 48, discardLocalChanges: true, scratchHours: 48 },
    });
    expect(reopened).toEqual([worktree, scratch]);
    for (const folder of reopened) expect(yield* fs.exists(folder)).toBe(true);
  }).pipe(Effect.scoped, Effect.provide(retentionLayer)),
);

it.effect("cleans worktrees and scratch folders kept on another disk behind a symlink", () =>
  // Catches: Git names the real folder of a worktree, which then never counts as a managed one.
  Effect.gen(function* () {
    const { fs, path, root, repo, git, thread, service } = yield* retentionFixture({
      symlinkedFolders: true,
    });
    const at = (...parts: Array<string>) => path.join(root, ...parts);
    const folders = [at("worktrees", "old"), at("worktrees", "new"), at("scratch", "idle")];
    git(repo, "worktree", "add", "-q", "-b", "old", folders[0]!);
    git(repo, "worktree", "add", "-q", "-b", "new", folders[1]!);
    yield* fs.makeDirectory(folders[2]!);
    yield* thread("old", folders[0]!, 72);
    yield* thread("new", folders[1]!, 1);
    yield* thread("idle", folders[2]!, 72);
    const sweep = {
      managedOnly: true,
      retention: { finishedHours: 48, discardLocalChanges: true, scratchHours: 48 },
    };
    const dry = yield* service.run({ ...sweep, apply: false });
    expect(dry.entries.flatMap((entry) => (entry.removal ? [entry.path] : [])).toSorted()).toEqual([
      at("disk", "scratch", "idle"),
      at("disk", "worktrees", "old"),
    ]);
    // A terminal that holds the recorded path holds the removal back.
    const removal = yield* withTerminalLease(
      folders[0]!,
      Effect.gen(function* () {
        const running = yield* service.run({ ...sweep, apply: true }).pipe(Effect.forkDetach);
        yield* Effect.promise(() => new Promise((resolve) => setTimeout(resolve, 1500)));
        expect(yield* fs.exists(folders[0]!)).toBe(true);
        return running;
      }),
    );
    yield* Fiber.join(removal);
    expect(yield* Effect.filter(folders, (folder) => fs.exists(folder))).toEqual([folders[1]]);
    // The path of a deleted thread is the recorded one as well.
    const owned = yield* service.cleanupOwnedWorkspace({
      workspacePath: folders[1]!,
      repositoryRoot: repo,
      branch: "new",
      ownerThreadId: ThreadId.make("new"),
    });
    expect(owned.status).toBe("removed");
    expect(yield* fs.exists(folders[1]!)).toBe(false);
  }).pipe(Effect.scoped, Effect.provide(retentionLayer)),
);

it.effect("protects a worktree behind a symlink under its real path as well", () =>
  // Catches: attached locations and threads launched into a worktree record the real path, so
  // deleting a thread that recorded the configured one removed a folder still in use.
  Effect.gen(function* () {
    const { fs, path, root, repo, git, sql, thread, service } = yield* retentionFixture({
      symlinkedFolders: true,
    });
    const cleanup = (name: string) =>
      service.cleanupOwnedWorkspace({
        workspacePath: path.join(root, "worktrees", name),
        repositoryRoot: repo,
        branch: name,
        ownerThreadId: ThreadId.make(name),
      });
    const real = (name: string) => path.join(root, "disk", "worktrees", name);
    for (const name of ["attached", "launched", "terminal"]) {
      git(repo, "worktree", "add", "-q", "-b", name, path.join(root, "worktrees", name));
      yield* thread(name, path.join(root, "worktrees", name), 72);
    }
    yield* thread("other", repo, 1, false);
    yield* thread("in-worktree", real("launched"), 1, false);
    yield* sql`INSERT INTO source_locations (location_id, environment_id, cwd, payload_json, health_json)
      VALUES ('location', 'environment', ${real("attached")}, '{}', '{}')`;
    yield* sql`INSERT INTO conversation_location_attachments (attachment_id, thread_id, location_id, payload_json)
      VALUES ('attachment', 'other', 'location', '{"role":"working"}')`;
    for (const name of ["attached", "launched"]) {
      expect((yield* cleanup(name)).status).toBe("retained");
      expect(yield* fs.exists(real(name))).toBe(true);
    }
    const removal = yield* withTerminalLease(
      real("terminal"),
      Effect.gen(function* () {
        const running = yield* cleanup("terminal").pipe(Effect.forkDetach);
        yield* Effect.promise(() => new Promise((resolve) => setTimeout(resolve, 1500)));
        expect(yield* fs.exists(real("terminal"))).toBe(true);
        return running;
      }),
    );
    expect((yield* Fiber.join(removal)).status).toBe("removed");
    expect(yield* fs.exists(real("terminal"))).toBe(false);
  }).pipe(Effect.scoped, Effect.provide(retentionLayer)),
);

it.effect(
  "ignores benign Linux FUSE stat warnings in sudo lsof fallback while rejecting other stderr",
  () =>
    Effect.gen(function* () {
      const directScan = Effect.succeed({
        paths: ["/direct/cwd"],
        inaccessibleFiles: ["/proc/42/fd"],
      });
      const makeRunner = (
        stderr: string,
        overrides?: Partial<ProcessRunner.ProcessRunOutput>,
      ): {
        runner: ProcessRunner.ProcessRunner["Service"];
        calls: Array<ProcessRunner.ProcessRunInput>;
      } => {
        const calls: Array<ProcessRunner.ProcessRunInput> = [];
        return {
          calls,
          runner: {
            run: (input) => {
              calls.push(input);
              return Effect.succeed({
                code: 0 as ProcessRunner.ProcessRunOutput["code"],
                signal: null,
                stdout: "p42\nfcwd\nn/privileged/worktree\n",
                stderr,
                timedOut: false,
                stdoutTruncated: false,
                stderrTruncated: false,
                stdoutInvalidUtf8: false,
                stderrInvalidUtf8: false,
                ...overrides,
              });
            },
          },
        };
      };

      const fuseStderr = [
        "lsof: WARNING: can't stat() fuse.gvfsd-fuse file system /run/user/1000/gvfs",
        "      Output information may be incomplete.",
        "lsof: WARNING: can't stat() fuse.portal file system /run/user/1000/doc",
        "      Output information may be incomplete.",
        "lsof: WARNING: can't stat() fuse file system /run/user/1000/app",
        "      Output information may be incomplete.",
      ].join("\n");
      const ok = makeRunner(fuseStderr);
      const snapshot = yield* WorkspaceMaintenanceService.readLinuxProcessCwds(ok.runner, {
        uid: 1000,
        directScan,
      });
      expect(snapshot).toEqual({
        available: true,
        cwds: ["/direct/cwd", "/privileged/worktree"],
        reason: null,
      });
      expect(ok.calls).toHaveLength(1);
      expect(ok.calls[0]?.command).toBe("sudo");
      expect(ok.calls[0]?.args).toEqual(["-n", "lsof", "-n", "-P", "-a", "-u", "1000", "-Fn"]);
      expect(ok.calls[0]?.maxOutputBytes).toBe(32 * 1024 * 1024);

      for (const badStderr of [
        "lsof: WARNING: can't stat() ext4 file system /work\n      Output information may be incomplete.\n",
        "      Output information may be incomplete.\n",
        `${fuseStderr}\nlsof: WARNING: output may be incomplete\n`,
        "sudo: a password is required\n",
      ]) {
        const bad = makeRunner(badStderr);
        const rejected = yield* WorkspaceMaintenanceService.readLinuxProcessCwds(bad.runner, {
          uid: 1000,
          directScan,
        });
        expect(rejected.available).toBe(false);
        expect(rejected.cwds).toEqual([]);
      }

      const nonZero = makeRunner(fuseStderr, {
        code: 1 as ProcessRunner.ProcessRunOutput["code"],
      });
      const rejectedNonZero = yield* WorkspaceMaintenanceService.readLinuxProcessCwds(
        nonZero.runner,
        {
          uid: 1000,
          directScan,
        },
      );
      expect(rejectedNonZero.available).toBe(false);
    }),
);

it.effect(
  "reads Linux managed-storage preview socket on incomplete /proc, validates strictly, merges direct paths and preserves mounts",
  () =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const dir = yield* fs.makeTempDirectoryScoped({ prefix: "wm-sock-" });
        const socketPath = path.join(dir, "p.sock");

        const directIncomplete = Effect.succeed({
          paths: ["/direct/cwd"],
          inaccessibleFiles: ["/proc/999/fd"],
        });
        const directComplete = Effect.succeed({
          paths: ["/direct/only"],
          inaccessibleFiles: [],
        });

        const calls: Array<Parameters<ProcessRunner.ProcessRunner["Service"]["run"]>[0]> = [];
        const previewRoots = {
          worktrees: "/managed/worktrees",
          scratch: "/managed/scratch",
        } as const;
        const runner: ProcessRunner.ProcessRunner["Service"] = {
          run: (request) => {
            calls.push(request);
            return Effect.succeed({
              code: 1 as ProcessRunner.ProcessRunOutput["code"],
              signal: null,
              stdout: "",
              stderr: "sudo should not be called",
              timedOut: false,
              stdoutTruncated: false,
              stderrTruncated: false,
              stdoutInvalidUtf8: false,
              stderrInvalidUtf8: false,
            });
          },
        };

        let receivedBytes = 0;
        let handler: (socket: NodeNet.Socket) => void = (socket) => {
          socket.end(
            JSON.stringify({
              version: 1,
              uid: 1000,
              worktrees: previewRoots.worktrees,
              scratch: previewRoots.scratch,
              busy: ["/managed/worktrees/prepared/a", "/managed/scratch/b"],
            }),
          );
        };

        const server = yield* Effect.acquireRelease(
          Effect.tryPromise(
            () =>
              new Promise<NodeNet.Server>((resolve, reject) => {
                const srv = NodeNet.createServer((socket) => {
                  socket.on("data", (chunk) => {
                    receivedBytes += chunk.length;
                  });
                  handler(socket);
                });
                srv.once("error", reject);
                srv.listen(socketPath, () => resolve(srv));
              }),
          ),
          (srv) =>
            Effect.promise(
              () =>
                new Promise<void>((resolve) => {
                  srv.close(() => resolve());
                }),
            ),
        );
        expect(server.listening).toBe(true);

        // Complete direct /proc skips the preview socket altogether.
        const complete = yield* WorkspaceMaintenanceService.readLinuxProcessCwds(runner, {
          uid: 1000,
          directScan: directComplete,
          previewSocketPath: path.join(dir, "missing.sock"),
          previewRoots,
        });
        expect(complete).toEqual({
          available: true,
          cwds: ["/direct/only"],
          reason: null,
        });

        // Incomplete direct /proc uses the preview socket, sends nothing, and merges paths.
        const ok = yield* WorkspaceMaintenanceService.readLinuxProcessCwds(runner, {
          uid: 1000,
          directScan: directIncomplete,
          previewSocketPath: socketPath,
          previewRoots,
        });
        expect(ok).toEqual({
          available: true,
          cwds: ["/direct/cwd", "/managed/worktrees/prepared/a", "/managed/scratch/b"],
          reason: null,
        });
        expect(receivedBytes).toBe(0);
        expect(calls).toHaveLength(0);

        // Empty busy list is valid.
        handler = (socket) => {
          socket.end(
            JSON.stringify({
              version: 1,
              uid: 1000,
              worktrees: previewRoots.worktrees,
              scratch: previewRoots.scratch,
              busy: [],
            }),
          );
        };
        const emptyBusy = yield* WorkspaceMaintenanceService.readLinuxProcessCwds(runner, {
          uid: 1000,
          directScan: directIncomplete,
          previewSocketPath: socketPath,
          previewRoots,
        });
        expect(emptyBusy).toEqual({
          available: true,
          cwds: ["/direct/cwd"],
          reason: null,
        });

        // Preserves mountinfo paths via readHostProcessCwds on Linux.
        if (process.platform === "linux") {
          handler = (socket) => {
            socket.end(
              JSON.stringify({
                version: 1,
                uid: 1000,
                worktrees: previewRoots.worktrees,
                scratch: previewRoots.scratch,
                busy: ["/managed/worktrees/mounted"],
              }),
            );
          };
          const withMounts = yield* WorkspaceMaintenanceService.readHostProcessCwds(
            "linux",
            runner,
            {
              previewSocketPath: socketPath,
              previewRoots,
              linuxOptions: {
                uid: 1000,
                directScan: directIncomplete,
              },
            },
          );
          expect(withMounts.available).toBe(true);
          expect(withMounts.cwds).toContain("/direct/cwd");
          expect(withMounts.cwds).toContain("/managed/worktrees/mounted");
          expect(withMounts.cwds).toContain("/");
        }

        // Fails closed when expected previewRoots are absent or mismatched (e.g. alternate --base-dir).
        const missingExpectedRoots = yield* WorkspaceMaintenanceService.readLinuxProcessCwds(
          runner,
          {
            uid: 1000,
            directScan: directIncomplete,
            previewSocketPath: socketPath,
          },
        );
        expect(missingExpectedRoots.available).toBe(false);
        expect(missingExpectedRoots.cwds).toEqual([]);

        // Rejects non-canonical / relative / missing socket paths.
        for (const badSocketPath of [
          "relative.sock",
          "/",
          path.join(dir, "..", "bad.sock"),
          `${socketPath}\0`,
          path.join(dir, "does-not-exist.sock"),
        ]) {
          const rejected = yield* WorkspaceMaintenanceService.readLinuxProcessCwds(runner, {
            uid: 1000,
            directScan: directIncomplete,
            previewSocketPath: badSocketPath,
            previewRoots,
          });
          expect(rejected.available).toBe(false);
          expect(rejected.cwds).toEqual([]);
        }

        // Strictly rejects malformed, mismatched, extra-field, or non-absolute responses.
        const validBase = {
          version: 1,
          uid: 1000,
          worktrees: previewRoots.worktrees,
          scratch: previewRoots.scratch,
          busy: [] as ReadonlyArray<unknown>,
        };
        const badPayloads: ReadonlyArray<string | Buffer> = [
          "",
          "not-json",
          Buffer.from([0xff, 0xfe, 0xfd]),
          "null",
          "[]",
          JSON.stringify({ ...validBase, version: 2 }),
          JSON.stringify({ ...validBase, version: "1" }),
          JSON.stringify({ ...validBase, uid: 1001 }),
          JSON.stringify({ ...validBase, uid: "1000" }),
          JSON.stringify({ ...validBase, uid: 1000.5 }),
          JSON.stringify({ version: 1, uid: 1000, busy: [] }),
          JSON.stringify({ version: 1, uid: 1000, worktrees: previewRoots.worktrees, busy: [] }),
          JSON.stringify({ version: 1, uid: 1000, scratch: previewRoots.scratch, busy: [] }),
          JSON.stringify({ ...validBase, worktrees: "/other/worktrees" }),
          JSON.stringify({ ...validBase, scratch: "/other/scratch" }),
          JSON.stringify({ ...validBase, worktrees: "relative/worktrees" }),
          JSON.stringify({ ...validBase, scratch: "/managed/scratch/" }),
          JSON.stringify({ ...validBase, extra: true }),
          `${JSON.stringify(validBase)}{}`,
          JSON.stringify({ ...validBase, busy: "not-array" }),
          JSON.stringify({ ...validBase, busy: [123] }),
          JSON.stringify({ ...validBase, busy: ["relative/path"] }),
          JSON.stringify({ ...validBase, busy: ["/"] }),
          JSON.stringify({ ...validBase, busy: ["/managed/trailing/"] }),
          JSON.stringify({ ...validBase, busy: ["/managed/../escape"] }),
          JSON.stringify({ ...validBase, busy: ["/managed//double"] }),
          JSON.stringify({ ...validBase, busy: ["/managed/nul\0byte"] }),
        ];
        for (const payload of badPayloads) {
          handler = (socket) => {
            socket.end(payload);
          };
          const rejected = yield* WorkspaceMaintenanceService.readLinuxProcessCwds(runner, {
            uid: 1000,
            directScan: directIncomplete,
            previewSocketPath: socketPath,
            previewRoots,
          });
          expect(rejected.available).toBe(false);
          expect(rejected.cwds).toEqual([]);
        }

        // Fails closed when response exceeds byte limit.
        handler = (socket) => {
          socket.end(
            JSON.stringify({
              ...validBase,
              busy: [`/managed/${"a".repeat(256)}`],
            }),
          );
        };
        const oversized = yield* WorkspaceMaintenanceService.readLinuxProcessCwds(runner, {
          uid: 1000,
          directScan: directIncomplete,
          previewSocketPath: socketPath,
          previewRoots,
          previewSocketMaxBytes: 64,
        });
        expect(oversized.available).toBe(false);
        expect(oversized.cwds).toEqual([]);

        // Fails closed on timeout when server never closes EOF.
        const openSockets: Array<NodeNet.Socket> = [];
        handler = (socket) => {
          openSockets.push(socket);
        };
        const timedOut = yield* WorkspaceMaintenanceService.readLinuxProcessCwds(runner, {
          uid: 1000,
          directScan: directIncomplete,
          previewSocketPath: socketPath,
          previewRoots,
          previewSocketTimeoutMs: 50,
        });
        for (const socket of openSockets) socket.destroy();
        expect(timedOut.available).toBe(false);
        expect(timedOut.cwds).toEqual([]);

        // Never falls back to sudo when previewSocketPath was explicitly opted in.
        expect(calls).toHaveLength(0);
      }),
    ).pipe(Effect.provide(NodeServices.layer)),
);
