import { execFileSync } from "node:child_process";
import { link } from "node:fs/promises";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { DEFAULT_SERVER_SETTINGS, ThreadId } from "@seszat/contracts";
import * as HostProcess from "@seszat/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";

import * as ServerConfig from "../config.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProcessRunner from "../processRunner.ts";
import { SourceRecordingService } from "../sourceRecording/SourceRecordingService.ts";
import { GitVcsDriver, layer as GitVcsDriverLayer } from "../vcs/GitVcsDriver.ts";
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
          VALUES (${name}, NULL, ${name}, 'codex', 'full-access', 'default', ${old}, ${old}, ${JSON.stringify({ workspaceRoot: wt(name), branch: name })})`;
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
          settledAt: at,
          ...(id === "pinned" && { pinnedAt: at }),
          personalStates: { guest: { pinnedAt: id === "personal-pin" ? at : null } },
          ...(id !== "parent" && { lineage: { parentThreadId: "parent" } }),
        };
        yield* sql`INSERT INTO orchestration_v2_projection_threads
          (thread_id, project_id, title, default_provider, runtime_mode, interaction_mode, created_at, updated_at, payload_json)
          VALUES (${id}, NULL, ${id}, 'codex', 'full-access', 'default', ${at}, ${at}, ${JSON.stringify(payload)})`;
      }
      yield* fs.makeDirectory(path.join(folder("git"), ".git"));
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
      expect((yield* restarted({ ...apply, now: now + 31 * 60_000 })).removed).toEqual(["child"]);
      for (const id of ids)
        expect(yield* fs.exists(path.join(folder(id), "data"))).toBe(id !== "child");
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

it.effect("deletes idle worktrees and scratch folders whole only when the settings say so", () =>
  // Catches: a setting that is off deleting personal files, a live, pinned, shared or busy owner
  // losing its folder, and a dry run promising anything but what the next applied run deletes.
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
          VALUES (${id}, NULL, ${`Title ${id}`}, 'codex', 'full-access', 'default', ${ago(hours)}, ${ago(hours)}, ${JSON.stringify({ workspaceRoot, ...payload })})`;
      const running = (id: string) =>
        sql`INSERT INTO orchestration_v2_projection_runs (run_id, thread_id, ordinal, provider, status, requested_at, payload_json)
          VALUES (${`run-${id}`}, ${id}, 1, 'codex', 'running', ${ago(72)}, '{}')`;
      const project = (id: string, workspaceRoot: string) =>
        sql`INSERT INTO projection_projects (project_id, title, workspace_root, scripts_json, created_at, updated_at)
          VALUES (${id}, ${id}, ${workspaceRoot}, '[]', ${ago(72)}, ${ago(72)})`;

      const kept = ["pinned", "running", "queued", "busy", "shared", "recent", "project"];
      for (const place of ["w", "s"] as const) {
        const folder = place === "w" ? wt : scratch;
        for (const name of ["idle", ...kept]) {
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
      // A read-only tree, as Go's module cache writes it.
      const readOnly = path.join(scratch("idle"), "module");
      yield* fs.makeDirectory(readOnly);
      yield* fs.writeFileString(path.join(readOnly, "file"), "data");
      yield* fs.chmod(readOnly, 0o555);
      // The clone behind another thread's live worktree outlives its own idle thread.
      yield* fs.makeDirectory(scratch("source"));
      git(scratch("source"), "clone", "-q", repo, "clone");
      yield* thread("s-source", scratch("source"), 72);
      yield* thread("t-user", path.join(root, "elsewhere"), 2);
      yield* sql`INSERT INTO source_locations (location_id, environment_id, cwd, payload_json, health_json)
        VALUES ('l-linked', 'local', ${wt("linked")}, ${JSON.stringify({ gitCommonDirectory: path.join(scratch("source"), "clone", ".git") })}, '{}')`;
      yield* sql`INSERT INTO conversation_location_attachments (attachment_id, thread_id, location_id, payload_json)
        VALUES ('a-linked', 't-user', 'l-linked', ${JSON.stringify({ role: "working", attachedAt: ago(2) })})`;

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
        ...["idle", "detached", "locked", ...kept].map(wt),
        ...["idle", "unowned", "link", "source", ...kept].map(scratch),
        path.join(root, "outside"),
      ];
      const present = Effect.filter(folders, (folder) => fs.exists(folder));
      const off = { managedOnly: true, retention: { inactiveHours: 48 } };
      const on = {
        managedOnly: true,
        retention: { inactiveHours: 48, discardLocalChanges: true, scratchHours: 48 },
      };

      expect(
        (yield* service.run({ ...off, apply: false })).entries.filter((entry) => entry.removal),
      ).toEqual([]);
      yield* service.run({ ...off, apply: true });
      expect(yield* present).toEqual(folders);

      available = false;
      yield* service.run({ ...on, apply: true });
      expect(yield* present).toEqual(folders);
      available = true;

      const observations = path.join(root, "userdata", "workspace-maintenance.json");
      const before = yield* fs.readFileString(observations).pipe(Effect.option);
      const dry = yield* service.run({ ...on, apply: false, measureMs: 60_000 });
      expect(yield* present).toEqual(folders);
      expect(yield* fs.readFileString(observations).pipe(Effect.option)).toEqual(before);
      const promised = dry.entries.filter((entry) => entry.removal);
      expect(
        promised.map((entry) => [path.relative(root, entry.path), entry.removal?.kind]).toSorted(),
      ).toEqual([
        ["scratch/idle", "scratch"],
        ["worktrees/repo/detached", "worktree"],
        ["worktrees/repo/idle", "worktree"],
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
        ["scratch/idle", false],
        ["worktrees/repo/detached", false],
        ["worktrees/repo/idle", false],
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
