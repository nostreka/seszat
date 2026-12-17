// @effect-diagnostics nodeBuiltinImport:off
import * as NodeChildProcess from "node:child_process";
import * as NodeFSP from "node:fs/promises";
import * as NodeUtil from "node:util";
import type { MaintenanceSectionReport, MaintenanceServerState } from "./MaintenanceContext.ts";

const execute = NodeUtil.promisify(NodeChildProcess.execFile);

export interface SqliteMaintenanceReport extends MaintenanceSectionReport {
  readonly reclaimableBytes: number;
  readonly reclaimedBytes: number;
}

/** VACUUM owns an exclusive connection only while the application's server is offline. */
export async function reclaimSqliteSpace(input: {
  readonly dbPath: string;
  readonly apply: boolean;
  readonly server: MaintenanceServerState;
}): Promise<SqliteMaintenanceReport> {
  const report = (
    status: MaintenanceSectionReport["status"],
    summary: string,
    reclaimableBytes = 0,
    reclaimedBytes = 0,
  ): SqliteMaintenanceReport => ({ status, summary, reclaimableBytes, reclaimedBytes });
  if (input.server.mode === "live") {
    return report(
      "protected",
      "The running server reuses free SQLite pages; file reclamation waits until it is offline.",
    );
  }
  let db: import("node:sqlite").DatabaseSync | undefined;
  try {
    const before = await NodeFSP.stat(input.dbPath);
    // A stale runtime-state file must not authorize VACUUM beside another owner.
    // lsof exit 1 with no output means no open files; every other failure preserves.
    try {
      const open = await execute("lsof", ["-n", "-P", "-t", "--", input.dbPath], {
        timeout: 10_000,
      });
      if (open.stdout.trim())
        return report("protected", "The database is open in another process.");
    } catch (error) {
      if (
        !(
          error instanceof Error &&
          "code" in error &&
          error.code === 1 &&
          "stdout" in error &&
          !String(error.stdout).trim() &&
          "stderr" in error &&
          !String(error.stderr).trim()
        )
      )
        throw error;
    }
    const { DatabaseSync } = await import("node:sqlite");
    db = new DatabaseSync(input.dbPath, { readOnly: !input.apply });
    db.exec("PRAGMA busy_timeout = 0");
    const pages = Number(db.prepare("PRAGMA freelist_count").get()?.freelist_count ?? 0);
    const pageSize = Number(db.prepare("PRAGMA page_size").get()?.page_size ?? 0);
    const reclaimable = pages * pageSize;
    if (!input.apply || reclaimable === 0) {
      return report(
        "completed",
        input.apply
          ? "No free SQLite pages to reclaim."
          : "SQLite reclamation planned; no changes made.",
        reclaimable,
      );
    }
    const capacity = await NodeFSP.statfs(input.dbPath);
    if (capacity.bavail * capacity.bsize < before.size * 2 + 1024 * 1024 * 1024) {
      return report(
        "protected",
        "Insufficient temporary free space for SQLite VACUUM.",
        reclaimable,
      );
    }
    // Retain the exclusive SQLite lock across VACUUM. A racing opener cannot
    // write concurrently, and an already busy database fails without waiting.
    db.exec("PRAGMA locking_mode = EXCLUSIVE; BEGIN EXCLUSIVE; COMMIT;");
    db.exec("VACUUM");
    db.exec("PRAGMA wal_checkpoint(TRUNCATE)");
    db.close();
    db = undefined;
    const after = await NodeFSP.stat(input.dbPath);
    return report(
      "completed",
      "Reclaimed offline SQLite free pages.",
      reclaimable,
      Math.max(0, before.size - after.size),
    );
  } catch (error) {
    if (error instanceof Error && "code" in error && error.code === "ENOENT") {
      return report("protected", "Database or required process inspection tool is unavailable.");
    }
    return report("failed", error instanceof Error ? error.message : String(error));
  } finally {
    db?.close();
  }
}
