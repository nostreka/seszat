// @effect-diagnostics nodeBuiltinImport:off
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodeNet from "node:net";
import * as NodeOS from "node:os";
import * as NodeTimers from "node:timers/promises";
import {
  SourceRecordingError,
  SourceRecordingService,
} from "../sourceRecording/SourceRecordingService.ts";
import { SourceLocationStoreError } from "../sourceRecording/SourceLocationStore.ts";

import { type CheckpointRef, type ManagedRetention, ThreadId } from "@seszat/contracts";
import * as HostProcess from "@seszat/shared/HostProcess";
import * as NodeSqliteClient from "@seszat/shared/nodeSqliteClient";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as SqlClient from "effect/sql/SqlClient";
import { isSqlError } from "effect/sql/SqlError";

import { writeFileStringAtomically } from "@seszat/shared/atomicWrite";
import { ServerConfig } from "../config.ts";
import {
  managedStoreRoot,
  managedViewRefState,
  managedViewRoot,
  readManagedViewRecord,
  removeManagedViewRecord,
  withManagedReferenceLock,
} from "../conversationLocations/ManagedReferencePaths.ts";
import { MANAGED_REFERENCE_MARKER } from "../workspace/ForgePathAccess.ts";
import {
  inspectReferenceFiles,
  otherReferenceClaims,
  verifyReference,
} from "./WorkspaceMaintenanceService.references.ts";
import { scratchFolderRoot } from "../project/ManagedProjectFolders.ts";
import * as ProcessRunner from "../processRunner.ts";
import { threadClosedAt, threadsDiscardingFiles } from "./threadClosedAt.ts";
import { GitVcsDriver, NoGitDownloads, RepositoryHooks } from "../vcs/GitVcsDriver.ts";
import { removeEmptyDirectory } from "../vcs/removeEmptyDirectory.ts";
import { hasWorktreeSubmodules } from "../vcs/worktreeRemoval.ts";
import {
  withCheckpointRestoreReservation,
  withWorkspaceLease,
} from "../workspace/workspaceLease.ts";
import { worktreeDisk } from "../workspace/worktreeDisk.ts";

const SUBAGENT_IDLE_MS = Duration.toMillis(Duration.hours(48));
const SOFT_PRESSURE = 0.75;
const HARD_PRESSURE = 0.85;
const PROCESS_SCAN_TIMEOUT = Duration.seconds(10);
export const MAINTENANCE_PREVIEW_SOCKET_ENV = "SESZAT_MAINTENANCE_PREVIEW_SOCKET";
const PREVIEW_SOCKET_TIMEOUT_MS = Duration.toMillis(PROCESS_SCAN_TIMEOUT);
const PREVIEW_SOCKET_MAX_BYTES = 1024 * 1024;
// Busy Linux desktops exceed 1 MiB of lsof output.
const PRIVILEGED_PROCESS_SCAN_MAX_BYTES = 32 * 1024 * 1024;
// Busy Macs exceed 5 MiB of lsof output.
const MAC_PROCESS_SCAN_MAX_BYTES = 32 * 1024 * 1024;
const MAX_GIT_OUTPUT_BYTES = 4 * 1024 * 1024;
const MAX_LINUX_PROCESSES = 32_768;
const MAX_LINUX_OPEN_FILES = 65_536;
const MAX_WORKSPACE_FILES = 50_000;
const FILE_STAT_BATCH_SIZE = 256;
const SYNC_STAT_BATCH_SIZE = 64;
/** Workspaces a dry run inspects at once. An applying run takes them one by one. */
const PREVIEW_CONCURRENCY = 8;
const MEASURE_CONCURRENCY = 4;
const SCRATCH_DELETE_TIMEOUT = Duration.minutes(30);
/** An idle scratch folder leaves its path in one step, before its contents are deleted. */
const REMOVING_PREFIX = ".removing-";
const GENERATED_CLEAN_TIMEOUT_MS = Duration.toMillis(Duration.minutes(10));
/** An observation made without reading the files, so the next reading is no change by itself. */
const UNREAD_FINGERPRINT = "";
const OBSERVATIONS_FILE_NAME = "workspace-maintenance.json";
const CHECKPOINT_REFS_PREFIX = "refs/t3/orchestration-v2/checkpoints/";
const isSourceRecordingError = Schema.is(SourceRecordingError);
const isSourceLocationStoreError = Schema.is(SourceLocationStoreError);
const SETUP_DONE_MARKERS = [".seszat/setup-done", ".t3/setup-done"];
// Install metadata proves that a package manager created and can rebuild the tree.
const NODE_MODULES_MARKERS = [
  ".modules.yaml",
  ".package-lock.json",
  ".yarn-state.yml",
  ".yarn-integrity",
];
const IGNORED_GENERATED_NAMES = new Set([
  "build",
  "dist",
  "out",
  ".next",
  ".nuxt",
  ".svelte-kit",
  ".turbo",
  ".parcel-cache",
  ".vite",
  ".vite-plus",
]);

// Tools tag directories they can recreate: https://bford.info/cachedir/
const CACHE_TAG_NAME = "CACHEDIR.TAG";
const CACHE_TAG_SIGNATURE = "Signature: 8a477f597d28d172789f06886806bc55";

const WorkspaceObservation = Schema.Struct({
  firstSeenAt: Schema.String,
  lastActivityAt: Schema.String,
  fingerprint: Schema.String,
});

const WorkspaceObservationFile = Schema.Struct({
  version: Schema.Literal(1),
  workspaces: Schema.Record(Schema.String, WorkspaceObservation),
});

type WorkspaceObservation = typeof WorkspaceObservation.Type;
type WorkspaceObservationFile = typeof WorkspaceObservationFile.Type;
const decodeWorkspaceObservationFile = Schema.decodeUnknownEffect(
  Schema.fromJsonString(WorkspaceObservationFile),
);
const encodeWorkspaceObservationFile = Schema.encodeUnknownEffect(
  Schema.fromJsonString(WorkspaceObservationFile),
);

export type WorkspaceMaintenanceStatus =
  | "eligible"
  | "retained"
  | "removed"
  | "missing"
  | "protected"
  | "failed";

export interface WorkspaceMaintenanceOwner {
  readonly kind: "thread" | "external" | "native" | "manual";
  readonly id: string | null;
  readonly state: "active" | "inactive" | "finished" | "deleted" | "unknown";
  readonly updatedAt: string | null;
}

export interface WorkspaceMaintenanceThread {
  readonly threadId: string;
  readonly title: string | null;
  /** The person the thread belongs to; null is the environment owner. */
  readonly ownerSubject: string | null;
}

export interface WorkspaceMaintenanceEntry {
  readonly path: string;
  readonly repositoryRoot: string;
  readonly branch: string | null;
  readonly owner: WorkspaceMaintenanceOwner;
  readonly status: WorkspaceMaintenanceStatus;
  readonly reason: string;
  readonly inactiveSince: string | null;
  readonly logicalBytes?: number;
  readonly generated?: { build: number; dependency: number; complete: boolean };
  /** Dry runs only: what an applying run would delete here, and whose it is. */
  readonly removal?: {
    readonly kind: "worktree" | "scratch" | "generated";
    readonly threads: ReadonlyArray<WorkspaceMaintenanceThread>;
    /** Disk space the removal frees; hard links kept elsewhere free nothing. Null: not measured. */
    readonly bytes: number | null;
    readonly bytesComplete: boolean;
  };
}

export interface WorkspaceMaintenanceReport {
  readonly status: "completed" | "failed";
  readonly apply: boolean;
  readonly scannedRepositories: number;
  readonly idleLogicalBytes?: number;
  /** Private clones, measured separately from checkout entries on storage previews. */
  readonly referenceStoreLogicalBytes?: number;
  readonly entries: ReadonlyArray<WorkspaceMaintenanceEntry>;
  readonly warnings: ReadonlyArray<string>;
}

export interface WorkspaceCleanupResult {
  readonly status: "removed" | "missing" | "retained" | "protected" | "failed";
  readonly workspacePath: string;
  readonly reason: string;
}

export interface CleanupOwnedWorkspaceInput {
  readonly workspacePath: string;
  readonly repositoryRoot: string;
  readonly branch: string | null;
  readonly ownerThreadId: ThreadId;
}

export class WorkspaceMaintenanceError extends Schema.TaggedError<WorkspaceMaintenanceError>()(
  "WorkspaceMaintenanceError",
  {
    operation: Schema.String,
    detail: Schema.String,
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return this.detail;
  }
}
const isWorkspaceMaintenanceError = Schema.is(WorkspaceMaintenanceError);

export interface WorkspaceMaintenanceServiceShape {
  readonly run: (input: {
    readonly apply: boolean;
    /** Background maintenance only owns checkouts inside this Seszat home. */
    readonly managedOnly?: boolean;
    /** Looks only at the managed folders whose threads all gave their files up. */
    readonly discardedOnly?: boolean;
    readonly retention?: ManagedRetention;
    readonly budgetGiB?: number | null | undefined;
    readonly preparing?: string;
    readonly measureGenerated?: boolean;
    /** Dry runs only: how long measuring what would be removed may take. Omitted: not measured. */
    readonly measureMs?: number;
  }) => Effect.Effect<WorkspaceMaintenanceReport, WorkspaceMaintenanceError>;
  readonly cleanupOwnedWorkspace: (
    input: CleanupOwnedWorkspaceInput,
  ) => Effect.Effect<WorkspaceCleanupResult, never>;
}

export class WorkspaceMaintenanceService extends Context.Service<
  WorkspaceMaintenanceService,
  WorkspaceMaintenanceServiceShape
>()("@seszat/server/maintenance/WorkspaceMaintenanceService") {}

interface GitWorktreeRegistration {
  readonly path: string;
  readonly head: string | null;
  readonly branch: string | null;
  readonly bare: boolean;
  readonly prunable: boolean;
  readonly locked: boolean;
}

interface RegisteredWorkspace extends GitWorktreeRegistration {
  readonly repositoryRoot: string;
}

interface WorkspaceFingerprint {
  readonly logicalBytes: number;
  readonly fingerprint: string;
  readonly latestFileActivityMs: number | null;
}

interface ThreadOwnerRow {
  readonly thread_id: string;
  readonly workspace_root: string | null;
  readonly branch: string | null;
  readonly activity_at: string;
  readonly closed_at: string | null;
  readonly deleted_at: string | null;
  readonly has_active_run: number;
  readonly pinned: number;
  readonly title: string | null;
  readonly owner_subject: string | null;
  readonly source: "thread" | "child" | "working" | "reference";
  /** When the folder was attached. Null for the thread's own. */
  readonly attached_at: string | null;
  readonly managed_reference: number;
}

interface ExternalOwnerRow {
  readonly workspace_path: string;
  readonly owner_id: string;
  readonly thread_id: string | null;
  readonly branch: string | null;
  readonly updated_at: string | null;
}

interface ProjectRootRow {
  readonly workspace_root: string;
}

interface GeneratedDataOutcome {
  readonly status: "protected" | "failed";
  readonly reason: string;
  /** Dry runs only: whether the removal would leave no ignored file behind. */
  readonly clearsIgnored?: boolean;
  readonly generated?: { build: number; dependency: number; complete: boolean };
}

interface CheckpointRefRow {
  readonly checkpoint_ref: string | null;
}

export interface ProcessCwdSnapshot {
  readonly available: boolean;
  readonly cwds: ReadonlyArray<string>;
  readonly reason: string | null;
}

interface LinuxDirectProcessSnapshot {
  readonly paths: ReadonlyArray<string>;
  readonly inaccessibleFiles: ReadonlyArray<string>;
}

interface WorkspaceOwnerRecord extends WorkspaceMaintenanceOwner {
  readonly branch: string | null;
  readonly threadId: ThreadId | null;
  readonly active: boolean;
  readonly pinned?: boolean;
  /** Closed for good: its files have no waiting time. */
  readonly discards?: boolean;
  readonly source?: ThreadOwnerRow["source"];
  readonly title?: string | null;
  readonly ownerSubject?: string | null;
}

function parseWorktreeRegistrations(output: string): ReadonlyArray<GitWorktreeRegistration> {
  const registrations: Array<GitWorktreeRegistration> = [];
  let current: {
    path: string;
    head: string | null;
    branch: string | null;
    bare: boolean;
    prunable: boolean;
    locked: boolean;
  } | null = null;

  const flush = () => {
    if (current !== null) registrations.push(current);
    current = null;
  };

  for (const field of output.split("\0")) {
    if (field.startsWith("worktree ")) {
      flush();
      current = {
        path: field.slice("worktree ".length),
        head: null,
        branch: null,
        bare: false,
        prunable: false,
        locked: false,
      };
      continue;
    }
    if (current === null) continue;
    if (field.startsWith("HEAD ")) current.head = field.slice("HEAD ".length);
    else if (field.startsWith("branch refs/heads/")) {
      current.branch = field.slice("branch refs/heads/".length);
    } else if (field === "bare") current.bare = true;
    else if (field === "locked" || field.startsWith("locked ")) current.locked = true;
    else if (field === "prunable" || field.startsWith("prunable ")) current.prunable = true;
  }
  flush();
  return registrations;
}

/**
 * Stats a few files, null for a missing one. Sweeps read millions, where a promise per file costs
 * several times the work itself; the turn of the event loop first keeps the server responsive.
 */
async function statFiles(files: ReadonlyArray<string>) {
  await NodeTimers.setImmediate();
  return files.map((file) => {
    try {
      return NodeFS.lstatSync(file, { bigint: true });
    } catch (cause) {
      if (
        cause instanceof Error &&
        "code" in cause &&
        (cause.code === "ENOENT" || cause.code === "ENOTDIR")
      )
        return null;
      throw cause;
    }
  });
}

/** An empty, `.` or `..` segment, or a trailing slash: the path has to be resolved first. */
const UNRESOLVED_PATH = /\/\.{0,2}(?:\/|$)/u;

const optional = async <A>(read: Promise<A>, missing: A) => {
  try {
    return await read;
  } catch (cause) {
    // ENOTDIR: `.git` is a file in a worktree or submodule, whose repository is elsewhere.
    if (
      cause instanceof Error &&
      "code" in cause &&
      (cause.code === "ENOENT" || cause.code === "ENOTDIR")
    )
      return missing;
    throw cause;
  }
};

// Check a single Git directory so temp retention can reuse its own exhaustive, no-follow walk.
export async function externalWorktree(
  path: Path.Path,
  repository: string,
  folder: string,
  gone: ReadonlyArray<string> = [],
) {
  const worktrees = path.join(repository, "worktrees");
  const info = await optional(NodeFSP.lstat(worktrees), null);
  if (!info) return null;
  if (!info.isDirectory()) throw new Error("Cannot inspect Git worktree registrations.");
  for (const name of await NodeFSP.readdir(worktrees)) {
    const admin = path.join(worktrees, name);
    const registration = path.join(admin, "gitdir");
    if (
      !(await NodeFSP.lstat(admin)).isDirectory() ||
      !(await NodeFSP.lstat(registration)).isFile()
    )
      throw new Error("Cannot inspect Git worktree registration.");
    const gitdir = (await NodeFSP.readFile(registration, "utf8")).trim();
    if (!gitdir) throw new Error("Empty Git worktree registration.");
    const link = path.resolve(admin, gitdir);
    if ([folder, ...gone].some((root) => isWithinPath(path, link, root))) continue;
    if ((await optional(NodeFSP.lstat(link), null)) !== null) return path.dirname(link);
  }
  return null;
}

function isWithinPath(pathService: Path.Path, candidate: string, root: string): boolean {
  // A sweep compares every folder with every open file, where `relative` would dominate it.
  if (
    pathService.sep === "/" &&
    candidate.startsWith("/") &&
    root.startsWith("/") &&
    !UNRESOLVED_PATH.test(candidate) &&
    !UNRESOLVED_PATH.test(root)
  )
    return candidate === root || candidate.startsWith(`${root}/`);
  const relative = pathService.relative(root, candidate);
  return relative === "" || (!relative.startsWith("..") && !pathService.isAbsolute(relative));
}

function timestampMs(value: string | null): number | null {
  if (value === null) return null;
  const parsed = Date.parse(value);
  return Number.isFinite(parsed) ? parsed : null;
}

function latestTimestamp(values: ReadonlyArray<string | null>): string | null {
  let latest: { readonly value: string; readonly epoch: number } | null = null;
  for (const value of values) {
    const epoch = timestampMs(value);
    if (value !== null && epoch !== null && (latest === null || epoch > latest.epoch)) {
      latest = { value, epoch };
    }
  }
  return latest?.value ?? null;
}

export function processUsesWorkspace(
  pathService: Path.Path,
  processPaths: ReadonlyArray<string>,
  workspacePath: string,
): boolean {
  return processPaths.some(
    (reference) =>
      (pathService.isAbsolute(reference) && isWithinPath(pathService, reference, workspacePath)) ||
      reference.includes(`${workspacePath}${pathService.sep}`),
  );
}

const LINUX_FUSE_LSOF_WARNING = /^lsof: WARNING: can't stat\(\) fuse(?:\.\S+)? file system \/.*$/u;
const LSOF_INCOMPLETE_CONTINUATION = /^\s+Output information may be incomplete\.$/u;

// Root cannot stat() unprivileged user FUSE mounts (e.g. gvfs, xdg-document-portal).
// lsof still inspects /proc/<pid> completely and exits 0; mountinfo protects mounts separately.
const stripBenignLinuxLsofWarnings = (stderr: string): string => {
  const lines = stderr.split(/\r?\n/u);
  const remaining: Array<string> = [];
  for (let i = 0; i < lines.length; i += 1) {
    const line = lines[i]!;
    if (LINUX_FUSE_LSOF_WARNING.test(line)) {
      if (i + 1 < lines.length && LSOF_INCOMPLETE_CONTINUATION.test(lines[i + 1]!)) {
        i += 1;
      }
      continue;
    }
    remaining.push(line);
  }
  return remaining.join("\n");
};

const isCompleteScan = (output: ProcessRunner.ProcessRunOutput, stderr = output.stderr) =>
  output.code === 0 &&
  !output.timedOut &&
  !output.stdoutTruncated &&
  !output.stderrTruncated &&
  !output.stdoutInvalidUtf8 &&
  !output.stderrInvalidUtf8 &&
  stderr.trim().length === 0;

const scanLinuxProc = (ownUid: number) => {
  const processFailure = (detail: string, cause?: unknown) =>
    new WorkspaceMaintenanceError({
      operation: "process-scan",
      detail,
      ...(cause === undefined ? {} : { cause }),
    });
  return Effect.tryPromise({
    try: async (): Promise<LinuxDirectProcessSnapshot> => {
      const entries = await NodeFSP.readdir("/proc", { withFileTypes: true });
      const processes = entries.filter((entry) => entry.isDirectory() && /^\d+$/u.test(entry.name));
      if (processes.length > MAX_LINUX_PROCESSES) {
        throw processFailure(`Process scan exceeded ${String(MAX_LINUX_PROCESSES)} entries.`);
      }
      const paths: Array<string> = [];
      const inaccessibleFiles: Array<string> = [];
      let openFileCount = 0;

      const isExited = (cause: unknown) =>
        cause instanceof Error &&
        "code" in cause &&
        (cause.code === "ENOENT" || cause.code === "ESRCH");
      const isPermissionDenied = (cause: unknown) =>
        cause instanceof Error &&
        "code" in cause &&
        (cause.code === "EACCES" || cause.code === "EPERM");
      const readLink = async (linkPath: string) => {
        try {
          const target = await NodeFSP.readlink(linkPath);
          if (target.startsWith("/")) paths.push(target);
        } catch (cause) {
          if (isPermissionDenied(cause)) inaccessibleFiles.push(linkPath);
          else if (!isExited(cause)) throw processFailure(`Could not read ${linkPath}.`, cause);
        }
      };

      for (const entry of processes) {
        const processRoot = `/proc/${entry.name}`;
        let processStat: Awaited<ReturnType<typeof NodeFSP.stat>>;
        try {
          processStat = await NodeFSP.stat(processRoot);
        } catch (cause) {
          if (isExited(cause)) continue;
          throw processFailure(`Could not inspect ${processRoot}.`, cause);
        }
        if (processStat.uid !== ownUid) continue;

        await readLink(`${processRoot}/cwd`);
        await readLink(`${processRoot}/exe`);
        try {
          const argv = await NodeFSP.readFile(`${processRoot}/cmdline`);
          for (const argument of argv.toString("utf8").split("\0")) {
            if (argument.length > 0) paths.push(argument);
          }
        } catch (cause) {
          if (!isExited(cause)) {
            throw processFailure(`Could not read ${processRoot}/cmdline.`, cause);
          }
        }

        let descriptors: ReadonlyArray<string>;
        try {
          descriptors = await NodeFSP.readdir(`${processRoot}/fd`);
        } catch (cause) {
          if (isExited(cause)) continue;
          if (isPermissionDenied(cause)) {
            inaccessibleFiles.push(`${processRoot}/fd`);
            continue;
          }
          throw processFailure(`Could not inspect ${processRoot}/fd.`, cause);
        }
        openFileCount += descriptors.length;
        if (openFileCount > MAX_LINUX_OPEN_FILES) {
          throw processFailure(`Open-file scan exceeded ${String(MAX_LINUX_OPEN_FILES)} entries.`);
        }
        for (const descriptor of descriptors) {
          await readLink(`${processRoot}/fd/${descriptor}`);
        }
      }
      return { paths, inaccessibleFiles };
    },
    catch: (cause) =>
      isWorkspaceMaintenanceError(cause)
        ? cause
        : processFailure("Linux process inspection failed.", cause),
  });
};

export interface LinuxPreviewRoots {
  readonly worktrees: string;
  readonly scratch: string;
}

const isCanonicalAbsolutePath = (value: string) =>
  value.startsWith("/") && !value.includes("\0") && !UNRESOLVED_PATH.test(value);

const readLinuxPreviewSocket = (
  socketPath: string,
  ownUid: number,
  expectedRoots: LinuxPreviewRoots | undefined,
  options?: {
    readonly timeoutMs?: number;
    readonly maxBytes?: number;
  },
) =>
  Effect.gen(function* () {
    if (!isCanonicalAbsolutePath(socketPath)) {
      return {
        available: false,
        cwds: [],
        reason: `${MAINTENANCE_PREVIEW_SOCKET_ENV} must be a canonical absolute socket path.`,
      } satisfies ProcessCwdSnapshot;
    }
    if (
      expectedRoots === undefined ||
      !isCanonicalAbsolutePath(expectedRoots.worktrees) ||
      !isCanonicalAbsolutePath(expectedRoots.scratch)
    ) {
      return {
        available: false,
        cwds: [],
        reason: "Managed preview roots could not be resolved.",
      } satisfies ProcessCwdSnapshot;
    }
    const timeoutMs = options?.timeoutMs ?? PREVIEW_SOCKET_TIMEOUT_MS;
    const maxBytes = options?.maxBytes ?? PREVIEW_SOCKET_MAX_BYTES;
    const raw = yield* Effect.callback<Buffer, Error>((resume) => {
      const socket = NodeNet.createConnection({ path: socketPath });
      const chunks: Array<Buffer> = [];
      let totalBytes = 0;
      let ended = false;
      let settled = false;
      const finish = (
        result:
          | { readonly ok: true; readonly data: Buffer }
          | { readonly ok: false; readonly error: Error },
      ) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        socket.destroy();
        if (result.ok) resume(Effect.succeed(result.data));
        else resume(Effect.fail(result.error));
      };
      const timer = setTimeout(() => {
        finish({
          ok: false,
          error: new Error("Maintenance preview socket timed out."),
        });
      }, timeoutMs);
      socket.on("data", (chunk) => {
        const buffer = typeof chunk === "string" ? Buffer.from(chunk, "utf8") : chunk;
        totalBytes += buffer.length;
        if (totalBytes > maxBytes) {
          finish({
            ok: false,
            error: new Error("Maintenance preview socket response exceeded its size limit."),
          });
          return;
        }
        chunks.push(buffer);
      });
      socket.on("end", () => {
        ended = true;
        finish({ ok: true, data: Buffer.concat(chunks) });
      });
      socket.on("error", (error) => {
        finish({ ok: false, error });
      });
      socket.on("close", () => {
        if (!ended) {
          finish({
            ok: false,
            error: new Error("Maintenance preview socket closed before EOF."),
          });
        }
      });
      return Effect.sync(() => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        socket.destroy();
      });
    }).pipe(Effect.result);
    if (raw._tag === "Failure") {
      return {
        available: false,
        cwds: [],
        reason: `Maintenance preview socket failed: ${raw.failure.message}`,
      } satisfies ProcessCwdSnapshot;
    }
    let parsed: unknown;
    try {
      const text = new TextDecoder("utf-8", { fatal: true }).decode(raw.success);
      parsed = JSON.parse(text);
    } catch {
      return {
        available: false,
        cwds: [],
        reason: "Maintenance preview socket returned invalid UTF-8 or JSON.",
      } satisfies ProcessCwdSnapshot;
    }
    if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
      return {
        available: false,
        cwds: [],
        reason: "Maintenance preview socket returned a malformed response.",
      } satisfies ProcessCwdSnapshot;
    }
    const record = parsed as Record<string, unknown>;
    const keys = Object.keys(record);
    if (
      keys.length !== 5 ||
      !Object.hasOwn(record, "version") ||
      !Object.hasOwn(record, "uid") ||
      !Object.hasOwn(record, "worktrees") ||
      !Object.hasOwn(record, "scratch") ||
      !Object.hasOwn(record, "busy")
    ) {
      return {
        available: false,
        cwds: [],
        reason: "Maintenance preview socket returned unexpected response fields.",
      } satisfies ProcessCwdSnapshot;
    }
    if (record.version !== 1) {
      return {
        available: false,
        cwds: [],
        reason: "Maintenance preview socket returned an unsupported response version.",
      } satisfies ProcessCwdSnapshot;
    }
    if (typeof record.uid !== "number" || !Number.isInteger(record.uid) || record.uid !== ownUid) {
      return {
        available: false,
        cwds: [],
        reason: "Maintenance preview socket returned a mismatched UID.",
      } satisfies ProcessCwdSnapshot;
    }
    if (
      typeof record.worktrees !== "string" ||
      typeof record.scratch !== "string" ||
      !isCanonicalAbsolutePath(record.worktrees) ||
      !isCanonicalAbsolutePath(record.scratch)
    ) {
      return {
        available: false,
        cwds: [],
        reason: "Maintenance preview socket returned invalid managed root paths.",
      } satisfies ProcessCwdSnapshot;
    }
    if (record.worktrees !== expectedRoots.worktrees || record.scratch !== expectedRoots.scratch) {
      return {
        available: false,
        cwds: [],
        reason: "Maintenance preview socket roots do not match this preview's managed roots.",
      } satisfies ProcessCwdSnapshot;
    }
    if (!Array.isArray(record.busy) || record.busy.length > MAX_LINUX_OPEN_FILES) {
      return {
        available: false,
        cwds: [],
        reason: "Maintenance preview socket returned an invalid busy path list.",
      } satisfies ProcessCwdSnapshot;
    }
    const busy: Array<string> = [];
    for (const entry of record.busy) {
      if (typeof entry !== "string" || !isCanonicalAbsolutePath(entry)) {
        return {
          available: false,
          cwds: [],
          reason: "Maintenance preview socket returned a non-absolute or invalid busy path.",
        } satisfies ProcessCwdSnapshot;
      }
      busy.push(entry);
    }
    return {
      available: true,
      cwds: busy,
      reason: null,
    } satisfies ProcessCwdSnapshot;
  });

export const readLinuxProcessCwds = Effect.fn("WorkspaceMaintenance.readLinuxProcessCwds")(
  function* (
    runner: ProcessRunner.ProcessRunner["Service"],
    options?: {
      readonly uid?: number;
      readonly directScan?: Effect.Effect<LinuxDirectProcessSnapshot, WorkspaceMaintenanceError>;
      readonly previewSocketPath?: string;
      readonly previewRoots?: LinuxPreviewRoots;
      readonly previewSocketTimeoutMs?: number;
      readonly previewSocketMaxBytes?: number;
    },
  ) {
    const ownUid = options?.uid ?? process.getuid?.();
    if (ownUid === undefined) {
      return {
        available: false,
        cwds: [],
        reason: "The current process UID is unavailable.",
      } satisfies ProcessCwdSnapshot;
    }
    const direct = yield* (options?.directScan ?? scanLinuxProc(ownUid)).pipe(Effect.result);
    if (direct._tag === "Failure") {
      return {
        available: false,
        cwds: [],
        reason: `Linux process path scan failed: ${direct.failure.message}`,
      } satisfies ProcessCwdSnapshot;
    }
    if (direct.success.inaccessibleFiles.length === 0) {
      return {
        available: true,
        cwds: direct.success.paths,
        reason: null,
      } satisfies ProcessCwdSnapshot;
    }

    if (options?.previewSocketPath !== undefined) {
      const preview = yield* readLinuxPreviewSocket(
        options.previewSocketPath,
        ownUid,
        options.previewRoots,
        {
          ...(options.previewSocketTimeoutMs !== undefined
            ? { timeoutMs: options.previewSocketTimeoutMs }
            : {}),
          ...(options.previewSocketMaxBytes !== undefined
            ? { maxBytes: options.previewSocketMaxBytes }
            : {}),
        },
      );
      if (!preview.available) return preview;
      return {
        available: true,
        cwds: [...direct.success.paths, ...preview.cwds],
        reason: null,
      } satisfies ProcessCwdSnapshot;
    }

    const privileged = yield* runner
      .run({
        command: "sudo",
        args: ["-n", "lsof", "-n", "-P", "-a", "-u", String(ownUid), "-Fn"],
        timeout: PROCESS_SCAN_TIMEOUT,
        maxOutputBytes: PRIVILEGED_PROCESS_SCAN_MAX_BYTES,
      })
      .pipe(Effect.option);
    if (Option.isNone(privileged)) {
      return {
        available: false,
        cwds: [],
        reason:
          "Linux process path scan requires a complete passwordless sudo lsof fallback, but it was unavailable or incomplete.",
      } satisfies ProcessCwdSnapshot;
    }
    const output = privileged.value;
    if (!isCompleteScan(output, stripBenignLinuxLsofWarnings(output.stderr))) {
      return {
        available: false,
        cwds: [],
        reason:
          "Linux process path scan requires a complete passwordless sudo lsof fallback, but it was unavailable or incomplete.",
      } satisfies ProcessCwdSnapshot;
    }

    const lines = output.stdout.split("\n").filter((line) => line.length > 0);
    const privilegedPaths = lines
      .filter((line) => line.startsWith("n"))
      .map((line) => line.slice(1));
    if (
      lines.some((line) => !/^[pfn]/u.test(line)) ||
      privilegedPaths.length > MAX_LINUX_OPEN_FILES
    ) {
      return {
        available: false,
        cwds: [],
        reason: "Privileged Linux process path output was malformed or exceeded its entry limit.",
      } satisfies ProcessCwdSnapshot;
    }
    return {
      available: true,
      cwds: [...direct.success.paths, ...privilegedPaths],
      reason: null,
    } satisfies ProcessCwdSnapshot;
  },
);

const readMacProcessCwds = Effect.fn("WorkspaceMaintenance.readMacProcessCwds")(function* (
  runner: ProcessRunner.ProcessRunner["Service"],
) {
  const ownUid = process.getuid?.();
  if (ownUid === undefined) {
    return {
      available: false,
      cwds: [],
      reason: "The current process UID is unavailable.",
    } satisfies ProcessCwdSnapshot;
  }
  const scan = (command: string, args: ReadonlyArray<string>) =>
    runner
      .run({
        command,
        args,
        timeout: PROCESS_SCAN_TIMEOUT,
        maxOutputBytes: MAC_PROCESS_SCAN_MAX_BYTES,
      })
      .pipe(
        Effect.map((output) =>
          isCompleteScan(output)
            ? { stdout: output.stdout, problem: null }
            : { stdout: "", problem: `${command} returned an error or incomplete output.` },
        ),
        Effect.catch((error) => Effect.succeed({ stdout: "", problem: error.message })),
      );
  const [openFiles, commands] = yield* Effect.all([
    scan("lsof", ["-n", "-P", "-u", String(ownUid), "-Fn"]),
    scan("ps", ["-axo", "uid=,command="]),
  ]);
  const problem = openFiles.problem ?? commands.problem;
  if (problem !== null) {
    return {
      available: false,
      cwds: [],
      reason: `macOS process path scan was unavailable or incomplete: ${problem}`,
    } satisfies ProcessCwdSnapshot;
  }
  return {
    available: true,
    cwds: [
      ...openFiles.stdout
        .split("\n")
        .filter((line) => line.startsWith("n/"))
        .map((line) => line.slice(1)),
      ...commands.stdout.split("\n").flatMap((line) => {
        const match = /^\s*(\d+)\s+(.*)$/u.exec(line);
        return match?.[1] === String(ownUid) && match[2] !== undefined ? [match[2]] : [];
      }),
    ],
    reason: null,
  } satisfies ProcessCwdSnapshot;
});

export const readHostProcessCwds = Effect.fn("WorkspaceMaintenance.readHostProcessCwds")(function* (
  platform: NodeJS.Platform,
  runner: ProcessRunner.ProcessRunner["Service"],
  options?: {
    readonly previewSocketPath?: string;
    readonly previewRoots?: LinuxPreviewRoots;
    readonly linuxOptions?: {
      readonly uid?: number;
      readonly directScan?: Effect.Effect<LinuxDirectProcessSnapshot, WorkspaceMaintenanceError>;
      readonly previewSocketTimeoutMs?: number;
      readonly previewSocketMaxBytes?: number;
    };
  },
) {
  if (platform === "linux" || platform === "darwin") {
    const snapshot = yield* platform === "linux"
      ? readLinuxProcessCwds(runner, {
          ...options?.linuxOptions,
          ...(options?.previewSocketPath !== undefined
            ? { previewSocketPath: options.previewSocketPath }
            : {}),
          ...(options?.previewRoots !== undefined ? { previewRoots: options.previewRoots } : {}),
        })
      : readMacProcessCwds(runner);
    if (!snapshot.available) return snapshot;
    // A nested mount protects its containing workspace just like an open file.
    // Device numbers alone miss Linux bind mounts.
    const unavailable = {
      available: false,
      cwds: [],
      reason: "Mount paths could not be verified.",
    };
    const mounts: string[] = [];
    if (platform === "linux") {
      const info = yield* Effect.tryPromise(() =>
        NodeFSP.readFile("/proc/self/mountinfo", "utf8"),
      ).pipe(Effect.option);
      if (Option.isNone(info)) return unavailable;
      for (const line of info.value.trimEnd().split("\n")) {
        const field = line.split(" ")[4];
        if (!field?.startsWith("/")) return unavailable;
        mounts.push(
          field.replace(/\\([0-7]{3})/g, (_, octal: string) =>
            String.fromCharCode(Number.parseInt(octal, 8)),
          ),
        );
      }
    } else {
      const result = yield* runner
        .run({
          command: "/sbin/mount",
          args: [],
          timeout: PROCESS_SCAN_TIMEOUT,
          maxOutputBytes: MAX_GIT_OUTPUT_BYTES,
        })
        .pipe(Effect.option);
      if (Option.isNone(result) || !isCompleteScan(result.value)) return unavailable;
      for (const line of result.value.stdout.trimEnd().split("\n")) {
        const point = /^.+? on (\/.*) \([^()]+\)$/.exec(line)?.[1];
        if (!point) return unavailable;
        mounts.push(point);
      }
    }
    return { ...snapshot, cwds: [...snapshot.cwds, ...mounts] };
  }
  return {
    available: false,
    cwds: [],
    reason: `Process cwd protection is not implemented on ${platform}.`,
  } satisfies ProcessCwdSnapshot;
});

export const make = Effect.fn("WorkspaceMaintenanceService.make")(function* (options?: {
  readonly homeDir?: string;
  readonly nowMs?: Effect.Effect<number>;
  readonly processCwds?: Effect.Effect<ProcessCwdSnapshot>;
  readonly previewSocketPath?: string;
  readonly disk?: ReturnType<typeof worktreeDisk>;
}) {
  const sql = yield* SqlClient.SqlClient;
  const sources = yield* SourceRecordingService;
  const git = yield* GitVcsDriver;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const config = yield* ServerConfig;
  const processRunner = yield* ProcessRunner.ProcessRunner;
  const platform = yield* HostProcess.Platform;
  const nowMs = options?.nowMs ?? Clock.currentTimeMillis;
  const processCwds = options?.processCwds ?? readHostProcessCwds(platform, processRunner);
  const disk = options?.disk ?? worktreeDisk(config.worktreesDir, path);
  const observationsPath = path.join(config.stateDir, OBSERVATIONS_FILE_NAME);
  const homeDir = options?.homeDir ?? NodeOS.homedir();
  const realPathOr = (target: string) =>
    fs.realPath(target).pipe(Effect.orElseSucceed(() => path.resolve(target)));
  // Git and processes name the real folder, which a symlink may keep on another disk.
  const managedRoot = yield* realPathOr(config.worktreesDir);
  const configuredRoot = path.resolve(config.worktreesDir);
  const configuredScratchRoot = scratchFolderRoot(config.baseDir, path);
  const previewProcessCwds =
    options?.processCwds ??
    (options?.previewSocketPath !== undefined
      ? Effect.flatMap(realPathOr(configuredScratchRoot), (scratchRoot) =>
          readHostProcessCwds(platform, processRunner, {
            previewSocketPath: options.previewSocketPath!,
            previewRoots: {
              worktrees: managedRoot,
              scratch: scratchRoot,
            },
          }),
        )
      : processCwds);
  const views = managedViewRoot(managedRoot);
  const stores = managedStoreRoot(yield* realPathOr(config.baseDir));
  const isReferencePath = (folder: string) =>
    isWithinPath(path, folder, views) || isWithinPath(path, folder, stores);
  const moved = (from: string, to: string) => (folder: string) =>
    isWithinPath(path, folder, from) ? path.join(to, path.relative(from, folder)) : folder;
  const realWorktree = moved(configuredRoot, managedRoot);
  const configuredWorktree = moved(managedRoot, configuredRoot);
  /** Threads, terminals and worktree recovery name a worktree by either of these paths. */
  const worktreeSpellings = (folder: string) => {
    const real = realWorktree(path.resolve(folder));
    return [...new Set([real, configuredWorktree(real)])];
  };
  const nativeRoots = [
    path.join(homeDir, ".codex", "worktrees"),
    path.join(homeDir, ".seszat", "worktrees"),
  ];

  const fail = (operation: string, detail: string, cause?: unknown) =>
    new WorkspaceMaintenanceError({
      operation,
      detail,
      ...(cause === undefined ? {} : { cause }),
    });

  // A dry run takes minutes, and a sweep that has to free space must not wait for it. It lets the
  // sweep in between two workspaces, so neither mistakes the other's Git for work in a folder.
  const admission = yield* Semaphore.make(1);
  const activity = yield* Semaphore.make(PREVIEW_CONCURRENCY);
  const previewStep = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    admission.withPermit(Effect.void).pipe(Effect.andThen(activity.withPermit(effect)));

  const executeGit = (cwd: string, args: ReadonlyArray<string>, operation: string) =>
    git.execute({ operation, cwd, args, maxOutputBytes: MAX_GIT_OUTPUT_BYTES });

  const pathExists = (candidate: string) =>
    fs.exists(candidate).pipe(Effect.orElseSucceed(() => false));

  const scanCheckoutRoot = Effect.fn("WorkspaceMaintenance.scanCheckoutRoot")(function* (
    root: string,
    maxDepth: number,
    warnings: Array<string>,
  ) {
    const checkouts: Array<string> = [];
    const queue: Array<{ readonly directory: string; readonly depth: number }> = [
      { directory: root, depth: 0 },
    ];
    while (queue.length > 0) {
      const current = queue.shift()!;
      // Private references are discovered from the registry, never from a Git checkout.
      if (isReferencePath(current.directory)) continue;
      const info = yield* Effect.tryPromise(() => NodeFSP.lstat(current.directory)).pipe(
        Effect.option,
      );
      if (Option.isNone(info) || !info.value.isDirectory()) continue;
      if (yield* pathExists(path.join(current.directory, ".git"))) {
        checkouts.push(current.directory);
        continue;
      }
      if (current.depth >= maxDepth) continue;
      const entries = yield* fs.readDirectory(current.directory).pipe(
        Effect.catch((cause) => {
          warnings.push(`Could not inspect work root ${current.directory}: ${cause.message}`);
          return Effect.succeed<ReadonlyArray<string>>([]);
        }),
      );
      for (const entry of entries) {
        queue.push({ directory: path.join(current.directory, entry), depth: current.depth + 1 });
      }
    }
    return checkouts;
  });

  const readProjectRoots = Effect.fn("WorkspaceMaintenance.readProjectRoots")(function* () {
    const rows = yield* sql<ProjectRootRow>`
      SELECT workspace_root
      FROM projection_projects
      WHERE workspace_root <> ''
    `;
    return yield* Effect.forEach(rows, (row) => realPathOr(row.workspace_root), {
      concurrency: FILE_STAT_BATCH_SIZE,
    });
  });

  const discoverWorkspaces = Effect.fn("WorkspaceMaintenance.discoverWorkspaces")(function* (
    managedOnly: boolean,
    /** Only the worktrees these folders are in. */
    only?: ReadonlyArray<string>,
  ) {
    const warnings: Array<string> = [];
    const projectRoots = managedOnly ? [] : yield* readProjectRoots();
    const checkoutStarts = new Set(projectRoots);
    for (const projectRoot of projectRoots) {
      for (const checkout of yield* scanCheckoutRoot(path.dirname(projectRoot), 1, warnings)) {
        checkoutStarts.add(checkout);
      }
    }
    for (const folder of only ?? []) checkoutStarts.add(folder);
    for (const root of only !== undefined
      ? []
      : [
          managedRoot,
          ...(managedOnly
            ? []
            : [...nativeRoots, path.join(homeDir, ".local", "share", "agent-worktrees")]),
        ]) {
      for (const checkout of yield* scanCheckoutRoot(root, 2, warnings)) {
        checkoutStarts.add(checkout);
      }
    }

    const repositories = new Map<string, ReadonlyArray<GitWorktreeRegistration>>();
    const seenWorktreePaths = new Set<string>();
    for (const start of checkoutStarts) {
      const resolvedStart = path.resolve(start);
      if (isReferencePath(resolvedStart) || seenWorktreePaths.has(resolvedStart)) continue;
      const listed = yield* executeGit(
        start,
        ["worktree", "list", "--porcelain", "-z"],
        "workspace.maintenance.list-worktrees",
      ).pipe(Effect.option);
      if (Option.isNone(listed) || listed.value.stdoutTruncated) continue;
      const registrations = parseWorktreeRegistrations(listed.value.stdout);
      seenWorktreePaths.add(resolvedStart);
      for (const registration of registrations) {
        seenWorktreePaths.add(path.resolve(registration.path));
      }
      const primary = registrations[0];
      if (primary === undefined || primary.bare || isReferencePath(path.resolve(primary.path)))
        continue;
      repositories.set(path.resolve(primary.path), registrations);
    }

    const workspaces: Array<RegisteredWorkspace> = [];
    for (const [repositoryRoot, registrations] of repositories) {
      for (const registration of registrations.slice(1)) {
        if (
          registration.bare ||
          registration.locked ||
          isReferencePath(path.resolve(registration.path))
        )
          continue;
        if (only?.every((folder) => !isWithinPath(path, folder, path.resolve(registration.path))))
          continue;
        if (managedOnly) {
          if (!isWithinPath(path, registration.path, managedRoot)) continue;
          const real = yield* fs.realPath(registration.path).pipe(Effect.option);
          if (Option.isNone(real) || real.value !== path.resolve(registration.path)) continue;
        }
        workspaces.push({
          ...registration,
          path: path.resolve(registration.path),
          repositoryRoot,
        });
      }
    }
    return { repositories: repositories.size, workspaces, warnings };
  });

  const readOwners = Effect.fn("WorkspaceMaintenance.readOwners")(function* (
    referenceSince?: string,
  ) {
    const pinned = sql`(json_extract(thread.payload_json, '$.pinnedAt') IS NOT NULL
      OR EXISTS (SELECT 1 FROM json_each(thread.payload_json, '$.personalStates') AS person
        WHERE json_extract(person.value, '$.pinnedAt') IS NOT NULL))`;
    const closedAt = threadClosedAt(sql, "thread.thread_id");
    // This scans every thread. On the writer it would hold up all running turns.
    const [threadRows, externalRows, discardingRows] = yield* Effect.all([
      sql<ThreadOwnerRow>`
        SELECT
          thread.thread_id,
          json_extract(thread.payload_json, '$.workspaceRoot') AS workspace_root,
          json_extract(thread.payload_json, '$.branch') AS branch,
          MAX(
            thread.created_at, thread.updated_at,
            COALESCE(thread.deleted_at, thread.created_at),
            COALESCE(${closedAt}, thread.created_at),
            COALESCE(json_extract(thread.payload_json, '$.lastVisitedAt'), thread.created_at),
            COALESCE((
              SELECT MAX(COALESCE(run.completed_at, run.requested_at))
              FROM orchestration_v2_projection_runs AS run
              WHERE run.thread_id = thread.thread_id
            ), thread.created_at)
          ) AS activity_at,
          ${closedAt} AS closed_at,
          thread.deleted_at,
          ${pinned} AS pinned,
          thread.title,
          json_extract(thread.payload_json, '$.ownerSubject') AS owner_subject,
          EXISTS (
            SELECT 1
            FROM orchestration_v2_projection_runs AS run
            WHERE run.thread_id = thread.thread_id
              AND run.status IN ('queued', 'preparing', 'starting', 'running', 'waiting')
          ) AS has_active_run,
          CASE WHEN json_extract(thread.payload_json, '$.lineage.parentThreadId') IS NOT NULL
            THEN 'child' ELSE 'thread' END AS source,
          NULL AS attached_at, 0 AS managed_reference
        FROM orchestration_v2_projection_threads AS thread
        WHERE json_extract(thread.payload_json, '$.workspaceRoot') IS NOT NULL
        UNION ALL
        SELECT
          attachment.thread_id,
          location.cwd AS workspace_root,
          json_extract(baseline.payload_json, '$.branch') AS branch,
          MAX(
            json_extract(attachment.payload_json, '$.attachedAt'),
            COALESCE(json_extract(thread.payload_json, '$.lastVisitedAt'), json_extract(attachment.payload_json, '$.attachedAt')),
            COALESCE(${closedAt}, json_extract(attachment.payload_json, '$.attachedAt')),
            COALESCE((SELECT MAX(COALESCE(run.completed_at, run.requested_at))
              FROM orchestration_v2_projection_runs AS run WHERE run.thread_id = attachment.thread_id), json_extract(attachment.payload_json, '$.attachedAt'))
          ) AS activity_at,
          ${closedAt} AS closed_at,
          thread.deleted_at,
          ${pinned} AS pinned,
          thread.title,
          json_extract(thread.payload_json, '$.ownerSubject') AS owner_subject,
          (thread.thread_id IS NULL OR
           (location.release_pending <> 0 AND json_extract(attachment.payload_json, '$.role') = 'reference')
           OR EXISTS (SELECT 1 FROM orchestration_v2_projection_runs AS run
            WHERE run.thread_id = attachment.thread_id
              AND run.status IN ('queued', 'preparing', 'starting', 'running', 'waiting'))) AS has_active_run,
          json_extract(attachment.payload_json, '$.role') AS source,
          json_extract(attachment.payload_json, '$.attachedAt') AS attached_at,
          json_type(attachment.payload_json, '$.managedReference') IS 'object' AS managed_reference
        FROM conversation_location_attachments AS attachment
        JOIN source_locations AS location ON location.location_id = attachment.location_id
        LEFT JOIN source_baselines AS baseline ON baseline.baseline_id = json_extract(attachment.payload_json, '$.baselineId')
        LEFT JOIN orchestration_v2_projection_threads AS thread ON thread.thread_id = attachment.thread_id
        WHERE attachment.detached_at IS NULL
      `,
      sql<ExternalOwnerRow>`
        SELECT workspace_path, owner_id, thread_id, branch, updated_at
        FROM external_workspace_owners
      `,
      threadsDiscardingFiles(sql),
    ]).pipe(NodeSqliteClient.readOnly);

    const discarding = new Map(discardingRows.map((row) => [row.thread_id, row.settled_at]));
    const owners = new Map<string, Array<WorkspaceOwnerRecord>>();
    // Threads record these folders as configured; Git, processes and mounts name the real ones.
    const realScratch = moved(configuredScratchRoot, yield* realPathOr(configuredScratchRoot));
    const append = (workspacePath: string, owner: WorkspaceOwnerRecord) => {
      const normalized = realScratch(realWorktree(path.resolve(workspacePath)));
      let existing = owners.get(normalized);
      if (existing === undefined) {
        existing = [];
        owners.set(normalized, existing);
      }
      existing.push(owner);
    };
    for (const row of threadRows) {
      if (row.workspace_root === null) continue;
      const managedReference =
        row.source === "reference" &&
        row.managed_reference === 1 &&
        isWithinPath(path, realWorktree(row.workspace_root), views);
      const ordinaryReference = row.source === "reference" && !managedReference;
      const state = ordinaryReference
        ? "active"
        : row.deleted_at !== null
          ? "deleted"
          : row.closed_at !== null
            ? "finished"
            : row.has_active_run === 1
              ? "active"
              : "inactive";
      const discardedAt = discarding.get(row.thread_id);
      const owner: WorkspaceOwnerRecord = {
        kind: "thread",
        id: row.thread_id,
        state,
        updatedAt: row.activity_at,
        branch: row.branch,
        threadId: ThreadId.make(row.thread_id),
        active: ordinaryReference || row.has_active_run === 1 || row.pinned === 1,
        pinned: row.pinned === 1,
        // A shared reference always waits for the full finished-worktree interval.
        discards:
          row.source !== "reference" &&
          row.closed_at !== null &&
          discardedAt !== undefined &&
          (row.attached_at === null || row.attached_at < discardedAt),
        source: row.source,
        title: row.title,
        ownerSubject: row.owner_subject,
      };
      append(row.workspace_root, owner);
    }
    if (referenceSince !== undefined) {
      for (const claim of yield* otherReferenceClaims(sql, referenceSince)) {
        if (!claim.cwd || !isWithinPath(path, realWorktree(claim.cwd), views)) continue;
        append(claim.cwd, {
          kind: "thread",
          id: claim.thread_id,
          threadId: ThreadId.make(claim.thread_id),
          source: "reference",
          state: claim.released_at === null ? "active" : "finished",
          updatedAt: claim.released_at,
          active: claim.released_at === null,
          branch: null,
        });
      }
    }
    // Never active, so only the inactivity threshold and source checks decide their cleanup.
    for (const row of externalRows) {
      append(row.workspace_path, {
        kind: "external",
        id: row.owner_id,
        state: "unknown",
        updatedAt: row.updated_at,
        branch: row.branch,
        threadId: row.thread_id === null ? null : ThreadId.make(row.thread_id),
        active: false,
      });
    }
    return owners;
  });

  // No age limit applies to these. Only a budget or a full disk takes their worktrees, and then
  // only ones that lose nothing.
  const isOpenThread = (owner: WorkspaceOwnerRecord) =>
    owner.kind === "thread" && owner.state !== "finished" && owner.state !== "deleted";

  const allDiscard = (owners: ReadonlyArray<WorkspaceOwnerRecord>) =>
    owners.length > 0 && owners.every((owner) => owner.discards === true && !owner.active);

  const ownersWithin = (
    owners: ReadonlyMap<string, ReadonlyArray<WorkspaceOwnerRecord>>,
    folder: string,
  ) => [...owners].flatMap(([cwd, entries]) => (isWithinPath(path, cwd, folder) ? entries : []));

  const ownerThreads = (
    owners: ReadonlyArray<WorkspaceOwnerRecord>,
  ): ReadonlyArray<WorkspaceMaintenanceThread> => [
    ...new Map(
      owners.flatMap(({ threadId, title = null, ownerSubject = null }) =>
        threadId === null ? [] : [[threadId, { threadId, title, ownerSubject }] as const],
      ),
    ).values(),
  ];

  // A thread can resume or pin the checkout while Git or the process scan runs.
  const ownershipChanged = (
    folder: string,
    initial: ReadonlyArray<WorkspaceOwnerRecord>,
    referenceSince?: string,
  ) =>
    readOwners(referenceSince).pipe(
      Effect.map((owners) => {
        const current = ownersWithin(owners, folder);
        return (
          current.length !== initial.length ||
          current.some(
            (owner) =>
              owner.active ||
              !initial.some(
                (prior) =>
                  prior.kind === owner.kind &&
                  prior.id === owner.id &&
                  prior.state === owner.state &&
                  prior.updatedAt === owner.updatedAt &&
                  prior.discards === owner.discards &&
                  prior.source === owner.source,
              ),
          )
        );
      }),
      Effect.orElseSucceed(() => true),
    );

  const findRetainedOwnerAt = Effect.fn("WorkspaceMaintenance.findRetainedOwnerAt")(function* (
    target: string,
    ownerThreadId: ThreadId,
  ) {
    const prefix = target.endsWith(path.sep) ? target : `${target}${path.sep}`;
    const likePrefix = `${prefix.replaceAll("\\", "\\\\").replaceAll("%", "\\%").replaceAll("_", "\\_")}%`;
    const isWindows = path.sep === "\\";
    const [threadRows, externalRows] = yield* Effect.all([
      sql<{ readonly id: string; readonly workspace_path: string }>`
        SELECT
          thread.thread_id AS id,
          json_extract(thread.payload_json, '$.workspaceRoot') AS workspace_path
        FROM orchestration_v2_projection_threads AS thread
        WHERE thread.thread_id <> ${ownerThreadId}
          AND thread.deleted_at IS NULL
          AND json_extract(thread.payload_json, '$.workspaceRoot') IS NOT NULL
          AND (
            json_extract(thread.payload_json, '$.workspaceRoot') = ${target}
            OR json_extract(thread.payload_json, '$.workspaceRoot') LIKE ${likePrefix} ESCAPE '\\'
            OR instr(json_extract(thread.payload_json, '$.workspaceRoot'), '..') > 0
            OR instr(json_extract(thread.payload_json, '$.workspaceRoot'), '/./') > 0
            OR instr(json_extract(thread.payload_json, '$.workspaceRoot'), '//') > 0
            OR (${isWindows ? 1 : 0} = 1 AND instr(json_extract(thread.payload_json, '$.workspaceRoot'), '/') > 0)
            OR (
              substr(json_extract(thread.payload_json, '$.workspaceRoot'), 1, 1) <> '/'
              AND substr(json_extract(thread.payload_json, '$.workspaceRoot'), 2, 1) <> ':'
            )
          )
        UNION ALL
        SELECT
          attachment.thread_id AS id,
          location.cwd AS workspace_path
        FROM conversation_location_attachments AS attachment
        JOIN source_locations AS location ON location.location_id = attachment.location_id
        LEFT JOIN orchestration_v2_projection_threads AS thread ON thread.thread_id = attachment.thread_id
        WHERE attachment.detached_at IS NULL
          AND attachment.thread_id <> ${ownerThreadId}
          AND (
            json_extract(attachment.payload_json, '$.role') = 'reference'
            OR thread.deleted_at IS NULL
          )
          AND (
            location.cwd = ${target}
            OR location.cwd LIKE ${likePrefix} ESCAPE '\\'
            OR instr(location.cwd, '..') > 0
            OR instr(location.cwd, '/./') > 0
            OR instr(location.cwd, '//') > 0
            OR (${isWindows ? 1 : 0} = 1 AND instr(location.cwd, '/') > 0)
            OR (
              substr(location.cwd, 1, 1) <> '/'
              AND substr(location.cwd, 2, 1) <> ':'
            )
          )
      `,
      sql<{ readonly id: string; readonly workspace_path: string }>`
        SELECT owner_id AS id, workspace_path
        FROM external_workspace_owners
        WHERE (thread_id IS NULL OR thread_id <> ${ownerThreadId})
          AND (
            workspace_path = ${target}
            OR workspace_path LIKE ${likePrefix} ESCAPE '\\'
            OR instr(workspace_path, '..') > 0
            OR instr(workspace_path, '/./') > 0
            OR instr(workspace_path, '//') > 0
            OR (${isWindows ? 1 : 0} = 1 AND instr(workspace_path, '/') > 0)
            OR (
              substr(workspace_path, 1, 1) <> '/'
              AND substr(workspace_path, 2, 1) <> ':'
            )
          )
      `,
    ]);
    for (const row of threadRows) {
      if (isWithinPath(path, path.resolve(row.workspace_path), target)) {
        return { kind: "thread" as const, id: row.id };
      }
    }
    for (const row of externalRows) {
      if (isWithinPath(path, path.resolve(row.workspace_path), target)) {
        return { kind: "external" as const, id: row.id };
      }
    }
    return undefined;
  });

  const findRetainedOwnerForWorkspace = Effect.fn(
    "WorkspaceMaintenance.findRetainedOwnerForWorkspace",
  )(function* (workspacePath: string, ownerThreadId: ThreadId) {
    for (const target of worktreeSpellings(workspacePath)) {
      const owner = yield* findRetainedOwnerAt(target, ownerThreadId);
      if (owner !== undefined) return owner;
    }
    return undefined;
  });

  type RepositoryDefaultBranch = {
    readonly primaryRemote: Option.Option<string>;
    readonly defaultName: string | null;
  };

  const isConfirmedMerged = Effect.fn("WorkspaceMaintenance.isConfirmedMerged")(function* (
    workspace: RegisteredWorkspace,
    defaultBranchCache?: Map<string, RepositoryDefaultBranch>,
  ) {
    if (workspace.head === null || workspace.branch === null) return false;

    let cached = defaultBranchCache?.get(workspace.repositoryRoot);
    if (cached === undefined) {
      const primaryRemote = yield* git
        .resolvePrimaryRemoteName(workspace.repositoryRoot)
        .pipe(Effect.option);
      const defaultBranch = Option.isSome(primaryRemote)
        ? yield* git
            .resolveDefaultBranchName(workspace.repositoryRoot, primaryRemote.value)
            .pipe(Effect.option)
        : Option.none<string>();
      cached = {
        primaryRemote,
        defaultName: Option.isSome(defaultBranch) ? defaultBranch.value : null,
      };
      defaultBranchCache?.set(workspace.repositoryRoot, cached);
    }
    const { primaryRemote, defaultName } = cached;
    if (defaultName === workspace.branch) return false;

    const candidates =
      Option.isSome(primaryRemote) && defaultName !== null
        ? [`${primaryRemote.value}/${defaultName}`, defaultName]
        : ["main", "master"];
    for (const candidate of candidates) {
      if (candidate === workspace.branch) continue;
      const result = yield* executeGit(
        workspace.repositoryRoot,
        ["merge-base", "--is-ancestor", workspace.head, candidate],
        "workspace.maintenance.confirm-merged",
      ).pipe(Effect.option);
      if (Option.isSome(result) && result.value.exitCode === 0) return true;
    }
    return false;
  });

  const readObservations = Effect.fn("WorkspaceMaintenance.readObservations")(function* () {
    if (!(yield* pathExists(observationsPath))) {
      return { version: 1, workspaces: {} } satisfies WorkspaceObservationFile;
    }
    const contents = yield* fs
      .readFileString(observationsPath)
      .pipe(
        Effect.mapError((cause) =>
          fail("read-observations", "Could not read workspace maintenance observations.", cause),
        ),
      );
    return yield* decodeWorkspaceObservationFile(contents).pipe(
      Effect.mapError((cause) =>
        fail(
          "decode-observations",
          "Workspace maintenance observations are invalid; expiry is blocked rather than resetting grace periods.",
          cause,
        ),
      ),
    );
  });

  const workspaceFingerprint = Effect.fn("WorkspaceMaintenance.workspaceFingerprint")(function* (
    workspace: RegisteredWorkspace,
  ) {
    if (!(yield* pathExists(workspace.path))) {
      return {
        fingerprint: "missing",
        latestFileActivityMs: null,
        logicalBytes: 0,
      } satisfies WorkspaceFingerprint;
    }
    const listed = yield* executeGit(
      workspace.path,
      ["ls-files", "-z", "--cached", "--others", "--exclude-standard"],
      "workspace.maintenance.list-files",
    );
    if (listed.stdoutTruncated) {
      return yield* fail(
        "fingerprint",
        "Workspace file listing exceeded the bounded Git output limit.",
      );
    }
    const files = listed.stdout
      .split("\0")
      .filter((file) => file.length > 0)
      .toSorted();
    if (files.length > MAX_WORKSPACE_FILES) {
      return yield* fail(
        "fingerprint",
        `Workspace contains more than ${String(MAX_WORKSPACE_FILES)} tracked or non-ignored files.`,
      );
    }

    const hash = NodeCrypto.createHash("sha256")
      .update(workspace.head ?? "")
      .update("\0");
    let latestFileActivityMs: number | null = null;
    let logicalBytes = 0;
    for (let offset = 0; offset < files.length; offset += SYNC_STAT_BATCH_SIZE) {
      const batch = files.slice(offset, offset + SYNC_STAT_BATCH_SIZE);
      const stats = yield* Effect.tryPromise({
        try: () => statFiles(batch.map((file) => path.join(workspace.path, file))),
        catch: (cause) =>
          fail("fingerprint", `Could not inspect files in workspace ${workspace.path}.`, cause),
      });
      for (const [index, stat] of stats.entries()) {
        hash.update(batch[index]!).update("\0");
        if (stat === null) {
          hash.update("missing\0");
          continue;
        }
        if (stat.isFile()) logicalBytes += Number(stat.size);
        hash.update(stat.size.toString()).update("\0");
        hash.update(stat.mtimeNs.toString()).update("\0");
        const mtimeMs = Number(stat.mtimeNs / 1_000_000n);
        latestFileActivityMs = Math.max(latestFileActivityMs ?? mtimeMs, mtimeMs);
      }
    }
    return {
      fingerprint: hash.digest("hex"),
      latestFileActivityMs,
      logicalBytes,
    } satisfies WorkspaceFingerprint;
  });

  const readCheckpointRefs = Effect.fn("WorkspaceMaintenance.readCheckpointRefs")(function* (
    threadId: ThreadId,
  ) {
    const rows = yield* sql<CheckpointRefRow>`
      SELECT json_extract(payload_json, '$.ref') AS checkpoint_ref
      FROM orchestration_v2_projection_checkpoints
      WHERE thread_id = ${threadId}
    `;
    return rows.flatMap((row) =>
      row.checkpoint_ref?.startsWith(CHECKPOINT_REFS_PREFIX)
        ? [row.checkpoint_ref as CheckpointRef]
        : [],
    );
  });

  const deleteCheckpointRefs = Effect.fn("WorkspaceMaintenance.deleteCheckpointRefs")(function* (
    repositoryRoot: string,
    threadIds: ReadonlyArray<ThreadId>,
  ) {
    const refs = new Set<CheckpointRef>();
    for (const threadId of threadIds) {
      for (const checkpointRef of yield* readCheckpointRefs(threadId)) refs.add(checkpointRef);
    }
    for (const checkpointRef of refs) {
      yield* executeGit(
        repositoryRoot,
        ["update-ref", "-d", checkpointRef],
        "workspace.maintenance.delete-checkpoint-ref",
      );
    }
  });

  const listRepositoryWorktrees = Effect.fn("WorkspaceMaintenance.listRepositoryWorktrees")(
    function* (repositoryRoot: string) {
      const result = yield* executeGit(
        repositoryRoot,
        ["worktree", "list", "--porcelain", "-z"],
        "workspace.maintenance.list-exact-worktrees",
      );
      return parseWorktreeRegistrations(result.stdout);
    },
  );

  const sourceProtection = Effect.fn("WorkspaceMaintenance.sourceProtection")(function* (
    workspace: GitWorktreeRegistration,
  ) {
    if (workspace.locked) return { reason: "Git locked this worktree.", verified: false };
    if (workspace.branch === null) {
      // Checkpoint refs disappear during cleanup. Require an independent branch.
      const refs =
        workspace.head &&
        (yield* executeGit(
          workspace.path,
          [
            "for-each-ref",
            "--count=1",
            "--contains",
            workspace.head,
            "--format=%(refname)",
            "refs/heads",
            "refs/remotes",
          ],
          "workspace.maintenance.detached-reachability",
        ).pipe(Effect.orElseSucceed(() => null)));
      if (!refs || refs.exitCode !== 0 || !refs.stdout.trim()) {
        return { reason: "A detached HEAD must be preserved before cleanup.", verified: true };
      }
    }
    if (!(yield* pathExists(workspace.path))) return null;
    const status = yield* executeGit(
      workspace.path,
      ["status", "--porcelain=v1", "-z", "--untracked-files=all", "--ignore-submodules=none"],
      "workspace.maintenance.source-status",
    ).pipe(Effect.option);
    if (Option.isNone(status) || status.value.exitCode !== 0 || status.value.stdoutTruncated) {
      return { reason: "Workspace source safety could not be verified.", verified: false };
    }
    if (status.value.stdout.length > 0) {
      return {
        reason: "The workspace contains modified or untracked source files.",
        verified: true,
      };
    }
    // Git removes these only with --force, which would delete the submodule repositories.
    const submodules = yield* executeGit(
      workspace.path,
      ["rev-parse", "--absolute-git-dir"],
      "workspace.maintenance.admin-dir",
    ).pipe(
      Effect.flatMap((result) =>
        hasWorktreeSubmodules({
          operation: "workspace.maintenance.submodules",
          worktreePath: workspace.path,
          adminDir: result.stdout.trim(),
          execute: git.execute,
        }).pipe(
          Effect.provideService(FileSystem.FileSystem, fs),
          Effect.provideService(Path.Path, path),
        ),
      ),
      Effect.option,
    );
    if (Option.isNone(submodules)) {
      return { reason: "Workspace source safety could not be verified.", verified: false };
    }
    return submodules.value
      ? { reason: "The workspace holds submodule repositories or their metadata.", verified: true }
      : null;
  });

  // Only whole ignored directories (Git never collapses one holding tracked files)
  // of recognized reconstructible classes; arbitrary ignored data stays.
  const listGeneratedDirectories = Effect.fn("WorkspaceMaintenance.listGeneratedDirectories")(
    function* (workspacePath: string, before: number, buildBefore: number) {
      const status = yield* executeGit(
        workspacePath,
        ["ls-files", "--others", "--ignored", "--exclude-standard", "--directory", "-z"],
        "workspace.maintenance.ignored-status",
      );
      if (status.stdoutTruncated) {
        return yield* fail("generated-scan", "Ignored file listing exceeded its output limit.");
      }
      const ignored = status.stdout.split("\0");
      const directories: Array<{ readonly path: string; readonly dependency: boolean }> = [];
      for (const entry of ignored) {
        if (!entry.endsWith("/")) continue;
        const relative = entry.slice(0, -1);
        const absolute = path.join(workspacePath, relative);
        const name = path.basename(relative);
        const info = yield* Effect.tryPromise({
          try: () => NodeFSP.lstat(absolute),
          catch: (cause) => fail("generated-scan", "Could not inspect generated data.", cause),
        }).pipe(Effect.option);
        if (
          Option.isNone(info) ||
          !info.value.isDirectory() ||
          info.value.mtimeMs > Math.max(before, buildBefore)
        )
          continue;
        if (yield* pathExists(path.join(absolute, ".git"))) continue;
        const venv = yield* pathExists(path.join(absolute, "pyvenv.cfg"));
        const dependency = name === "node_modules" || venv;
        const cargoTarget =
          name === "target" && (yield* pathExists(path.join(path.dirname(absolute), "Cargo.toml")));
        const generated =
          dependency ||
          cargoTarget ||
          name === "__pycache__" ||
          IGNORED_GENERATED_NAMES.has(name) ||
          (yield* fs.readFileString(path.join(absolute, CACHE_TAG_NAME)).pipe(
            Effect.map((tag) => tag.startsWith(CACHE_TAG_SIGNATURE)),
            Effect.orElseSucceed(() => false),
          ));
        if (generated && info.value.mtimeMs <= (dependency ? before : buildBefore)) {
          directories.push({ path: relative, dependency });
        }
      }
      return { directories, ignored };
    },
  );

  const measureGenerated = (
    cwd: string,
    directories: ReadonlyArray<{ path: string; dependency: boolean }>,
  ) =>
    Effect.tryPromise(async (signal) => {
      const totals = { build: 0, dependency: 0, complete: true };
      const device = (await NodeFSP.lstat(cwd)).dev;
      let remaining = 250_000;
      for (const directory of directories) {
        const pending = [path.join(cwd, directory.path)];
        while (pending.length > 0) {
          signal.throwIfAborted();
          const batch = pending.splice(-FILE_STAT_BATCH_SIZE);
          if ((remaining -= batch.length) < 0) return { ...totals, complete: false };
          await Promise.all(
            batch.map(async (target) => {
              const info = await NodeFSP.lstat(target);
              if (info.dev !== device) {
                totals.complete = false;
                return;
              }
              if (info.isFile()) totals[directory.dependency ? "dependency" : "build"] += info.size;
              if (!info.isDirectory()) return;
              const children = await NodeFSP.readdir(target);
              if (children.includes(".git")) {
                totals.complete = false;
                return;
              }
              for (const child of children) pending.push(path.join(target, child));
            }),
          );
        }
      }
      return totals;
    }).pipe(Effect.orElseSucceed(() => ({ build: 0, dependency: 0, complete: false })));

  const expireGeneratedData = Effect.fn("WorkspaceMaintenance.expireGeneratedData")(function* (
    workspacePath: string,
    apply: boolean,
    before: number,
    buildBefore: number,
    owners: ReadonlyArray<WorkspaceOwnerRecord>,
    measure: boolean,
  ) {
    if (!(yield* pathExists(workspacePath))) return null;
    const { directories, ignored } = yield* listGeneratedDirectories(
      workspacePath,
      before,
      buildBefore,
    );
    if (directories.length === 0) return null;
    const names = directories.map((directory) => directory.path).join(", ");
    const markers: string[] = [];
    if (directories.some((directory) => directory.dependency)) {
      // Validate both generations before removing either. A project may still use .t3.
      for (const relative of SETUP_DONE_MARKERS) {
        const marker = path.join(workspacePath, relative);
        if (!(yield* pathExists(marker))) continue;
        const parent = path.dirname(marker);
        const safe = yield* Effect.tryPromise({
          try: async () =>
            (await NodeFSP.lstat(parent)).isDirectory() && (await NodeFSP.lstat(marker)).isFile(),
          catch: (cause) => fail("generated-scan", "Could not inspect the setup marker.", cause),
        }).pipe(Effect.orElseSucceed(() => false));
        if (
          !safe ||
          !(ignored.includes(relative) || ignored.includes(path.dirname(relative) + "/")) ||
          (yield* pathExists(path.join(parent, ".git")))
        ) {
          return {
            status: "protected" as const,
            reason:
              "Generated dependencies are retained because the setup marker cannot be safely invalidated.",
          };
        }
        markers.push(relative);
      }
    }
    if (!apply) {
      const removed = new Set(directories.map((directory) => `${directory.path}/`));
      for (const marker of markers) {
        removed.add(marker);
        const parent = path.dirname(marker);
        const siblings = yield* fs
          .readDirectory(path.join(workspacePath, parent))
          .pipe(Effect.orElseSucceed(() => []));
        if (siblings.length === 1) removed.add(`${parent}/`);
      }
      const clearsIgnored =
        ignored.every((entry) => entry === "" || removed.has(entry)) &&
        // Git keeps a repository nested anywhere below, and then the folders above it.
        (yield* executeGit(
          workspacePath,
          [
            // Otherwise Git quotes a path with letters outside ASCII, which then matches nothing.
            "-c",
            "core.quotePath=false",
            "--literal-pathspecs",
            "clean",
            "-n",
            "-d",
            "-X",
            "--",
            ...directories.map((directory) => `${directory.path}/`),
          ],
          "workspace.maintenance.preview-clean",
        ).pipe(
          Effect.map(
            ({ stdout, stdoutTruncated }) =>
              !stdoutTruncated &&
              // Each path ends its line, whatever language Git speaks.
              directories.every((directory) =>
                stdout.split("\n").some((line) => line.endsWith(` ${directory.path}/`)),
              ),
          ),
          Effect.orElseSucceed(() => false),
        ));
      return {
        status: "protected" as const,
        reason: `Source is retained; --apply would remove generated data: ${names}.`,
        clearsIgnored,
        ...(measure && { generated: yield* measureGenerated(workspacePath, directories) }),
      };
    }
    const processes = yield* processCwds;
    if (!processes.available) {
      return {
        status: "protected" as const,
        reason: processes.reason ?? "Process path protection is unavailable.",
      };
    }
    if (processUsesWorkspace(path, processes.cwds, workspacePath)) {
      return {
        status: "protected" as const,
        reason: "A running process references a path inside this workspace.",
      };
    }
    if (yield* ownershipChanged(workspacePath, owners)) {
      return {
        status: "protected" as const,
        reason: "Workspace ownership or activity changed during cleanup.",
      };
    }
    if (markers.length > 0) {
      yield* executeGit(
        workspacePath,
        ["--literal-pathspecs", "clean", "-f", "-d", "-X", "-q", "--", ...markers],
        "workspace.maintenance.invalidate-setup",
      );
      for (const marker of markers) {
        if (!(yield* pathExists(path.join(workspacePath, marker)))) continue;
        return {
          status: "protected" as const,
          reason:
            "Generated dependencies are retained because the setup marker could not be invalidated.",
        };
      }
    }
    // Pathspec-limited `clean -X` removes only ignored content, does not follow
    // symlinks and skips nested repositories, which keeps their directories.
    const clean = git.execute({
      operation: "workspace.maintenance.clean-generated",
      cwd: workspacePath,
      args: [
        "--literal-pathspecs",
        "clean",
        "-f",
        "-d",
        "-X",
        "-q",
        "--",
        ...directories.map((directory) => `${directory.path}/`),
      ],
      timeoutMs: GENERATED_CLEAN_TIMEOUT_MS,
      maxOutputBytes: MAX_GIT_OUTPUT_BYTES,
    });
    yield* clean.pipe(
      Effect.catchIf(
        (cause) =>
          platform === "darwin" && /permission denied|operation not permitted/i.test(cause.message),
        (cause) =>
          Effect.gen(function* () {
            const busy = yield* processCwds;
            if (!busy.available || processUsesWorkspace(path, busy.cwds, workspacePath))
              return yield* cause;
            // Only clear ACLs inside still-ignored build outputs. Never touch the checkout itself.
            const remaining = yield* listGeneratedDirectories(workspacePath, before, buildBefore);
            for (const dir of remaining.directories) {
              if (!directories.some((d) => d.path === dir.path)) continue;
              yield* processRunner
                .run({
                  command: "chmod",
                  args: ["-RN", path.join(workspacePath, dir.path)],
                  timeout: Duration.seconds(30),
                })
                .pipe(Effect.ignore);
            }
            yield* clean;
          }),
      ),
    );
    const kept: Array<string> = [];
    for (const directory of directories) {
      if (yield* pathExists(path.join(workspacePath, directory.path))) kept.push(directory.path);
    }
    return {
      status: "protected" as const,
      reason:
        `Source is retained; removed generated data: ${names}.` +
        (kept.length > 0 ? ` Nested repository content was kept in: ${kept.join(", ")}.` : ""),
    };
  });

  const hasIgnoredFiles = Effect.fn("WorkspaceMaintenance.hasIgnoredFiles")(function* (
    workspacePath: string,
  ) {
    const ignored = yield* executeGit(
      workspacePath,
      ["ls-files", "--others", "--ignored", "--exclude-standard", "--directory", "-z"],
      "workspace.maintenance.check-ignored",
    );
    return ignored.stdoutTruncated || ignored.stdout.length > 0;
  });

  /** Why a folder about to be removed has to stay after all. */
  const folderInUse = Effect.fnUntraced(function* (
    folder: string,
    owners: ReadonlyArray<WorkspaceOwnerRecord> | undefined,
  ) {
    const processes = yield* processCwds;
    if (!processes.available) return processes.reason ?? "Process path protection is unavailable.";
    if (processUsesWorkspace(path, processes.cwds, folder))
      return "A running process references a path inside this workspace.";
    return owners && (yield* ownershipChanged(folder, owners))
      ? "Workspace ownership or activity changed during cleanup."
      : null;
  });

  // Turn starts wait for the reservation, terminals and worktree recovery for the lease. A turn
  // is recorded before it starts, so it is either seen by the last check or finds the folder gone.
  const whileUnused = <A, E, R>(
    folder: string,
    effect: Effect.Effect<A, E, R>,
    spellings: ReadonlyArray<string>,
  ) =>
    withCheckpointRestoreReservation(
      fs,
      path,
      folder,
      spellings.reduce((leased, spelling) => withWorkspaceLease(spelling, leased), effect),
    );

  const removeVerifiedWorkspace = Effect.fn("WorkspaceMaintenance.removeVerifiedWorkspace")(
    function* (input: {
      readonly workspacePath: string;
      readonly repositoryRoot: string;
      readonly branch: string | null;
      readonly threadIds: ReadonlyArray<ThreadId>;
      readonly owners?: ReadonlyArray<WorkspaceOwnerRecord>;
      readonly managedOnly?: boolean;
      /** Delete local changes, ignored files and unreachable commits with the worktree. */
      readonly discard?: boolean;
    }) {
      const workspacePath = realWorktree(path.resolve(input.workspacePath));
      const repositoryRoot = path.resolve(input.repositoryRoot);
      if (
        isReferencePath(yield* realPathOr(workspacePath)) ||
        isReferencePath(yield* realPathOr(repositoryRoot))
      ) {
        return {
          status: "protected",
          workspacePath,
          reason: "Managed references require an independent ownership and revision check.",
        } satisfies WorkspaceCleanupResult;
      }
      const discard = input.discard === true && isWithinPath(path, workspacePath, managedRoot);
      if (workspacePath === repositoryRoot) {
        return {
          status: "protected",
          workspacePath,
          reason: "The primary repository checkout is never disposable.",
        } satisfies WorkspaceCleanupResult;
      }
      const inUse = yield* folderInUse(workspacePath, input.owners);
      if (inUse !== null)
        return {
          status: "protected",
          workspacePath,
          reason: inUse,
        } satisfies WorkspaceCleanupResult;
      const registrations = yield* listRepositoryWorktrees(repositoryRoot);
      const registration = registrations.find(
        (candidate) => path.resolve(candidate.path) === workspacePath,
      );
      const exists = yield* pathExists(workspacePath);
      if (registration === undefined && exists) {
        return {
          status: "failed",
          workspacePath,
          reason:
            "The directory exists but Git does not register it as this repository's worktree.",
        } satisfies WorkspaceCleanupResult;
      }

      if (registration !== undefined && (!discard || registration.locked)) {
        const protection = yield* sourceProtection(registration);
        if (protection !== null) {
          return {
            status: "protected",
            workspacePath,
            reason: protection.reason,
          } satisfies WorkspaceCleanupResult;
        }
      }
      // A clean Git status can still hide ignored personal files such as .env.
      if (exists && input.managedOnly && !discard) {
        if (yield* hasIgnoredFiles(workspacePath)) {
          return {
            status: "protected",
            workspacePath,
            reason: "The workspace still contains ignored files.",
          } satisfies WorkspaceCleanupResult;
        }
      }
      if (registration !== undefined) {
        // Remove only this registration, including when its directory is already
        // missing. Repository-wide pruning could drop a protected detached HEAD.
        yield* sources.beforeRemove({ path: workspacePath, snapshot: !discard });
        // The snapshot waits for other recording work, so nothing before it still holds.
        const resumed = yield* folderInUse(workspacePath, input.owners);
        if (resumed !== null)
          return {
            status: "protected",
            workspacePath,
            reason: resumed,
          } satisfies WorkspaceCleanupResult;
        yield* git.removeWorktree({ cwd: repositoryRoot, path: workspacePath, force: discard });
      }
      yield* deleteCheckpointRefs(repositoryRoot, input.threadIds);
      return {
        status: exists ? "removed" : "missing",
        workspacePath,
        reason: exists
          ? input.branch === null
            ? "Removed the expired registered worktree."
            : "Removed the expired registered worktree; its local branch was preserved."
          : "The workspace was already missing; stale Git metadata was cleaned.",
      } satisfies WorkspaceCleanupResult;
    },
    (effect, input) => {
      const folder = realWorktree(path.resolve(input.workspacePath));
      return Effect.catch(whileUnused(folder, effect, worktreeSpellings(folder)), (cause) => {
        // Include only the operation and error class, never SQL or bound values.
        let inner: unknown = cause;
        while (isSourceRecordingError(inner)) inner = inner.cause;
        const detail =
          isSourceLocationStoreError(inner) && isSqlError(inner.cause)
            ? `Source recording failed during ${inner.operation} (${inner.cause.reason._tag}).`
            : cause.message;
        return Effect.succeed({
          status: "failed" as const,
          workspacePath: input.workspacePath,
          reason: `Workspace cleanup failed and was preserved for retry: ${detail}`,
        });
      });
    },
  );

  const cleanupOwnedWorkspace: WorkspaceMaintenanceServiceShape["cleanupOwnedWorkspace"] =
    Effect.fn("WorkspaceMaintenanceService.cleanupOwnedWorkspace")(function* (input) {
      const retainedOwner = yield* findRetainedOwnerForWorkspace(
        input.workspacePath,
        input.ownerThreadId,
      ).pipe(Effect.option);
      if (Option.isNone(retainedOwner)) {
        return {
          status: "protected",
          workspacePath: input.workspacePath,
          reason: "Workspace ownership could not be verified.",
        };
      }
      if (retainedOwner.value !== undefined) {
        return {
          status: "retained",
          workspacePath: input.workspacePath,
          reason: `The workspace is still owned by retained ${retainedOwner.value.kind} ${retainedOwner.value.id ?? "state"}.`,
        };
      }
      const ownerActive = yield* sql<{ readonly active: number }>`
        SELECT EXISTS (
          SELECT 1
          FROM orchestration_v2_projection_runs
          WHERE thread_id = ${input.ownerThreadId}
            AND status IN ('queued', 'preparing', 'starting', 'running', 'waiting')
        ) AS active
      `.pipe(
        Effect.map((rows) => rows[0]?.active === 1),
        Effect.orElseSucceed(() => true),
      );
      if (ownerActive) {
        return {
          status: "protected",
          workspacePath: input.workspacePath,
          reason: "The owning thread has an active run or its activity could not be verified.",
        };
      }
      return yield* removeVerifiedWorkspace({
        ...input,
        threadIds: [input.ownerThreadId],
      });
    });

  // Adds the disk space each removal frees, as far as the time allows.
  const measureRemovals = Effect.fn("WorkspaceMaintenance.measureRemovals")(function* (
    entries: Array<WorkspaceMaintenanceEntry>,
    limitMs: number,
  ) {
    const deadline = (yield* Clock.currentTimeMillis) + limitMs;
    yield* Effect.forEach(
      entries.entries(),
      Effect.fnUntraced(function* ([index, entry]) {
        if (entry.removal === undefined || entry.removal.bytes !== null) return;
        // Only a worktree's trimmed folders are measured separately, with `measureGenerated`.
        if (entry.removal.kind === "generated" && entry.status !== "eligible") return;
        const remaining = deadline - (yield* Clock.currentTimeMillis);
        if (remaining <= 0) return;
        const progress = { bytes: 0 };
        const complete = yield* Effect.gen(function* () {
          const { dev } = yield* Effect.tryPromise(() =>
            NodeFSP.lstat(entry.path, { bigint: true }),
          );
          const pending = [entry.path];
          while (pending.length > 0) {
            const batch = pending.splice(-SYNC_STAT_BATCH_SIZE);
            const measured = Effect.tryPromise(async () => {
              const stats = await statFiles(batch);
              await Promise.all(
                stats.map(async (info, position) => {
                  if (info === null || info.dev !== dev) return;
                  const target = batch[position]!;
                  if (info.isDirectory())
                    for (const child of await NodeFSP.readdir(target))
                      pending.push(path.join(target, child));
                  else if (info.nlink === 1n) progress.bytes += Number(info.blocks) * 512;
                }),
              );
            });
            yield* previewStep(measured);
          }
        }).pipe(
          Effect.timeoutOption(remaining),
          Effect.map(Option.isSome),
          Effect.orElseSucceed(() => false),
        );
        entries[index] = {
          ...entry,
          removal: { ...entry.removal, bytes: progress.bytes, bytesComplete: complete },
        };
      }),
      { concurrency: MEASURE_CONCURRENCY, discard: true },
    );
  });

  // Whole folders a dry run would remove; an applying run finds them gone.
  const removedPath = (entry: WorkspaceMaintenanceEntry) =>
    entry.status === "eligible" && entry.removal !== undefined && entry.removal.kind !== "generated"
      ? [entry.path]
      : [];

  // A repository's worktrees stop working without it. The search ends at each repository, and
  // `gone` names what this sweep has removed or, in a dry run, would have.
  const linkedWorktreeOutside = (folder: string, gone: ReadonlyArray<string>) =>
    Effect.tryPromise(async () => {
      const pending = [folder];
      while (pending.length > 0) {
        const directory = pending.pop()!;
        const entries = await optional(NodeFSP.readdir(directory, { withFileTypes: true }), []);
        const has = (name: string) => entries.some((entry) => entry.name === name);
        const repository = has(".git")
          ? path.join(directory, ".git")
          : has("HEAD") && has("objects") && has("refs")
            ? directory
            : null;
        if (repository === null) {
          for (const entry of entries)
            if (entry.isDirectory() && entry.name !== "node_modules")
              pending.push(path.join(directory, entry.name));
          continue;
        }
        const linked = await externalWorktree(path, repository, folder, gone);
        if (linked !== null) return linked;
      }
      return null;
    });

  // Nothing resolves to the folder once it is renamed, so a resumed thread gets a fresh one
  // instead of files that disappear under it.
  const deleteMovedScratch = Effect.fn("WorkspaceMaintenance.deleteMovedScratch")(function* (
    doomed: string,
  ) {
    // A separate process keeps a large tree from stalling the server's own file access.
    const remove = processRunner.run({
      command: "rm",
      args: ["-rf", "--", doomed],
      timeout: SCRATCH_DELETE_TIMEOUT,
      outputMode: "truncate",
    });
    if ((yield* remove).code === 0) return;
    // Tools such as Go's module cache write read-only folders.
    yield* processRunner.run({
      command: "chmod",
      args: ["-R", "u+rwX", "--", doomed],
      timeout: SCRATCH_DELETE_TIMEOUT,
      outputMode: "truncate",
    });
    const retried = yield* remove;
    if (retried.code !== 0)
      return yield* fail("scratch", retried.stderr.trim().slice(0, 500) || "rm failed.");
  });

  // Deletes the whole folder once every thread using it is idle. Null leaves the folder to the
  // dependency cleanup below.
  const expireScratchFolder = Effect.fn("WorkspaceMaintenance.expireScratchFolder")(function* (
    folder: string,
    owners: ReadonlyArray<WorkspaceOwnerRecord>,
    processes: ProcessCwdSnapshot,
    before: number,
    projectRoots: ReadonlyArray<string>,
    gone: ReadonlyArray<string>,
    apply: boolean,
  ) {
    const representative = owners.find((owner) => owner.active) ?? owners[0];
    const entry = {
      path: folder,
      repositoryRoot: folder,
      branch: null,
      owner: representative ?? {
        kind: "manual" as const,
        id: null,
        state: "unknown" as const,
        updatedAt: null,
      },
      inactiveSince: latestTimestamp(owners.map((owner) => owner.updatedAt)),
    };
    const protect = (reason: string): WorkspaceMaintenanceEntry => ({
      ...entry,
      status: "protected",
      reason,
    });
    if (
      owners.length === 0 ||
      owners.some((owner) => owner.kind !== "thread" || timestampMs(owner.updatedAt) === null)
    )
      return protect("Managed thread ownership could not be established.");
    if (
      !allDiscard(owners) &&
      owners.some((owner) => (timestampMs(owner.updatedAt) ?? Infinity) > before)
    )
      return null;
    if (representative?.active)
      return protect(
        representative.pinned
          ? "An owning Seszat thread is pinned."
          : "An owning Seszat thread is active.",
      );
    if (owners.some(isOpenThread)) return null;
    if (projectRoots.some((root) => isWithinPath(path, root, folder)))
      return protect("The scratch folder holds a project folder.");
    if (processUsesWorkspace(path, processes.cwds, folder))
      return protect("A running process references a path inside this workspace.");
    const linked = yield* linkedWorktreeOutside(folder, gone).pipe(Effect.option);
    if (Option.isNone(linked))
      return protect("Repositories in the scratch folder could not be checked.");
    if (linked.value !== null)
      return protect(`A repository in the scratch folder serves the worktree ${linked.value}.`);
    if (!apply)
      return {
        ...entry,
        status: "eligible" as const,
        reason: "The scratch folder is expired and would be removed by --apply.",
        removal: {
          kind: "scratch" as const,
          threads: ownerThreads(owners),
          bytes: null,
          bytesComplete: false,
        },
      };
    const doomed = path.join(path.dirname(folder), `${REMOVING_PREFIX}${NodeCrypto.randomUUID()}`);
    return yield* whileUnused(
      folder,
      Effect.gen(function* () {
        yield* sources.beforeRemove({ path: folder, snapshot: false });
        const inUse = yield* folderInUse(folder, owners);
        if (inUse !== null) return inUse;
        yield* Effect.tryPromise({
          try: () => NodeFSP.rename(folder, doomed),
          catch: (cause) => fail("scratch", `Could not move ${folder} aside.`, cause),
        });
        return null;
      }),
      [...new Set([folder, path.join(configuredScratchRoot, path.basename(folder))])],
    ).pipe(
      // Large trees take minutes to delete, and nothing waits for them any more.
      Effect.tap((inUse) => (inUse === null ? deleteMovedScratch(doomed) : Effect.void)),
      Effect.map((inUse) =>
        inUse === null
          ? { ...entry, status: "removed" as const, reason: "Removed the expired scratch folder." }
          : protect(inUse),
      ),
      Effect.catch((cause) =>
        Effect.succeed({
          ...entry,
          status: "failed" as const,
          reason: `Scratch folder cleanup failed and will be retried: ${cause.message}`,
        }),
      ),
    );
  });

  // By default scratch folders keep their personal files, so only whole
  // dependency trees that a package manager rebuilds are expired; the folder stays.
  const expireScratchDependencies = Effect.fn("WorkspaceMaintenance.expireScratchDependencies")(
    function* (
      ownersByPath: ReadonlyMap<string, ReadonlyArray<WorkspaceOwnerRecord>>,
      processes: ProcessCwdSnapshot,
      currentMs: number,
      apply: boolean,
      dependencyMs: number,
      scratchMs: number | null,
      projectRoots: ReadonlyArray<string>,
      removed: ReadonlyArray<string>,
      only: ReadonlyArray<string> | undefined,
    ) {
      const entries: Array<WorkspaceMaintenanceEntry> = [];
      const lstat = (target: string) =>
        Effect.tryPromise(() => NodeFSP.lstat(target)).pipe(Effect.orElseSucceed(() => null));
      const readdir = (target: string) =>
        Effect.tryPromise(() => NodeFSP.readdir(target)).pipe(Effect.orElseSucceed(() => []));
      const root = yield* realPathOr(configuredScratchRoot);
      if (!processes.available || !(yield* lstat(root))?.isDirectory()) return entries;
      const ownerPaths = [...ownersByPath.keys()];
      for (const name of (yield* readdir(root)).toSorted()) {
        const folder = path.join(root, name);
        if (only?.every((cwd) => !isWithinPath(path, cwd, folder))) continue;
        if (name.startsWith(REMOVING_PREFIX)) {
          // An earlier sweep was interrupted, or could not delete everything.
          if (
            apply &&
            (yield* lstat(folder))?.isDirectory() &&
            (yield* folderInUse(folder, undefined)) === null
          )
            yield* deleteMovedScratch(folder).pipe(
              Effect.catch((cause) =>
                Effect.logWarning("Unable to finish deleting a scratch folder", {
                  folder,
                  reason: cause.message,
                }),
              ),
            );
          continue;
        }
        if (scratchMs !== null && (yield* lstat(folder))?.isDirectory()) {
          const expired = yield* expireScratchFolder(
            folder,
            ownersWithin(ownersByPath, folder),
            processes,
            currentMs - scratchMs,
            projectRoots,
            [...removed, ...entries.flatMap(removedPath)],
            apply,
          );
          if (expired !== null) {
            entries.push(expired);
            continue;
          }
        }
        if (only !== undefined) continue;
        const owners = ownersByPath.get(folder) ?? [];
        // Unknown or live owners, nested locations, symlinks, repositories and
        // running processes keep the whole folder.
        if (
          owners.length === 0 ||
          owners.some(
            (owner) =>
              owner.active ||
              (owner.source !== "thread" && owner.source !== "child") ||
              (owner.source === "child" && owner.state !== "finished" && owner.state !== "deleted"),
          )
        )
          continue;
        if (ownerPaths.some((cwd) => cwd !== folder && isWithinPath(path, cwd, folder))) continue;
        if (processUsesWorkspace(path, processes.cwds, folder)) continue;
        const info = yield* lstat(folder);
        if (!info?.isDirectory() || (yield* lstat(path.join(folder, ".git"))) !== null) continue;
        // A child must be settled for the full grace period, even under pressure.
        const before =
          currentMs -
          (owners.every((owner) => owner.source === "thread")
            ? dependencyMs
            : Math.max(dependencyMs, SUBAGENT_IDLE_MS));
        if (owners.some((owner) => (timestampMs(owner.updatedAt) ?? currentMs) > before)) continue;
        const children = yield* readdir(folder);
        const stats = [info];
        for (const child of children) stats.push((yield* lstat(path.join(folder, child))) ?? info);
        if (stats.some((stat) => stat.mtimeMs > before)) continue;
        for (const child of children) {
          const target = path.join(folder, child);
          const dir = yield* lstat(target);
          if (!dir?.isDirectory() || dir.dev !== info.dev) continue;
          if (!["node_modules", ".venv", "venv"].includes(child)) continue;
          const markers = child === "node_modules" ? NODE_MODULES_MARKERS : ["pyvenv.cfg"];
          let marked = false;
          for (const marker of markers) {
            const file = yield* lstat(path.join(target, marker));
            if (file?.isFile() && file.mtimeMs <= before) marked = true;
          }
          if (!marked) continue;
          // A copied dependency directory may contain a checkout or mount of its own.
          const removable = yield* Effect.tryPromise(async () => {
            const pending = [target];
            while (pending.length > 0) {
              const parent = pending.pop()!;
              const stat = await NodeFSP.lstat(parent);
              if (!stat.isDirectory() || stat.dev !== info.dev || stat.mtimeMs > before)
                return false;
              for (const entry of await NodeFSP.readdir(parent, { withFileTypes: true })) {
                if (entry.name === ".git") return false;
                if (entry.isDirectory()) pending.push(path.join(parent, entry.name));
              }
            }
            return true;
          }).pipe(Effect.orElseSucceed(() => false));
          if (!removable) continue;
          const entry = {
            path: target,
            repositoryRoot: folder,
            branch: null,
            owner: owners[0]!,
            inactiveSince: latestTimestamp(owners.map((owner) => owner.updatedAt)),
          };
          if (!apply) {
            entries.push({
              ...entry,
              status: "eligible",
              reason: "Idle scratch dependencies would be removed by --apply.",
              removal: {
                kind: "generated",
                threads: ownerThreads(owners),
                bytes: null,
                bytesComplete: false,
              },
            });
            continue;
          }
          const busy = yield* processCwds;
          if (!busy.available) {
            entries.push({
              ...entry,
              status: "protected",
              reason: busy.reason ?? "Process path protection is unavailable.",
            });
            continue;
          }
          if (
            processUsesWorkspace(path, busy.cwds, folder) ||
            (yield* ownershipChanged(folder, owners))
          )
            continue;
          // Recursive rm unlinks symlinks instead of following them.
          const removed = yield* Effect.tryPromise(() =>
            NodeFSP.rm(target, { recursive: true }),
          ).pipe(Effect.match({ onFailure: (cause) => cause.message, onSuccess: () => null }));
          entries.push(
            removed === null
              ? {
                  ...entry,
                  status: "removed",
                  reason: "Removed idle reconstructible scratch dependencies.",
                }
              : {
                  ...entry,
                  status: "failed",
                  reason: `Scratch dependency cleanup failed and will be retried: ${removed}`,
                },
          );
        }
      }
      return entries;
    },
  );

  const run: WorkspaceMaintenanceServiceShape["run"] = Effect.fn("WorkspaceMaintenanceService.run")(
    function* (input) {
      const currentMs = yield* nowMs;
      const currentIso = DateTime.formatIso(DateTime.makeUnsafe(currentMs));
      const observations = yield* readObservations();
      const {
        dependencyHours = 24,
        buildHours = 24,
        finishedHours = 24,
        inactiveHours = 168,
        discardLocalChanges = false,
        scratchHours = null,
      } = input.retention ?? {};
      const hours = (value: number) => Duration.toMillis(Duration.hours(value));
      const finishedMs = hours(finishedHours);
      const referenceWarnings: string[] = [];
      // The standalone CLI shares neither the host's publication lock nor its retention settings.
      // Only a host sweep or its storage preview can decide to expire these directories.
      const viewNames =
        !input.managedOnly || input.discardedOnly
          ? []
          : yield* fs.readDirectory(views).pipe(
              Effect.catch((cause) => {
                if (cause.reason._tag !== "NotFound")
                  referenceWarnings.push("Could not inspect managed reference directories.");
                return Effect.succeed([]);
              }),
            );
      const present = new Set(viewNames);
      const viewPaths = new Set(
        viewNames
          .filter((name) => name !== MANAGED_REFERENCE_MARKER)
          .map((name) => name.replace(/\.json$/, ""))
          .filter((name) => name !== "" && name !== "." && name !== "..")
          .map((name) => path.join(views, name)),
      );
      const referenceSince =
        viewPaths.size === 0
          ? undefined
          : DateTime.formatIso(DateTime.makeUnsafe(currentMs - finishedMs));
      const ownersByPath = yield* readOwners(referenceSince).pipe(
        Effect.mapError((cause) =>
          fail(
            "read-ownership",
            "Could not read workspace ownership; no expiry decisions were made.",
            cause,
          ),
        ),
      );
      const discarded = input.discardedOnly
        ? yield* Effect.filter(
            [...ownersByPath].flatMap(([cwd, owners]) => (allDiscard(owners) ? [cwd] : [])),
            pathExists,
          )
        : undefined;
      if (discarded?.length === 0)
        return {
          status: "completed",
          apply: input.apply,
          scannedRepositories: 0,
          entries: [],
          warnings: [],
        } satisfies WorkspaceMaintenanceReport;
      const discovery = yield* discoverWorkspaces(
        input.managedOnly === true,
        discarded?.filter((cwd) => isWithinPath(path, cwd, managedRoot)),
      ).pipe(
        Effect.mapError((cause) =>
          isWorkspaceMaintenanceError(cause)
            ? cause
            : fail("discover", "Could not discover registered Git worktrees.", cause),
        ),
      );
      discovery.warnings.push(...referenceWarnings);
      const snapshot = yield* input.apply
        ? processCwds
        : previewStep(input.managedOnly ? previewProcessCwds : processCwds);
      const processes = {
        ...snapshot,
        cwds: [
          ...new Set(
            input.preparing === undefined
              ? snapshot.cwds
              : [...snapshot.cwds, path.resolve(input.preparing)],
          ),
        ],
      };
      const defaultBranchCache = new Map<string, RepositoryDefaultBranch>();
      const nextObservations: Record<string, WorkspaceObservation> = discarded
        ? { ...observations.workspaces }
        : input.managedOnly
          ? Object.fromEntries(
              Object.entries(observations.workspaces).filter(
                ([cwd]) => !isWithinPath(path, cwd, managedRoot),
              ),
            )
          : {};
      const entries: Array<WorkspaceMaintenanceEntry> = [];
      const pressure = (yield* disk)?.used ?? 0;
      const budget =
        input.managedOnly && input.budgetGiB != null ? input.budgetGiB * 1024 ** 3 : Infinity;
      let idleLogicalBytes = 0;
      const removal = (
        kind: NonNullable<WorkspaceMaintenanceEntry["removal"]>["kind"],
        owners: ReadonlyArray<WorkspaceOwnerRecord>,
        generated?: { build: number; dependency: number; complete: boolean },
      ) => ({
        kind,
        threads: ownerThreads(owners),
        bytes: generated ? generated.build + generated.dependency : null,
        bytesComplete: generated?.complete ?? false,
      });
      const candidates: Array<{
        workspace: RegisteredWorkspace;
        index: number;
        inactiveMs: number;
        ids: ThreadId[];
      }> = [];
      const inactiveLimitMs = hours(inactiveHours);
      const shortestLimitMs = hours(
        Math.min(dependencyHours, buildHours, finishedHours, inactiveHours),
      );
      const projectRoots = yield* readProjectRoots().pipe(
        Effect.mapError((cause) =>
          fail("read-projects", "Could not read project folders; nothing was removed.", cause),
        ),
      );
      const inspectView = Effect.fnUntraced(function* (
        cwd: string,
      ): Effect.fn.Return<WorkspaceMaintenanceEntry> {
        const owners = ownersWithin(ownersByPath, cwd);
        const record = yield* readManagedViewRecord(cwd);
        const missing = !present.has(path.basename(cwd));
        const dates = [record?.createdAt ?? null, ...owners.map((owner) => owner.updatedAt)];
        const inactiveSince = latestTimestamp(dates);
        const entry: WorkspaceMaintenanceEntry = {
          path: cwd,
          repositoryRoot: record?.store ?? stores,
          branch: null,
          owner: owners.find((owner) => owner.active || isOpenThread(owner)) ??
            owners[0] ?? { kind: "manual", id: null, state: "unknown", updatedAt: null },
          inactiveSince,
          status: "protected",
          reason: "Managed reference ownership could not be verified.",
        };
        if (!record) return entry;
        if (
          owners.some(
            (owner) => owner.source !== "reference" || owner.active || isOpenThread(owner),
          )
        )
          return {
            ...entry,
            reason: "An active reader or another workspace owner still needs the reference.",
          };
        if (dates.some((at) => timestampMs(at) === null)) return entry;
        if (currentMs - (timestampMs(inactiveSince) ?? currentMs) < finishedMs)
          return {
            ...entry,
            status: "retained",
            reason: "The managed reference has not reached its retention limit.",
          };
        if (!processes.available || processUsesWorkspace(path, processes.cwds, cwd))
          return {
            ...entry,
            reason: processes.reason ?? "A process may still be using the managed reference.",
          };
        if (projectRoots.some((root) => isWithinPath(path, root, cwd)))
          return { ...entry, reason: "The managed reference holds a project folder." };

        const inspectAndRemove = Effect.gen(function* () {
          // Do the potentially large walk before taking the publication lock.
          const files = missing
            ? { logicalBytes: 0, nestedRepository: false, empty: false }
            : yield* inspectReferenceFiles(path, cwd);
          const emptyPending = record.pending === true && files.empty;
          const measured = { ...entry, logicalBytes: files.logicalBytes };
          if (files.nestedRepository)
            return {
              ...measured,
              reason: "The managed reference contains another Git repository.",
            };
          if (input.apply) {
            const inUse = yield* folderInUse(cwd, undefined);
            if (inUse) return { ...measured, reason: inUse };
          }
          const finish = Effect.gen(function* (): Effect.fn.Return<
            WorkspaceMaintenanceEntry,
            unknown
          > {
            if (
              input.apply &&
              ((yield* ownershipChanged(cwd, owners, referenceSince)) ||
                (yield* readProjectRoots()).some((root) => isWithinPath(path, root, cwd)))
            )
              return { ...measured, reason: "Managed reference ownership changed during cleanup." };
            const reason = yield* verifyReference(
              path,
              fs,
              git,
              stores,
              record,
              discardLocalChanges,
              missing,
              emptyPending,
            );
            if (reason) return { ...measured, reason };
            // Even when extra files are disposable Git must still refuse tracked changes,
            // locks, submodule repositories and broken registrations. Never force it.
            if (emptyPending) {
              if (input.apply && !(yield* removeEmptyDirectory(cwd)))
                return {
                  ...measured,
                  reason: "The pending reference directory is no longer empty.",
                };
            } else if (!missing)
              yield* git.removeWorktree({
                cwd: record.store,
                path: cwd,
                force: false,
                allowUntracked: discardLocalChanges && !record.pending,
                dryRun: !input.apply,
              });
            if (missing && !input.apply)
              return {
                ...measured,
                status: "missing",
                reason: "The expired reference has no worktree left.",
              };
            if (!input.apply)
              return {
                ...measured,
                status: "eligible",
                reason: "The managed reference has expired.",
                removal: removal("worktree", owners),
              };
            const released = yield* executeGit(
              record.store,
              ["update-ref", "--no-deref", "-d", record.ref, record.commitSha],
              "workspace.maintenance.release-reference",
            ).pipe(Effect.isSuccess);
            // The host can stop before retaining a pending view or after releasing an old one.
            if (!released && (yield* managedViewRefState(git, record)) !== "absent")
              return {
                ...measured,
                status: "failed",
                reason: "The worktree is gone but its private ref could not be released.",
              };
            yield* removeManagedViewRecord(cwd);
            return {
              ...measured,
              status: missing ? "missing" : "removed",
              reason: missing
                ? "Released the private ref of a removed worktree."
                : "Removed the expired managed reference.",
            };
          }).pipe(
            Effect.provideService(RepositoryHooks, { _tag: "none" }),
            Effect.provideService(NoGitDownloads, true),
            Effect.catch(() =>
              Effect.succeed({
                ...measured,
                reason: "Managed reference verification or Git cleanup failed.",
              }),
            ),
          );
          return yield* input.apply ? withManagedReferenceLock(finish) : finish;
        });
        return yield* (
          input.apply
            ? whileUnused(cwd, inspectAndRemove, worktreeSpellings(cwd))
            : inspectAndRemove
        ).pipe(
          Effect.orElseSucceed(() => ({
            ...entry,
            reason: "Could not safely inspect the managed reference.",
          })),
        );
      });
      for (const cwd of viewPaths) {
        const entry = yield* input.apply ? inspectView(cwd) : previewStep(inspectView(cwd));
        if (
          !input.apply &&
          input.measureGenerated &&
          entry.logicalBytes === undefined &&
          present.has(path.basename(cwd))
        ) {
          const files = yield* previewStep(inspectReferenceFiles(path, cwd)).pipe(Effect.option);
          if (Option.isSome(files)) {
            entries.push({ ...entry, logicalBytes: files.value.logicalBytes });
            continue;
          }
          discovery.warnings.push(`Could not measure the managed reference at ${cwd}.`);
        }
        entries.push(entry);
      }
      const referenceStoreLogicalBytes =
        input.measureGenerated && (yield* pathExists(stores))
          ? yield* inspectReferenceFiles(path, stores).pipe(
              Effect.map((files) => files.logicalBytes),
              Effect.catch(() => {
                discovery.warnings.push("Could not measure private reference repositories.");
                return Effect.succeed(undefined);
              }),
            )
          : undefined;
      const trim = (
        workspacePath: string,
        dependencyBefore: number,
        buildBefore: number,
        owners: ReadonlyArray<WorkspaceOwnerRecord>,
      ) =>
        expireGeneratedData(
          workspacePath,
          input.apply,
          dependencyBefore,
          buildBefore,
          owners,
          input.measureGenerated === true,
        ).pipe(
          Effect.catch((cause) =>
            Effect.succeed({
              status: "failed" as const,
              reason: `Generated data cleanup failed and will be retried: ${cause.message}`,
            }),
          ),
          Effect.map((outcome): GeneratedDataOutcome | null => outcome),
        );

      const inspect = Effect.fnUntraced(function* (workspace: RegisteredWorkspace) {
        const owners = ownersWithin(ownersByPath, workspace.path);
        const activeOwner = owners.find((owner) => owner.active);
        const representativeOwner: WorkspaceMaintenanceOwner = activeOwner ??
          owners[0] ?? {
            kind: nativeRoots.some((root) => isWithinPath(path, workspace.path, root))
              ? "native"
              : "manual",
            id: null,
            state: "unknown",
            updatedAt: null,
          };
        const ownerActivity = latestTimestamp(owners.map((owner) => owner.updatedAt));
        const previous = observations.workspaces[workspace.path];
        const inUseByProcess =
          processes.available && processUsesWorkspace(path, processes.cwds, workspace.path);

        const managed = isWithinPath(path, workspace.path, managedRoot);
        if (
          input.managedOnly &&
          (owners.length === 0 || owners.some((owner) => owner.kind !== "thread"))
        ) {
          entries.push({
            ...workspace,
            owner: representativeOwner,
            status: "protected",
            reason: "Managed thread ownership could not be established.",
            inactiveSince: null,
          });
          return;
        }
        if (activeOwner !== undefined || inUseByProcess) {
          const observation: WorkspaceObservation =
            previous === undefined
              ? {
                  firstSeenAt: currentIso,
                  lastActivityAt: currentIso,
                  fingerprint: UNREAD_FINGERPRINT,
                }
              : { ...previous, lastActivityAt: currentIso };
          nextObservations[workspace.path] = observation;
          const inactiveSince =
            latestTimestamp([ownerActivity, observation.lastActivityAt]) ??
            observation.lastActivityAt;
          entries.push({
            ...workspace,
            owner: representativeOwner,
            status: "protected",
            reason: activeOwner?.pinned
              ? "An owning Seszat thread is pinned."
              : activeOwner !== undefined
                ? "An owning Seszat thread is active."
                : "A running process references a path inside this workspace.",
            inactiveSince,
          });
          return;
        }

        // Reading every file is the expensive part. Files only ever extend the grace period, so
        // a thread active within every limit settles the answer without them.
        const ownerActivityMs = timestampMs(ownerActivity);
        if (
          ownerActivityMs !== null &&
          currentMs - ownerActivityMs < shortestLimitMs &&
          !allDiscard(owners) &&
          owners.some((owner) => owner.state !== "deleted")
        ) {
          const lastActivityAt =
            latestTimestamp([ownerActivity, previous?.lastActivityAt ?? null]) ?? currentIso;
          nextObservations[workspace.path] = {
            firstSeenAt: previous?.firstSeenAt ?? currentIso,
            lastActivityAt,
            fingerprint: UNREAD_FINGERPRINT,
          };
          entries.push({
            ...workspace,
            owner: representativeOwner,
            status: "retained",
            reason: "The workspace has not reached its inactivity threshold.",
            inactiveSince: lastActivityAt,
          });
          return;
        }

        const disposable =
          discardLocalChanges &&
          managed &&
          owners.length > 0 &&
          owners.every((owner) => owner.kind === "thread");
        const fingerprintResult = yield* workspaceFingerprint(workspace).pipe(
          Effect.match({
            onFailure: (error) => ({ ok: false as const, error }),
            onSuccess: (value) => ({ ok: true as const, value }),
          }),
        );
        // Too many files to read do not protect a worktree whose files are disposable. Its
        // threads' activity decides alone.
        if (!fingerprintResult.ok && !disposable) {
          entries.push({
            ...workspace,
            owner: owners[0] ?? {
              kind: "manual",
              id: null,
              state: "unknown",
              updatedAt: null,
            },
            status: "protected",
            reason: fingerprintResult.error.message,
            inactiveSince: null,
          });
          return;
        }
        const { fingerprint, latestFileActivityMs, logicalBytes } = fingerprintResult.ok
          ? fingerprintResult.value
          : { fingerprint: UNREAD_FINGERPRINT, latestFileActivityMs: null, logicalBytes: 0 };
        const latestFileActivityAt =
          latestFileActivityMs === null
            ? null
            : DateTime.formatIso(DateTime.makeUnsafe(Math.min(currentMs, latestFileActivityMs)));
        const initialActivityAt =
          owners.length === 0
            ? currentIso
            : (latestTimestamp([ownerActivity, latestFileActivityAt]) ?? currentIso);
        const observation: WorkspaceObservation =
          previous === undefined
            ? { firstSeenAt: currentIso, lastActivityAt: initialActivityAt, fingerprint }
            : previous.fingerprint === fingerprint ||
                previous.fingerprint === UNREAD_FINGERPRINT ||
                fingerprint === UNREAD_FINGERPRINT
              ? {
                  ...previous,
                  fingerprint,
                  lastActivityAt:
                    latestTimestamp([previous.lastActivityAt, latestFileActivityAt]) ??
                    previous.lastActivityAt,
                }
              : { ...previous, lastActivityAt: currentIso, fingerprint };
        nextObservations[workspace.path] = observation;

        const inactiveSince =
          latestTimestamp([ownerActivity, observation.lastActivityAt]) ??
          observation.lastActivityAt;
        const inactiveMs = currentMs - (timestampMs(inactiveSince) ?? currentMs);
        const allDeleted = owners.length > 0 && owners.every((owner) => owner.state === "deleted");
        const allFinished =
          owners.length > 0 &&
          owners.every((owner) => owner.state === "finished" || owner.state === "deleted");
        const open = owners.some(isOpenThread);
        const confirmedMerged =
          owners.length === 0 ||
          open ||
          allDeleted ||
          allFinished ||
          inactiveMs < finishedMs ||
          inactiveMs >= inactiveLimitMs
            ? false
            : yield* isConfirmedMerged(workspace, defaultBranchCache);
        const expiryMs =
          allDeleted || allDiscard(owners)
            ? 0
            : allFinished || confirmedMerged
              ? finishedMs
              : inactiveLimitMs;
        const eligible =
          !open && inactiveMs >= expiryMs && (previous !== undefined || owners.length > 0);
        const projectRoot =
          managed && projectRoots.some((root) => isWithinPath(path, root, workspace.path));
        // Everything in it goes with the worktree, so nothing is checked or trimmed first. Merged
        // commits say nothing about later local changes: those wait for the inactivity limit.
        const discard = disposable && eligible && !confirmedMerged && !projectRoot;
        if (!fingerprintResult.ok && !discard) {
          entries.push({
            ...workspace,
            owner: representativeOwner,
            status: "protected",
            reason: fingerprintResult.error.message,
            inactiveSince,
          });
          return;
        }
        const protection = projectRoot
          ? { reason: "The workspace holds a project folder.", verified: true }
          : discard
            ? null
            : yield* sourceProtection(workspace);
        // A shorter build grace period applies only to positively settled managed owners.
        // Neither disk pressure nor an old directory timestamp shortens an owner's grace.
        const cutoff = (retentionHours: number) =>
          inactiveMs >= hours(retentionHours) ? currentMs - hours(retentionHours) : -Infinity;
        const dependencyBefore = cutoff(dependencyHours);
        const buildBefore = cutoff(managed && allFinished ? buildHours : Math.max(24, buildHours));
        const canTrim = managed
          ? owners.length > 0
          : protection !== null && (allDeleted || inactiveMs >= inactiveLimitMs);
        const generated =
          processes.available &&
          canTrim &&
          !discard &&
          !projectRoot &&
          protection?.verified !== false &&
          Number.isFinite(Math.max(dependencyBefore, buildBefore))
            ? yield* trim(workspace.path, dependencyBefore, buildBefore, owners)
            : null;
        const reason =
          protection?.reason ??
          (!processes.available
            ? (processes.reason ?? "Process path protection is unavailable.")
            : null);
        const entry = {
          ...workspace,
          owner: representativeOwner,
          inactiveSince,
          logicalBytes,
          ...(generated?.generated && { generated: generated.generated }),
          ...(generated?.clearsIgnored !== undefined && {
            removal: removal("generated", owners, generated.generated),
          }),
        };
        if (reason || generated?.status === "failed") {
          entries.push({
            ...entry,
            status: generated?.status ?? "protected",
            reason: [reason, generated?.reason].filter(Boolean).join(" "),
          });
          return;
        }

        // Background sweeps keep checkpoints of retained threads; thread deletion clears them later.
        const ids = owners.flatMap((owner) =>
          owner.threadId === null || (input.managedOnly && owner.state !== "deleted")
            ? []
            : [owner.threadId],
        );
        if (!eligible) {
          if (
            managed &&
            (input.managedOnly || pressure >= HARD_PRESSURE) &&
            previous !== undefined &&
            inactiveMs >= finishedMs &&
            (generated?.clearsIgnored ||
              !(yield* hasIgnoredFiles(workspace.path).pipe(Effect.orElseSucceed(() => true))))
          ) {
            idleLogicalBytes += entry.logicalBytes;
            candidates.push({ workspace, index: entries.length, inactiveMs, ids });
          }
          entries.push({
            ...entry,
            status: "retained",
            reason:
              generated?.reason ??
              (previous === undefined && owners.length === 0
                ? "First-seen grace period starts on the first applied sweep."
                : open
                  ? "An owning Seszat thread is still open."
                  : "The workspace has not reached its inactivity threshold."),
          });
          return;
        }
        if (!input.apply) {
          // The applying run's last refusals, so this never promises a removal it would not make.
          const refusal = discard
            ? yield* git
                .removeWorktree({
                  cwd: workspace.repositoryRoot,
                  path: workspace.path,
                  force: true,
                  dryRun: true,
                })
                .pipe(
                  Effect.as(null),
                  Effect.catch((cause) => Effect.succeed(cause.message)),
                )
            : input.managedOnly &&
                generated?.clearsIgnored !== true &&
                (yield* hasIgnoredFiles(workspace.path).pipe(Effect.orElseSucceed(() => true)))
              ? "The workspace still contains ignored files."
              : null;
          entries.push(
            refusal === null
              ? {
                  ...entry,
                  status: "eligible",
                  reason: "The workspace is expired and would be removed by --apply.",
                  removal: removal("worktree", owners),
                }
              : {
                  ...entry,
                  status: "protected",
                  reason: [refusal, generated?.reason].filter(Boolean).join(" "),
                },
          );
          return;
        }
        const result = yield* removeVerifiedWorkspace({
          workspacePath: workspace.path,
          repositoryRoot: workspace.repositoryRoot,
          branch: workspace.branch,
          threadIds: ids,
          owners,
          managedOnly: input.managedOnly ?? false,
          discard,
        });
        if (result.status === "removed" || result.status === "missing") {
          delete nextObservations[workspace.path];
        }
        entries.push({ ...entry, status: result.status, reason: result.reason });
      });
      yield* Effect.forEach(
        discovery.workspaces.toSorted((left, right) => left.path.localeCompare(right.path)),
        (workspace) => (input.apply ? inspect(workspace) : previewStep(inspect(workspace))),
        { concurrency: input.apply ? 1 : PREVIEW_CONCURRENCY, discard: true },
      );

      // Re-sample after ordinary expiry and after each removal. Pressure never
      // waives source, process, ownership or first-seen protection.
      let projectedBytes = idleLogicalBytes;
      for (const { workspace, index, ids } of candidates.sort(
        (a, b) => b.inactiveMs - a.inactiveMs,
      )) {
        const entry = entries[index]!;
        const overBudget = projectedBytes > budget;
        if (!overBudget && pressure < HARD_PRESSURE) break;
        if (!input.apply) {
          projectedBytes -= entry.logicalBytes ?? 0;
          entries[index] = {
            ...entry,
            status: "eligible",
            reason: overBudget
              ? "Oldest idle checkout above the managed budget."
              : "Oldest idle checkout eligible under disk pressure.",
            removal: removal("worktree", ownersWithin(ownersByPath, workspace.path)),
          };
          continue;
        }
        if (!overBudget && ((yield* disk)?.used ?? 0) < SOFT_PRESSURE) break;
        const result = yield* removeVerifiedWorkspace({
          workspacePath: workspace.path,
          repositoryRoot: workspace.repositoryRoot,
          branch: workspace.branch,
          threadIds: ids,
          owners: ownersWithin(ownersByPath, workspace.path),
          managedOnly: true,
        });
        if (result.status === "removed" || result.status === "missing") {
          idleLogicalBytes -= entry.logicalBytes ?? 0;
          projectedBytes = idleLogicalBytes;
          delete nextObservations[workspace.path];
        }
        entries[index] = { ...entry, status: result.status, reason: result.reason };
      }
      const expireScratch = expireScratchDependencies(
        ownersByPath,
        processes,
        currentMs,
        input.apply,
        hours(dependencyHours),
        scratchHours === null ? null : hours(scratchHours),
        projectRoots,
        entries.flatMap(removedPath),
        discarded,
      );
      entries.push(...(yield* input.apply ? expireScratch : previewStep(expireScratch)));
      if (!input.apply && input.measureMs !== undefined)
        yield* measureRemovals(entries, input.measureMs);

      if (input.apply) {
        const contents = yield* encodeWorkspaceObservationFile({
          version: 1,
          workspaces: nextObservations,
        }).pipe(
          Effect.mapError((cause) =>
            fail(
              "encode-observations",
              "Could not encode workspace inactivity observations.",
              cause,
            ),
          ),
        );
        yield* writeFileStringAtomically({
          filePath: observationsPath,
          contents: `${contents}\n`,
          mode: 0o600,
        }).pipe(
          Effect.provideService(FileSystem.FileSystem, fs),
          Effect.provideService(Path.Path, path),
          Effect.mapError((cause) =>
            fail(
              "write-observations",
              "Could not persist workspace inactivity observations.",
              cause,
            ),
          ),
        );
      }

      return {
        status: entries.some((entry) => entry.status === "failed") ? "failed" : "completed",
        apply: input.apply,
        scannedRepositories: discovery.repositories,
        ...(referenceStoreLogicalBytes !== undefined && { referenceStoreLogicalBytes }),
        idleLogicalBytes,
        entries,
        warnings: processes.available
          ? discovery.warnings
          : [...discovery.warnings, processes.reason ?? "Process path protection is unavailable."],
      } satisfies WorkspaceMaintenanceReport;
    },
  );

  const previewLock = yield* Semaphore.make(1);
  return WorkspaceMaintenanceService.of({
    run: (input) =>
      input.apply
        ? admission.withPermit(activity.withPermits(PREVIEW_CONCURRENCY)(run(input)))
        : previewLock.withPermit(run(input)),
    cleanupOwnedWorkspace,
  });
});

export const layer = Layer.effect(WorkspaceMaintenanceService, make()).pipe(
  Layer.provide(ProcessRunner.layer),
);
