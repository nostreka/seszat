// @effect-diagnostics nodeBuiltinImport:off
// Node fs provides the fsync/rename durability boundary shared with the standalone Git hook.
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";
import {
  CheckpointRef,
  LocationId,
  SourceBaseline,
  SourceRecordingEvent,
  type SourceLocation,
  type SourceRecordingHealth,
  type SourceRecordingPage,
  type RunId,
  type ThreadId,
} from "@seszat/contracts";
import * as KeyedLock from "@seszat/shared/KeyedLock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import { CheckpointStore } from "../checkpointing/CheckpointStore.ts";
import * as ProcessRunner from "../processRunner.ts";
import { unsetInheritedRepositoryEnv } from "../vcs/VcsProcess.ts";
import { ServerConfig } from "../config.ts";
import { RepositoryIdentityResolver } from "../project/RepositoryIdentityResolver.ts";
import { GitVcsDriver } from "../vcs/GitVcsDriver.ts";
import {
  SourceLocationRegistry,
  SourceLocationRegistryError,
  recordingRoot,
} from "./SourceLocationRegistry.ts";
import { SourceLocationStore, type StoredSourceLocation } from "./SourceLocationStore.ts";
import {
  gitRecordingCallbackOwnerExited,
  installGitRecordingHooks,
  checkGitRecordingHooks,
  unbindGitRecordingHooks,
  gitRecordingRefPrefix,
  readGitRecordingLocation,
  readGitRecordingOwner,
} from "./GitRecordingHooks.ts";

export class SourceRecordingError extends Schema.TaggedError<SourceRecordingError>()(
  "SourceRecordingError",
  {
    message: Schema.String,
    cause: Schema.optional(Schema.Defect()),
  },
) {}

export interface PrepareSourceInput {
  readonly threadId: ThreadId;
  readonly runId: RunId | null;
  readonly cwd: string;
  readonly baselineKey: string;
  readonly targetRef?: string | null;
  /** A resumed checkout keeps the original commit even if the review target moved. */
  readonly pinnedTargetCommit?: string;
  /**
   * The working location already registered at `cwd`. It is verified in place under the
   * repository lock instead of being adopted again, and the baseline never names another
   * location: a replaced directory fails.
   */
  readonly location?: SourceLocation;
}

export class SourceRecordingService extends Context.Service<
  SourceRecordingService,
  {
    readonly prepare: (
      input: PrepareSourceInput,
    ) => Effect.Effect<SourceBaseline, SourceRecordingError>;
    readonly capture: (input: {
      readonly threadId: ThreadId;
      readonly runId: RunId | null;
    }) => Effect.Effect<void, SourceRecordingError>;
    /** Capture one owned location; a stable key preserves its first successful checkpoint on retry. */
    readonly checkpoint: (input: {
      readonly threadId: ThreadId;
      readonly locationId: LocationId;
      readonly key: string;
    }) => Effect.Effect<SourceRecordingEvent, SourceRecordingError>;
    /**
     * Take the final snapshot of every location in a folder that is about to be removed. With
     * `snapshot: false` its unrecorded changes are disposable: keep only the existing history.
     */
    readonly beforeRemove: (input: {
      readonly path: string;
      readonly snapshot?: boolean;
    }) => Effect.Effect<void, SourceRecordingError>;
    readonly releaseThread: (threadId: ThreadId) => Effect.Effect<void, SourceRecordingError>;
    /**
     * Release a single unfinished delegated preparation location when no attachment or other
     * owner holds it. Returns false without modifying anything if another owner claimed it.
     */
    readonly releasePreparedLocation: (input: {
      readonly locationId: LocationId;
      readonly baselineId: string | null;
      readonly threadId: ThreadId;
    }) => Effect.Effect<boolean, SourceRecordingError>;
    /**
     * Background recovery of the whole registry, one repository at a time. Nothing waits
     * for it: each use validates and repairs its own location first.
     */
    readonly reconcile: () => Effect.Effect<void, SourceRecordingError>;
    readonly list: (
      threadId: ThreadId,
    ) => Effect.Effect<ReadonlyArray<StoredSourceLocation>, SourceRecordingError>;
    readonly read: (input: {
      readonly threadId: ThreadId;
      readonly locationId: LocationId;
      readonly afterSequence?: number;
      readonly limit?: number;
    }) => Effect.Effect<SourceRecordingPage, SourceRecordingError>;
    readonly diff: (input: {
      readonly threadId: ThreadId;
      readonly locationId: LocationId;
      readonly from: string;
      readonly to: string;
    }) => Effect.Effect<string, SourceRecordingError>;
  }
>()("@seszat/server/sourceRecording/SourceRecordingService") {}

const isSourceRecordingError = Schema.is(SourceRecordingError);
const isSourceLocationRegistryError = Schema.is(SourceLocationRegistryError);
const hash = (value: string) => NodeCrypto.createHash("sha256").update(value).digest("hex");
const eventJson = Schema.fromJsonString(SourceRecordingEvent);
const baselineJson = Schema.fromJsonString(SourceBaseline);
const encodeBaseline = Schema.encodeSync(baselineJson);
const decodeBaseline = Schema.decodeEffect(baselineJson);
const decodeEvent = Schema.decodeUnknownSync(eventJson);
const decodeCallbackOwner = Schema.decodeUnknownSync(
  Schema.fromJsonString(
    Schema.Struct({
      pid: Schema.Int.check(Schema.isGreaterThan(0)),
      launchFile: Schema.String,
    }),
  ),
);
const decodeCallbackError = Schema.decodeUnknownSync(
  Schema.fromJsonString(
    Schema.Struct({
      pending: Schema.String,
    }),
  ),
);
const oidPattern = /^(?:[a-f0-9]{40}|[a-f0-9]{64})$/;
const RECORDING_PERMITS = Number.MAX_SAFE_INTEGER;
/** Repositories worked on at once: turn starts, turn ends and recovery share this server-wide. */
const REPOSITORY_CONCURRENCY = 4;
const isOid = (value: string | null): value is string =>
  value !== null && oidPattern.test(value) && !/^0+$/.test(value);
const within = (parent: string, child: string) => {
  const relative = NodePath.relative(parent, child);
  return (
    relative === "" ||
    (!NodePath.isAbsolute(relative) &&
      relative !== ".." &&
      !relative.startsWith(`..${NodePath.sep}`))
  );
};
const readOptional = async (path: string) => {
  try {
    return await NodeFSP.readFile(path, "utf8");
  } catch (cause) {
    if (cause instanceof Error && "code" in cause && cause.code === "ENOENT") return null;
    throw cause;
  }
};
// Resolve the surviving parent too: removed paths can still arrive through a symlink.
/** The real path of a folder that may already be gone. */
export const canonicalRemovalPath = async (path: string): Promise<string> => {
  try {
    return await NodeFSP.realpath(path);
  } catch (cause) {
    if (!(cause instanceof Error && "code" in cause && cause.code === "ENOENT")) throw cause;
    const parent = NodePath.dirname(path);
    if (parent === path) throw cause;
    return NodePath.join(await canonicalRemovalPath(parent), NodePath.basename(path));
  }
};
const pathMissing = async (path: string) => {
  try {
    await NodeFSP.lstat(path);
    return false;
  } catch (cause) {
    if (cause instanceof Error && "code" in cause && cause.code === "ENOENT") return true;
    throw cause;
  }
};
const durableWrite = async (path: string, text: string) => {
  await NodeFSP.mkdir(NodePath.dirname(path), { recursive: true });
  const temp = `${path}.${NodeCrypto.randomUUID()}.tmp`;
  try {
    const file = await NodeFSP.open(temp, "wx", 0o600);
    try {
      await file.writeFile(text);
      await file.sync();
    } finally {
      await file.close();
    }
    await NodeFSP.rename(temp, path);
    const directory = await NodeFSP.open(NodePath.dirname(path), "r");
    try {
      await directory.sync();
    } finally {
      await directory.close();
    }
  } finally {
    await NodeFSP.rm(temp, { force: true });
  }
};

export const layer = Layer.effect(
  SourceRecordingService,
  Effect.gen(function* () {
    const store = yield* SourceLocationStore;
    const registry = yield* SourceLocationRegistry;
    const git = yield* GitVcsDriver;
    const checkpoints = yield* CheckpointStore;
    const identities = yield* RepositoryIdentityResolver;
    const config = yield* ServerConfig;
    const repositoryLocks = yield* KeyedLock.make<string>();
    const repositorySlots = yield* Semaphore.make(REPOSITORY_CONCURRENCY);
    // Even several finishing turns leave one slot for an unrelated turn to start.
    const captureSlots = yield* Semaphore.make(REPOSITORY_CONCURRENCY - 1);
    const arrival = yield* Semaphore.make(1);
    const admission = yield* Semaphore.make(1);
    const activity = yield* Semaphore.make(RECORDING_PERMITS);
    const now = DateTime.now.pipe(Effect.map(DateTime.formatIso));
    const wrap = <A, E, R>(message: string, action: Effect.Effect<A, E, R>) =>
      action.pipe(
        Effect.mapError((cause) =>
          isSourceRecordingError(cause)
            ? cause
            : new SourceRecordingError({
                message: isSourceLocationRegistryError(cause) ? cause.message : message,
                cause,
              }),
        ),
      );
    const io = <A>(action: () => Promise<A>) =>
      Effect.tryPromise({
        try: action,
        catch: (cause) =>
          new SourceRecordingError({
            message: "Source recording filesystem operation failed.",
            cause,
          }),
      });
    const spool = (location: SourceLocation) =>
      NodePath.join(config.stateDir, "source-recording", encodeURIComponent(location.id));
    const prefix = (location: SourceLocation) => gitRecordingRefPrefix(location.id);
    const health = Effect.fn("SourceRecordingService.health")(function* (
      location: SourceLocation,
      state: SourceRecordingHealth["state"],
      error: string | null = null,
    ) {
      yield* store.setHealth({ locationId: location.id, state, error, checkedAt: yield* now });
    });
    const failLocation = <A, E, R>(location: SourceLocation, action: Effect.Effect<A, E, R>) =>
      wrap("Source recording failed.", action).pipe(
        Effect.tapError((error) => health(location, "incomplete", error.message)),
      );
    const recordGap = Effect.fn("SourceRecordingService.recordGap")(function* (
      location: SourceLocation,
      key: string,
      reason: string,
    ) {
      yield* store.append([
        {
          id: hash(`${location.id}\ngap\n${key}`),
          locationId: location.id,
          observedAt: yield* now,
          payload: { type: "coverage-gap", reason, evidence: [] },
        },
      ]);
    });
    const command = (
      location: SourceLocation,
      args: ReadonlyArray<string>,
      allowNonZeroExit = false,
    ) =>
      git
        .execute({
          operation: "SourceRecording",
          cwd: location.cwd,
          args,
          allowNonZeroExit,
          maxOutputBytes: 8 * 1024 * 1024,
        })
        .pipe(
          Effect.filterOrFail(
            (result) => !result.stdoutTruncated,
            () =>
              new SourceRecordingError({
                message: "Source recording Git output exceeded its limit.",
              }),
          ),
        );
    const repositoryCommand = Effect.fn("SourceRecordingService.repositoryCommand")(function* (
      location: SourceLocation,
      args: ReadonlyArray<string>,
    ) {
      yield* registry.validateRepository(location);
      return yield* git.execute({
        operation: "SourceRecording.history",
        cwd: location.gitCommonDirectory!,
        args: [`--git-dir=${location.gitCommonDirectory}`, ...args],
        maxOutputBytes: 8 * 1024 * 1024,
      });
    });
    const resolve = (location: SourceLocation, ref: string) =>
      command(
        location,
        ["rev-parse", "--verify", "--end-of-options", `${ref}^{commit}`],
        true,
      ).pipe(
        Effect.map((result) =>
          result.exitCode === 0 && isOid(result.stdout.trim()) ? result.stdout.trim() : null,
        ),
      );
    /** HEAD's commit and branch, and whether the folder matches that commit exactly. */
    const readHead = (location: SourceLocation) =>
      checkpoints.readHead(location.cwd).pipe(
        // A folder whose status fails can still be recorded with a full snapshot.
        Effect.catch(() =>
          Effect.map(resolve(location, "HEAD"), (head) => ({ head, branch: null, clean: false })),
        ),
      );
    /**
     * The commit of `snapshotRef`, null when absent, and the branch `origin` calls its default
     * with its commit. Null for the branch leaves other remotes and unusual refs to Git's own lookup.
     */
    const readBaselineRefs = Effect.fn("SourceRecordingService.readBaselineRefs")(function* (
      location: SourceLocation,
      snapshotRef: string,
    ) {
      const { stdout } = yield* command(location, [
        "for-each-ref",
        "--format=%(refname) %(objecttype) %(objectname) %(symref)",
        snapshotRef,
        "refs/remotes/origin/HEAD",
      ]);
      let snapshotCommit: string | null = null;
      let target: { readonly ref: string; readonly commit: string } | null = null;
      for (const line of stdout.split("\n")) {
        const [ref, type, commit, symref] = line.split(" ");
        if (type !== "commit" || commit === undefined) continue;
        if (ref === snapshotRef) snapshotCommit = commit;
        else if (ref === "refs/remotes/origin/HEAD" && symref?.startsWith("refs/remotes/origin/"))
          target = { ref: symref, commit };
      }
      return { snapshotCommit, target };
    });
    /** Update refs without the recorder's own hooks. */
    const updateRefs = Effect.fn("SourceRecordingService.updateRefs")(function* (
      operation: string,
      gitCommonDirectory: string,
      args: ReadonlyArray<string>,
      stdin?: string,
    ) {
      const emptyHooks = NodePath.join(config.stateDir, "source-recording", "no-hooks");
      yield* io(() => NodeFSP.mkdir(emptyHooks, { recursive: true }));
      yield* git.execute({
        operation,
        cwd: gitCommonDirectory,
        args: [`--git-dir=${gitCommonDirectory}`, "-c", `core.hooksPath=${emptyHooks}`, ...args],
        ...(stdin === undefined ? {} : { stdin }),
      });
    });
    // Recording leaves loose refs behind. Git's automatic maintenance packs them through the
    // hooks, one ref at a time, which held repositories for many minutes. Git decides here
    // whether packing is due; a Git without `--auto`, or a busy ref, leaves it for later.
    const packRefs = (gitCommonDirectory: string) =>
      updateRefs("SourceRecording.packRefs", gitCommonDirectory, [
        "pack-refs",
        "--all",
        "--prune",
        "--auto",
      ]).pipe(
        Effect.catch((cause) =>
          Effect.logDebug("Source recording refs were not packed", { gitCommonDirectory, cause }),
        ),
      );
    const pin = Effect.fn("SourceRecordingService.pin")(function* (
      location: SourceLocation,
      key: string,
      values: ReadonlyArray<string | null>,
    ) {
      const oids = [...new Set(values.filter(isOid))];
      if (!oids.length) return;
      yield* registry.validateRepository(location);
      yield* updateRefs(
        "SourceRecording.pin",
        location.gitCommonDirectory!,
        ["update-ref", "--stdin"],
        oids.map((oid) => `update ${prefix(location)}${key}/${oid} ${oid}`).join("\n") + "\n",
      );
    });
    /**
     * Import every finished callback. Returns whether some are unfinished: Git is still
     * running them, so their evidence stays in the spool for the next import.
     */
    const importFinished = (location: SourceLocation) =>
      io(async () => {
        await NodeFSP.mkdir(spool(location), { recursive: true });
        const files = await NodeFSP.readdir(spool(location));
        const events: Array<SourceRecordingEvent> = [];
        for (const file of files.sort()) {
          if (!file.endsWith(".json")) continue;
          const event = decodeEvent(
            await NodeFSP.readFile(NodePath.join(spool(location), file), "utf8"),
          );
          if (event.locationId !== location.id || file !== `${event.id}.json`)
            throw new Error("Source recorder spool identity mismatch.");
          events.push(event);
        }
        return events.sort(
          (left, right) =>
            left.observedAt.localeCompare(right.observedAt) || left.id.localeCompare(right.id),
        );
      }).pipe(
        Effect.flatMap((events) =>
          Effect.gen(function* () {
            yield* store.append(events);
            yield* io(async () => {
              for (const event of events) {
                // Import before deletion; after a crash the unique event ID makes replay harmless.
                await NodeFSP.rm(NodePath.join(spool(location), `${event.id}.pending`), {
                  force: true,
                });
                await NodeFSP.rm(NodePath.join(spool(location), `${event.id}.json`), {
                  force: true,
                });
                await NodeFSP.rm(NodePath.join(spool(location), `${event.id}.owner`), {
                  force: true,
                });
              }
            });
            const observedAt = yield* now;
            const recovered = yield* io(async () => {
              const directory = spool(location);
              const files = await NodeFSP.readdir(directory);
              const handled = new Set<string>();
              const result: Array<{ event: SourceRecordingEvent; files: string[] }> = [];
              // A failed callback is final; unfinished callbacks need proof that their
              // shell exited. Never take a live human Git invocation away from it.
              const ids = new Set(
                files
                  .filter((name) => name.endsWith(".owner") || name.endsWith(".error"))
                  .map((name) => name.slice(0, -6)),
              );
              for (const id of ids) {
                const ownerText = await readOptional(NodePath.join(directory, `${id}.owner`));
                const errorText = await readOptional(NodePath.join(directory, `${id}.error`));
                if (ownerText === null && errorText === null) continue;
                const names = [`${id}.owner`, `${id}.pending`, `${id}.error`];
                if (ownerText !== null) {
                  const owner = decodeCallbackOwner(ownerText);
                  if (!/^launch-[1-9][0-9]*-[^/]+$/.test(owner.launchFile))
                    throw new Error("Invalid callback launch identity.");
                  handled.add(owner.launchFile);
                  if (
                    errorText === null &&
                    !(await gitRecordingCallbackOwnerExited(
                      owner.pid,
                      NodePath.join(directory, `${id}.owner`),
                    ))
                  )
                    continue;
                  names.push(owner.launchFile);
                } else if (errorText !== null) {
                  const pending = NodePath.basename(decodeCallbackError(errorText).pending);
                  if (pending !== `${id}.pending` && !/^launch-[1-9][0-9]*-[^/]+$/.test(pending))
                    throw new Error("Invalid failed callback identity.");
                  names.push(pending);
                }
                const completed = await readOptional(NodePath.join(directory, `${id}.json`));
                const evidence = [];
                for (const name of new Set(names)) {
                  const contents = await readOptional(NodePath.join(directory, name));
                  if (contents !== null) evidence.push({ name, contents });
                  handled.add(name);
                }
                let event: SourceRecordingEvent;
                if (completed !== null) {
                  event = decodeEvent(completed);
                  if (event.locationId !== location.id || event.id !== id)
                    throw new Error("Source recorder spool identity mismatch.");
                  names.push(`${id}.json`);
                } else {
                  event = {
                    id: hash(`${location.id}\ncallback-gap\n${id}`),
                    locationId: location.id,
                    observedAt,
                    payload: {
                      type: "coverage-gap",
                      reason:
                        "A Git callback failed or its process exited before recording completed.",
                      evidence,
                    },
                  };
                }
                result.push({ event, files: [...new Set(names)] });
              }
              for (const name of files) {
                if (handled.has(name)) continue;
                const launch = /^launch-([1-9][0-9]*)-[^/]+$/.exec(name);
                if (
                  !launch ||
                  !(await gitRecordingCallbackOwnerExited(
                    Number(launch[1]),
                    NodePath.join(directory, name),
                  ))
                )
                  continue;
                const contents = await readOptional(NodePath.join(directory, name));
                if (contents === null) continue;
                result.push({
                  files: [name],
                  event: {
                    id: hash(`${location.id}\ncallback-gap\n${name}`),
                    locationId: location.id,
                    observedAt,
                    payload: {
                      type: "coverage-gap",
                      reason:
                        "The Git recorder process did not start or exited before publishing its callback identity.",
                      evidence: [{ name, contents }],
                    },
                  },
                });
              }
              return result;
            });
            yield* store.append(recovered.map((item) => item.event));
            return yield* io(async () => {
              for (const item of recovered)
                for (const name of item.files)
                  await NodeFSP.rm(NodePath.join(spool(location), name), { force: true });
              const remaining = await NodeFSP.readdir(spool(location));
              return remaining.some(
                (file) =>
                  file.endsWith(".pending") ||
                  file.endsWith(".error") ||
                  file.endsWith(".owner") ||
                  file.startsWith("launch-"),
              );
            });
          }),
        ),
      );
    const unfinishedCallbacks =
      "Git recorder has active or unidentified callback evidence. Retry when Git finishes.";
    const recorderElsewhere =
      "Another Seszat environment records Git operations in this repository. This one records its own snapshots and the worktree's HEAD history.";
    const recorderMissing =
      "Git operations are not recorded here until the next turn starts in this location.";
    /** Import a location whose recording must be complete before the caller goes on. */
    const importSpool = Effect.fn("SourceRecordingService.importSpool")(function* (
      location: SourceLocation,
    ) {
      if (yield* importFinished(location))
        return yield* new SourceRecordingError({ message: unfinishedCallbacks });
    });
    const reflogPath = (location: SourceLocation) =>
      NodePath.join(location.gitDirectory!, "logs", "HEAD");
    const reflogFastState = new Map<
      string,
      {
        readonly size: bigint;
        readonly mtimeNs: bigint;
        readonly ctimeNs: bigint;
        readonly ino: bigint;
        readonly lastEntry: string;
        readonly observedLength: number;
      }
    >();
    const statReflog = (file: string) =>
      io(async () => {
        try {
          return await NodeFSP.stat(file, { bigint: true });
        } catch (cause) {
          if (cause instanceof Error && "code" in cause && cause.code === "ENOENT") return null;
          throw cause;
        }
      });
    const readReflogAppendedLines = (
      file: string,
      previousSize: number,
      currentSize: number,
      lastEntry: string,
    ) =>
      io(async () => {
        const entryBytes = Buffer.byteLength(lastEntry, "utf8");
        // Verify `<previousEntry>\n` immediately precedes `previousSize` before trusting a tail read.
        const boundaryStart = previousSize - entryBytes - 1;
        if (boundaryStart < 0) return null;
        const readStart = boundaryStart > 0 ? boundaryStart - 1 : 0;
        const handle = await NodeFSP.open(file, "r");
        try {
          const length = currentSize - readStart;
          const buffer = Buffer.allocUnsafe(length);
          let offset = 0;
          while (offset < length) {
            const { bytesRead } = await handle.read(
              buffer,
              offset,
              length - offset,
              readStart + offset,
            );
            if (bytesRead === 0) return null;
            offset += bytesRead;
          }
          const entryOffset = boundaryStart - readStart;
          if (boundaryStart > 0 && buffer[entryOffset - 1] !== 0x0a) return null;
          if (buffer[entryOffset + entryBytes] !== 0x0a) return null;
          if (buffer.toString("utf8", entryOffset, entryOffset + entryBytes) !== lastEntry)
            return null;
          return buffer
            .toString("utf8", previousSize - readStart)
            .split("\n")
            .filter(Boolean);
        } finally {
          await handle.close();
        }
      });
    const reflogText = (location: SourceLocation) => io(() => readOptional(reflogPath(location)));
    const initializeCursor = Effect.fn("SourceRecordingService.initializeCursor")(function* (
      location: SourceLocation,
    ) {
      if (yield* store.cursor(location.id)) return;
      const file = reflogPath(location);
      const beforeStat = yield* statReflog(file);
      const text = beforeStat === null ? "" : ((yield* reflogText(location)) ?? "");
      const lines = text.split("\n").filter(Boolean);
      const lastEntry = lines.at(-1) ?? "";
      yield* store.setCursor(location.id, {
        lastEntry,
        observedLength: lines.length,
      });
      if (beforeStat !== null) {
        reflogFastState.set(location.id, {
          size: beforeStat.size,
          mtimeNs: beforeStat.mtimeNs,
          ctimeNs: beforeStat.ctimeNs,
          ino: beforeStat.ino,
          lastEntry,
          observedLength: lines.length,
        });
      }
    });
    const importReflog = Effect.fn("SourceRecordingService.importReflog")(function* (
      location: SourceLocation,
    ) {
      const cursor = yield* store.cursor(location.id);
      if (!cursor) return yield* initializeCursor(location);
      const file = reflogPath(location);
      const stat = yield* statReflog(file);
      if (stat === null) {
        reflogFastState.delete(location.id);
        if (cursor.observedLength === 0 && cursor.lastEntry === "") return;
      } else {
        if (stat.size === 0n && cursor.observedLength === 0 && cursor.lastEntry === "") return;
        const cached = reflogFastState.get(location.id);
        if (
          cached !== undefined &&
          cached.size === stat.size &&
          cached.mtimeNs === stat.mtimeNs &&
          cached.ctimeNs === stat.ctimeNs &&
          cached.ino === stat.ino &&
          cached.lastEntry === cursor.lastEntry &&
          cached.observedLength === cursor.observedLength
        )
          return;
        if (
          cached !== undefined &&
          cached.ino === stat.ino &&
          stat.size > cached.size &&
          cached.lastEntry === cursor.lastEntry &&
          cached.observedLength === cursor.observedLength &&
          cached.lastEntry.length > 0 &&
          stat.size <= BigInt(Number.MAX_SAFE_INTEGER)
        ) {
          const appended = yield* readReflogAppendedLines(
            file,
            Number(cached.size),
            Number(stat.size),
            cursor.lastEntry,
          );
          if (appended !== null) {
            if (appended.length === 0) {
              reflogFastState.set(location.id, {
                size: stat.size,
                mtimeNs: stat.mtimeNs,
                ctimeNs: stat.ctimeNs,
                ino: stat.ino,
                lastEntry: cursor.lastEntry,
                observedLength: cursor.observedLength,
              });
              return;
            }
            const events: Array<SourceRecordingEvent> = [];
            const retainedOids: Array<string> = [];
            const observedAt = yield* now;
            for (let offset = 0; offset < appended.length; offset++) {
              const line = appended[offset]!;
              const lineIndex = cursor.observedLength + offset;
              // Git omits the tab when an entry has no message (e.g. worktree creation).
              const match = /^([a-f0-9]+) ([a-f0-9]+) [^\t]*(?:\t(.*))?$/.exec(line);
              if (!match)
                return yield* new SourceRecordingError({
                  message: "The worktree HEAD reflog contains an unreadable entry.",
                });
              const id = hash(`${location.id}\n${lineIndex}\n${line}`);
              const oldOid = match[1]!,
                newOid = match[2]!;
              retainedOids.push(oldOid, newOid);
              events.push({
                id,
                locationId: location.id,
                observedAt,
                payload: { type: "reflog", oldOid, newOid, message: match[3] ?? "" },
              });
            }
            const nextLength = cursor.observedLength + appended.length;
            const nextLastEntry = appended.at(-1)!;
            yield* pin(location, "reflog", retainedOids);
            yield* store.append(events);
            yield* store.setCursor(location.id, {
              lastEntry: nextLastEntry,
              observedLength: nextLength,
            });
            reflogFastState.set(location.id, {
              size: stat.size,
              mtimeNs: stat.mtimeNs,
              ctimeNs: stat.ctimeNs,
              ino: stat.ino,
              lastEntry: nextLastEntry,
              observedLength: nextLength,
            });
            return;
          }
        }
      }
      const text = stat === null ? "" : ((yield* reflogText(location)) ?? "");
      const lines = text.split("\n").filter(Boolean);
      const nextLastEntry = lines.at(-1) ?? "";
      if (cursor.observedLength === lines.length && cursor.lastEntry === nextLastEntry) {
        if (stat !== null) {
          reflogFastState.set(location.id, {
            size: stat.size,
            mtimeNs: stat.mtimeNs,
            ctimeNs: stat.ctimeNs,
            ino: stat.ino,
            lastEntry: nextLastEntry,
            observedLength: lines.length,
          });
        }
        return;
      }
      let start = cursor.observedLength;
      if (start > 0 && lines[start - 1] !== cursor.lastEntry) {
        const retained = lines.lastIndexOf(cursor.lastEntry);
        if (retained < 0) {
          yield* recordGap(
            location,
            `reflog-${hash(cursor.lastEntry)}-${cursor.observedLength}`,
            "The worktree HEAD reflog was removed or rewritten before reconciliation.",
          );
          start = 0;
        } else start = retained + 1;
      }
      const events: Array<SourceRecordingEvent> = [];
      const retainedOids: Array<string> = [];
      const observedAt = yield* now;
      for (let i = start; i < lines.length; i++) {
        const line = lines[i]!;
        // Git omits the tab when an entry has no message (e.g. worktree creation).
        const match = /^([a-f0-9]+) ([a-f0-9]+) [^\t]*(?:\t(.*))?$/.exec(line);
        if (!match)
          return yield* new SourceRecordingError({
            message: "The worktree HEAD reflog contains an unreadable entry.",
          });
        const id = hash(`${location.id}\n${i}\n${line}`);
        const oldOid = match[1]!,
          newOid = match[2]!;
        retainedOids.push(oldOid, newOid);
        events.push({
          id,
          locationId: location.id,
          observedAt,
          payload: { type: "reflog", oldOid, newOid, message: match[3] ?? "" },
        });
      }
      yield* pin(location, "reflog", retainedOids);
      yield* store.append(events);
      yield* store.setCursor(location.id, {
        lastEntry: nextLastEntry,
        observedLength: lines.length,
      });
      if (stat !== null) {
        reflogFastState.set(location.id, {
          size: stat.size,
          mtimeNs: stat.mtimeNs,
          ctimeNs: stat.ctimeNs,
          ino: stat.ino,
          lastEntry: nextLastEntry,
          observedLength: lines.length,
        });
      }
    });
    // Route Git through the server launcher. On Linux, direct execFile would fork the
    // whole server for every check, blocking unrelated work while copying its page tables.
    const runner = yield* ProcessRunner.make();
    const run = Effect.runPromiseWith(yield* Effect.context<never>());
    const runGit = async (cwd: string, args: string[]) => {
      const result = await run(
        runner.run({
          command: "git",
          args: ["-C", cwd, ...args],
          env: unsetInheritedRepositoryEnv(process.env, process.platform),
          timeout: 10_000,
          maxOutputBytes: 1024 * 1024,
          outputMode: "error",
        }),
      );
      if (result.code !== 0)
        throw Object.assign(new Error(result.stderr || "Git recorder command failed."), {
          code: result.code,
        });
      return result.stdout;
    };
    const hookOptions = (location: SourceLocation) => ({
      runGit,
      environmentId: location.environmentId,
      locationId: location.id,
      cwd: location.cwd,
      gitDirectory: location.gitDirectory!,
      gitCommonDirectory: location.gitCommonDirectory!,
      spoolDirectory: spool(location),
    });
    const installHooks = (location: SourceLocation) =>
      Effect.tryPromise({
        try: () => installGitRecordingHooks(hookOptions(location)),
        catch: (cause) =>
          new SourceRecordingError({
            message: cause instanceof Error ? cause.message : "Git recorder installation failed.",
            cause,
          }),
      });
    // Git runs one recorder per repository. When another environment owns it, such as the
    // installed server while a development one opens the same worktree, leave its hooks alone:
    // this environment records from the reflog and its own snapshots.
    const recorderOwnedElsewhere = (location: SourceLocation) =>
      io(() => readGitRecordingOwner(hookOptions(location))).pipe(
        Effect.map((owner) => owner !== null && owner !== location.environmentId),
      );
    // A sound binding costs no write. Wrappers name this process's interpreter, which a
    // restart or update removes (an AppImage mounts it per launch). Repair only this
    // location's existing binding.
    const ensureHooks = Effect.fn("SourceRecordingService.ensureHooks")(function* (
      location: SourceLocation,
    ) {
      const status = yield* io(() => checkGitRecordingHooks(hookOptions(location)));
      if (status.ready) return;
      if ((yield* io(() => readGitRecordingLocation(hookOptions(location)))) !== location.id)
        return yield* new SourceRecordingError({
          message: status.error ?? "Git source recording is incomplete.",
        });
      yield* installHooks(location);
    });
    /**
     * Import what Git recorded for a validated location, then confirm its recorder covers it.
     * With `whileGitRuns`, Git still working there, such as maintenance started by someone
     * else's fetch, only leaves the recording incomplete until the next import.
     */
    const settle = Effect.fn("SourceRecordingService.settle")(function* (
      location: SourceLocation,
      options?: { readonly whileGitRuns: boolean },
    ) {
      if (location.kind !== "git-worktree")
        return yield* health(location, location.kind === "forge-mirror" ? "read-only" : "not-git");
      const unfinished = yield* importFinished(location);
      if (unfinished && !options?.whileGitRuns)
        return yield* new SourceRecordingError({ message: unfinishedCallbacks });
      yield* importReflog(location);
      if (yield* recorderOwnedElsewhere(location))
        return yield* health(location, "incomplete", recorderElsewhere);
      // The other environment has left. The next prepare installs this one's recorder.
      if ((yield* io(() => readGitRecordingLocation(hookOptions(location)))) === null)
        return yield* health(location, "incomplete", recorderMissing);
      yield* ensureHooks(location);
      yield* unfinished
        ? health(location, "incomplete", unfinishedCallbacks)
        : health(location, "ready");
    });
    // A clone removed with its folder took its recorded refs along: nothing is left to check,
    // also when the thread has cloned to the same path again since.
    const removedWithRepository = (
      location: SourceLocation,
      { state }: { readonly state: string },
    ) => (state === "retained" ? registry.isRepositoryGone(location) : Effect.succeed(false));
    const reconcileLocation = (location: SourceLocation) =>
      failLocation(
        location,
        Effect.gen(function* () {
          const previous = yield* store.get(location.id);
          // Released meanwhile, or adopted as a reference: those stay read-only until
          // working adoption.
          if (previous === null || previous.releasePending || previous.health.state === "read-only")
            return;
          if (yield* removedWithRepository(location, previous.health)) return;
          const available = yield* Effect.result(registry.validate(location));
          if (available._tag === "Failure") {
            if (
              previous.health.state !== "retained" &&
              !(yield* io(() => pathMissing(location.cwd)))
            )
              return yield* available.failure;
            if (location.kind === "git-worktree") {
              yield* registry.validateRepository(location);
              yield* importSpool(location);
              if (previous.health.state !== "retained")
                yield* recordGap(
                  location,
                  "directory-removed",
                  "The directory was removed outside Seszat before its final source snapshot.",
                );
            }
            return yield* health(location, "retained");
          }
          yield* settle(location);
        }),
      );
    const snapshot = Effect.fn("SourceRecordingService.snapshot")(function* (
      location: SourceLocation,
      key: string,
      cleanHead: string | null = null,
    ) {
      const input = {
        cwd: location.cwd,
        checkpointRef: CheckpointRef.make(`${prefix(location)}${key}/snapshot`),
      };
      if (cleanHead !== null)
        return yield* checkpoints.captureHeadCheckpoint({ ...input, head: cleanHead });
      yield* checkpoints.captureCheckpoint(input);
      const result = yield* resolve(location, input.checkpointRef);
      if (result === null)
        return yield* new SourceRecordingError({ message: "Source snapshot was not retained." });
      return result;
    });
    const prepareLocation = Effect.fn("SourceRecordingService.prepareLocation")(function* (
      input: PrepareSourceInput,
      expectedRecordingRoot: string,
    ) {
      // A registered working location is verified in place. Anything else is adopted, which
      // registers it and may publish its marker.
      const known = input.location;
      const registered = known === undefined ? null : yield* store.get(known.id);
      let location: SourceLocation;
      if (known !== undefined && registered === null)
        return yield* new SourceRecordingError({
          message: "The working location is no longer registered.",
        });
      if (known !== undefined && registered !== null && registered.health.state !== "read-only") {
        yield* registry.validate(known);
        location = known;
      } else {
        location = yield* registry.adopt({
          cwd: input.cwd,
          mode: "working",
          expectedRecordingRoot,
        });
        if (known !== undefined && location.id !== known.id)
          return yield* new SourceRecordingError({
            message: `Working location '${input.cwd}' was replaced by another directory instance.`,
          });
      }
      return yield* failLocation(
        location,
        Effect.gen(function* () {
          const id = hash(`${input.threadId}\n${input.baselineKey}\n${location.id}`);
          if ((registered ?? (yield* store.get(location.id)))?.releasePending)
            return yield* new SourceRecordingError({
              message:
                "This source location is still being released. Retry after retention completes.",
            });
          if (location.kind === "git-worktree" && !(yield* recorderOwnedElsewhere(location))) {
            const boundId = yield* io(() => readGitRecordingLocation(hookOptions(location)));
            // Binding a Git directory is the only installation; an existing binding is
            // checked, and repaired if needed, by settle below.
            if (boundId !== location.id) {
              yield* initializeCursor(location);
              yield* importSpool(location);
              if (boundId !== null) {
                const old = yield* store.get(LocationId.make(boundId));
                if (
                  !old ||
                  old.location.gitDirectory !== location.gitDirectory ||
                  (yield* Effect.result(registry.validate(old.location)))._tag === "Success"
                ) {
                  return yield* new SourceRecordingError({
                    message: "The Git recorder belongs to another active or unknown location.",
                  });
                }
                yield* registry.validateRepository(old.location);
                yield* importSpool(old.location);
                // Retire the old claim before changing the manifest, so a crash cannot
                // leave it blocking cleanup of the replacement at the same path.
                if (old.health.state !== "retained")
                  yield* recordGap(
                    old.location,
                    "location-superseded",
                    "The recorded location binding was superseded before its final source snapshot could be confirmed.",
                  );
                yield* health(old.location, "retained");
                yield* io(() => unbindGitRecordingHooks(hookOptions(old.location)));
              }
              yield* installHooks(location);
            }
          }
          // A turn must not wait for, or fail on, Git it did not start.
          yield* settle(location, { whileGitRuns: true });
          const prior = yield* store.baseline(id);
          if (prior) return prior;
          if (location.kind === "forge-mirror")
            return yield* new SourceRecordingError({
              message: "Forge mirrors are read-only. Prepare a worktree before editing.",
            });
          const journalPath = NodePath.join(spool(location), "baselines", `${id}.json`);
          const journal = yield* io(() => readOptional(journalPath));
          let baseline: SourceBaseline;
          if (journal !== null) {
            baseline = yield* decodeBaseline(journal);
            if (
              baseline.id !== id ||
              baseline.locationId !== location.id ||
              baseline.threadId !== input.threadId
            )
              return yield* new SourceRecordingError({
                message: "Source baseline journal identity mismatch.",
              });
          } else {
            const isGit = location.kind === "git-worktree";
            const [{ head: headCommit, branch, clean }, refs] = isGit
              ? yield* Effect.all(
                  [
                    readHead(location),
                    readBaselineRefs(location, `${prefix(location)}baseline-${id}/snapshot`),
                  ],
                  { concurrency: 2 },
                )
              : [
                  { head: null, branch: null, clean: false },
                  { snapshotCommit: null, target: null },
                ];
            if (refs.snapshotCommit !== null)
              return yield* new SourceRecordingError({
                message:
                  "A source baseline snapshot survived without its metadata. Refusing to reinterpret it as the current working tree.",
              });
            let targetRef = input.targetRef ?? null;
            let targetCommit: string | null = null;
            if (isGit && input.targetRef === undefined && refs.target !== null) {
              targetRef = refs.target.ref;
              if (input.pinnedTargetCommit === undefined) targetCommit = refs.target.commit;
            } else if (isGit && input.targetRef === undefined) {
              const remote = yield* git
                .resolvePrimaryRemoteName(location.cwd)
                .pipe(Effect.orElseSucceed(() => null));
              if (remote) {
                const name = yield* git.resolveDefaultBranchName(location.cwd, remote);
                if (name) targetRef = `refs/remotes/${remote}/${name}`;
              }
            }
            if (isGit && targetRef && targetCommit === null)
              targetCommit = yield* resolve(location, input.pinnedTargetCommit ?? targetRef);
            if (input.targetRef && targetCommit === null)
              return yield* new SourceRecordingError({
                message: `Source target ${input.targetRef} could not be resolved.`,
              });
            const mergeBase =
              headCommit === targetCommit
                ? (headCommit ?? "")
                : headCommit && targetCommit
                  ? (yield* command(
                      location,
                      ["merge-base", targetCommit, headCommit],
                      true,
                    )).stdout.trim()
                  : "";
            const dirtyStatus =
              isGit && !clean
                ? (yield* command(location, [
                    "status",
                    "--porcelain=v1",
                    "-z",
                    "--untracked-files=all",
                  ])).stdout
                : "";
            const [snapshotCommit, repository] = isGit
              ? yield* Effect.all(
                  [
                    snapshot(location, `baseline-${id}`, clean ? headCommit : null),
                    identities.resolve(location.cwd),
                  ],
                  { concurrency: 2 },
                )
              : [null, null];
            baseline = {
              id,
              locationId: location.id,
              threadId: input.threadId,
              runId: input.runId,
              cwd: input.cwd,
              capturedAt: yield* now,
              repository,
              branch,
              targetRef,
              targetCommit,
              headCommit,
              baseCommit:
                headCommit && targetCommit ? (isOid(mergeBase) ? mergeBase : null) : headCommit,
              snapshotCommit,
              dirtyStatus,
              eventSequence: yield* store.latestSequence(location.id),
            };
            if (location.kind === "git-worktree")
              yield* pin(location, `baseline-${id}`, [
                headCommit,
                targetCommit,
                baseline.baseCommit,
                snapshotCommit,
              ]);
            yield* io(() => durableWrite(journalPath, encodeBaseline(baseline)));
          }
          yield* store.addBaseline(baseline);
          yield* io(() => NodeFSP.rm(journalPath, { force: true }));
          return baseline;
        }),
      );
    });
    const captureLocation = (
      location: SourceLocation,
      runId: RunId | null,
      key: string,
      stableId?: string,
    ) =>
      failLocation(
        location,
        Effect.gen(function* () {
          // Historical storage may survive the worktree. It never authorizes a snapshot
          // of another directory which later occupies that path.
          const id = stableId ?? hash(`${location.id}\n${key}\n${NodeCrypto.randomUUID()}`);
          const observedAt = yield* now;
          const result = yield* Effect.result(
            Effect.gen(function* () {
              yield* registry.validate(location);
              // Git events from before the snapshot precede its checkpoint.
              if (location.kind === "git-worktree") {
                yield* importSpool(location);
                yield* importReflog(location);
              }
              if (location.kind !== "git-worktree")
                return { headCommit: null, snapshotCommit: null };
              const { head: headCommit, clean } = yield* readHead(location);
              const snapshotCommit = yield* snapshot(location, id, clean ? headCommit : null);
              return { headCommit, snapshotCommit };
            }),
          );
          const event: SourceRecordingEvent = {
            id:
              stableId !== undefined && result._tag === "Failure"
                ? hash(`${id}\nfailed\n${NodeCrypto.randomUUID()}`)
                : id,
            locationId: location.id,
            observedAt,
            payload: {
              type: "checkpoint",
              runId,
              headCommit: result._tag === "Success" ? result.success.headCommit : null,
              snapshotCommit: result._tag === "Success" ? result.success.snapshotCommit : null,
              error: result._tag === "Failure" ? String(result.failure) : null,
            },
          };
          yield* store.append([event]);
          if (result._tag === "Failure")
            return yield* new SourceRecordingError({
              message: "A source checkpoint failed; retained coverage is incomplete.",
              cause: result.failure,
            });
          // The snapshot's own ref updates, and whatever Git did meanwhile, follow it.
          yield* settle(location);
          return event;
        }),
      );
    const authorizedLocation = Effect.fn("SourceRecordingService.authorizedLocation")(function* (
      threadId: ThreadId,
      locationId: LocationId,
    ) {
      const item = yield* store.getForThread(threadId, locationId);
      if (!item)
        return yield* new SourceRecordingError({
          message: "This source location is not attached to the requested conversation history.",
        });
      return item;
    });
    const failed = <A, E>(action: Effect.Effect<A, E>) => wrap("Source recording failed.", action);
    // Close admission while draining active work so new work cannot overtake maintenance.
    // Removal and release cross repository boundaries, so they run alone.
    const exclusive = <A, E>(action: Effect.Effect<A, E>) =>
      failed(admission.withPermit(activity.withPermits(RECORDING_PERMITS)(action)));
    const shared = <A, E>(action: Effect.Effect<A, E>) =>
      admission.withPermit(Effect.void).pipe(Effect.andThen(activity.withPermit(action)));
    // One FIFO queue per common Git directory orders every prepare and capture of its
    // worktrees. Work holds a single repository, and waits for its turn there before it
    // takes server capacity. Captures share a further limit to leave room for starts.
    const inRepository = <A, E>(
      root: string,
      action: Effect.Effect<A, E>,
      limit?: Semaphore.Semaphore,
    ) => {
      const work = repositorySlots.withPermit(shared(action));
      return repositoryLocks.withLock(root, limit ? limit.withPermit(work) : work);
    };
    // Turn starts and turn ends join those queues in the order they were called. Run under
    // `arrival`: the fork has reached its repository queue before the next caller is admitted.
    const queue = <A, E>(root: string, action: Effect.Effect<A, E>, limit?: Semaphore.Semaphore) =>
      inRepository(root, action, limit).pipe(Effect.forkChild({ startImmediately: true }));
    const releaseRecording = Effect.fn("SourceRecordingService.releaseRecording")(function* (
      location: SourceLocation,
    ) {
      // Expiry releases only this instance. No deletion occurs in a Git callback.
      const listed = yield* repositoryCommand(location, [
        "for-each-ref",
        "--format=%(refname)",
        prefix(location),
      ]);
      if (listed.stdoutTruncated)
        return yield* new SourceRecordingError({
          message: "Source reference list exceeded its output limit.",
        });
      const refs = listed.stdout.trim().split("\n").filter(Boolean);
      if (refs.length)
        yield* updateRefs(
          "SourceRecording.expire",
          location.gitCommonDirectory!,
          ["update-ref", "--stdin"],
          refs.map((ref) => `delete ${ref}`).join("\n") + "\n",
        );
      if (!(yield* recorderOwnedElsewhere(location)))
        yield* io(() => unbindGitRecordingHooks(hookOptions(location)));
      reflogFastState.delete(location.id);
    });
    return SourceRecordingService.of({
      checkpoint: Effect.fn("SourceRecordingService.checkpoint")((input) =>
        failed(
          Effect.gen(function* () {
            const { location } = yield* authorizedLocation(input.threadId, input.locationId);
            return yield* inRepository(
              recordingRoot(location),
              Effect.gen(function* () {
                // Read again under the lock: a release may have begun while this waited.
                const { releasePending, health } = yield* authorizedLocation(
                  input.threadId,
                  input.locationId,
                );
                if (releasePending)
                  return yield* new SourceRecordingError({
                    message: "This source location is being released.",
                  });
                if (health.state === "read-only")
                  return yield* new SourceRecordingError({
                    message: "A reference location cannot be checkpointed.",
                  });
                const id = hash(`checkpoint\n${input.threadId}\n${input.locationId}\n${input.key}`);
                const existing = yield* store.event(id);
                if (
                  existing?.payload.type === "checkpoint" &&
                  existing.payload.error === null &&
                  existing.payload.snapshotCommit !== null
                )
                  return existing;
                // Restore resets staging to HEAD. Keep staging-only blobs as source-owned
                // trees too, rather than losing versions absent from the visible files.
                if (location.kind === "git-worktree") {
                  yield* registry.validate(location);
                  const index = (yield* command(location, ["write-tree"])).stdout.trim();
                  yield* pin(location, `${id}/index`, [index]);
                }
                return yield* captureLocation(location, null, input.key, id);
              }),
            );
          }),
        ),
      ),
      prepare: Effect.fn("SourceRecordingService.prepare")((input) =>
        failed(
          Effect.gen(function* () {
            const known = input.location;
            if (known !== undefined && known.cwd !== input.cwd)
              return yield* new SourceRecordingError({
                message: `Source location '${known.cwd}' is not registered at '${input.cwd}'.`,
              });
            const root =
              known === undefined ? yield* registry.recordingRoot(input.cwd) : recordingRoot(known);
            const work = yield* arrival.withPermit(queue(root, prepareLocation(input, root)));
            return yield* Fiber.join(work).pipe(Effect.onInterrupt(() => Fiber.interrupt(work)));
          }),
        ),
      ),
      capture: Effect.fn("SourceRecordingService.capture")((input) =>
        failed(
          Effect.gen(function* () {
            const key = `run-${input.runId ?? NodeCrypto.randomUUID()}`;
            // Finding the run's locations is part of arriving: a prepare called after this
            // capture follows it in every repository, even while the lookup is still running.
            const repositories = yield* arrival.withPermit(
              Effect.gen(function* () {
                const locations = yield* store.locationsForRun(input.threadId, input.runId);
                const byRoot = new Map<string, Array<SourceLocation>>();
                for (const location of locations) {
                  const root = recordingRoot(location);
                  byRoot.set(root, [...(byRoot.get(root) ?? []), location]);
                }
                return yield* Effect.forEach(byRoot, ([root, locations]) =>
                  queue(
                    root,
                    Effect.forEach(locations, (location) =>
                      // A release can overtake a queued capture. Recheck this run's ownership
                      // under the lock even when another thread still owns the same directory.
                      store.canCapture(input.threadId, input.runId, location.id).pipe(
                        Effect.flatMap((owned) =>
                          owned
                            ? captureLocation(location, input.runId, key).pipe(Effect.asVoid)
                            : Effect.void,
                        ),
                        Effect.as(null),
                        Effect.catch((error) => Effect.succeed(error)),
                      ),
                    ).pipe(
                      Effect.tap(() =>
                        locations.some((location) => location.kind === "git-worktree")
                          ? packRefs(root)
                          : Effect.void,
                      ),
                    ),
                    captureSlots,
                  ),
                );
              }),
            );
            const failures = (yield* Effect.forEach(repositories, (fiber) =>
              Fiber.join(fiber),
            ).pipe(Effect.onInterrupt(() => Fiber.interruptAll(repositories))))
              .flat()
              .filter((failure) => failure !== null);
            if (failures.length)
              return yield* new SourceRecordingError({
                message: "Source capture failed for one or more locations.",
                cause: failures,
              });
          }),
        ),
      ),
      beforeRemove: Effect.fn("SourceRecordingService.beforeRemove")((input) =>
        exclusive(
          Effect.gen(function* () {
            const path = yield* io(() => canonicalRemovalPath(NodePath.resolve(input.path)));
            for (const {
              location,
              health: previousHealth,
              releasePending,
            } of yield* store.list()) {
              if (!within(path, location.cwd)) continue;
              if (releasePending || previousHealth.state === "read-only") continue;
              if (input.snapshot === false) {
                yield* health(location, "retained");
                continue;
              }
              const validation = yield* Effect.result(registry.validate(location));
              if (validation._tag === "Failure") {
                const missing = yield* io(() => pathMissing(location.cwd));
                if (previousHealth.state === "retained" || missing) {
                  if (location.kind === "git-worktree") {
                    yield* registry.validateRepository(location);
                    yield* importSpool(location);
                  }
                  if (previousHealth.state !== "retained")
                    yield* recordGap(
                      location,
                      "directory-removed",
                      "The directory was removed outside Seszat before its final source snapshot.",
                    );
                  yield* health(location, "retained");
                  continue;
                }
                return yield* validation.failure;
              }
              yield* captureLocation(location, null, `remove-${NodeCrypto.randomUUID()}`);
              yield* health(location, "retained");
            }
          }),
        ),
      ),
      releaseThread: Effect.fn("SourceRecordingService.releaseThread")((threadId) =>
        exclusive(
          Effect.gen(function* () {
            const disposable = yield* store.releasableForThread(threadId);
            for (const location of disposable) {
              const stored = yield* store.get(location.id);
              if (!stored) continue;
              // Reference-only adoption never installs a recorder. Recorded sources
              // keep their recording state after their last baseline is purged.
              const recorded =
                location.kind === "git-worktree" &&
                stored.health.state !== "read-only" &&
                !(yield* removedWithRepository(location, stored.health));
              if (!stored.releasePending) {
                if (recorded) yield* reconcileLocation(location);
                yield* store.beginRelease(location.id, threadId);
              }
              if (!recorded) continue;
              yield* importSpool(location);
              yield* releaseRecording(location);
            }
            // Keep bindings until resource cleanup succeeds, so a failed purge is retryable.
            for (const location of disposable) {
              yield* io(() => NodeFSP.rm(spool(location), { recursive: true, force: true }));
            }
            yield* store.forgetThread(
              threadId,
              disposable.map((location) => location.id),
            );
          }),
        ),
      ),
      releasePreparedLocation: Effect.fn("SourceRecordingService.releasePreparedLocation")(
        (input) =>
          exclusive(
            Effect.gen(function* () {
              const stored = yield* store.get(input.locationId);
              if (stored === null) return true;
              if (!stored.releasePending) yield* registry.validate(stored.location);
              const claimed = yield* store.beginPreparedBaselineRelease(input);
              if (!claimed) return false;
              const location = stored.location;
              const recorded =
                location.kind === "git-worktree" && stored.health.state !== "read-only";
              if (recorded) {
                yield* releaseRecording(location);
                yield* io(() => NodeFSP.rm(spool(location), { recursive: true, force: true }));
              }
              yield* store.completePreparedBaselineRelease(input);
              return true;
            }),
          ),
      ),
      reconcile: Effect.fn("SourceRecordingService.reconcile")(() =>
        failed(
          Effect.gen(function* () {
            // Sequential: recovery takes one unit of server capacity and leaves the rest to turns.
            for (const { location, health: recorded } of yield* store.list()) {
              // A released folder without Git has no evidence left to import.
              if (location.kind === "directory" && recorded.state === "retained") continue;
              yield* inRepository(recordingRoot(location), reconcileLocation(location)).pipe(
                Effect.catch((error) =>
                  Effect.logWarning(error.message, { locationId: location.id }),
                ),
              );
            }
          }),
        ),
      ),
      list: Effect.fn("SourceRecordingService.list")((threadId) =>
        failed(store.forThread(threadId)),
      ),
      read: Effect.fn("SourceRecordingService.read")((input) =>
        failed(
          Effect.gen(function* () {
            const { location } = yield* authorizedLocation(input.threadId, input.locationId);
            yield* inRepository(recordingRoot(location), reconcileLocation(location)).pipe(
              Effect.ignore,
            );
            const current = yield* store.get(location.id);
            if (!current)
              return yield* new SourceRecordingError({ message: "Source history expired." });
            return {
              ...current,
              baselines: yield* store.baselines(input.threadId, location.id),
              baselineCount: yield* store.baselineCount(input.threadId, location.id),
              ...(yield* store.events(location.id, input.afterSequence ?? 0, input.limit ?? 100)),
              latestSequence: yield* store.latestSequence(location.id),
            };
          }),
        ),
      ),
      diff: Effect.fn("SourceRecordingService.diff")((input) =>
        failed(
          shared(
            Effect.gen(function* () {
              const { location } = yield* authorizedLocation(input.threadId, input.locationId);
              if (location.kind !== "git-worktree")
                return yield* new SourceRecordingError({
                  message: "This location has no Git source coverage.",
                });
              if (!isOid(input.from) || !isOid(input.to))
                return yield* new SourceRecordingError({
                  message: "Source diff revisions must be recorded full object IDs.",
                });
              const retained = new Set(
                (yield* repositoryCommand(location, [
                  "for-each-ref",
                  "--format=%(objectname)",
                  prefix(location),
                ])).stdout
                  .trim()
                  .split("\n"),
              );
              if (!retained.has(input.from) || !retained.has(input.to))
                return yield* new SourceRecordingError({
                  message: "The requested revisions are not retained for this source location.",
                });
              const result = yield* repositoryCommand(location, [
                "diff",
                "--no-ext-diff",
                "--no-textconv",
                input.from,
                input.to,
                "--",
              ]);
              if (result.stdoutTruncated)
                return yield* new SourceRecordingError({
                  message: "Source diff exceeded its output limit.",
                });
              return result.stdout;
            }),
          ),
        ),
      ),
    });
  }),
);
