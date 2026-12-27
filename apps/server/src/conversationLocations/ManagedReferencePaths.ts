import { ManagedReference } from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as Semaphore from "effect/Semaphore";
import * as Schema from "effect/Schema";
import { lstat, readFile, unlink } from "node:fs/promises";
import { basename, join } from "node:path";
import type { GitVcsDriver } from "../vcs/GitVcsDriver.ts";

export const managedStoreRoot = (baseDir: string) => join(baseDir, "managed-repositories");
export const managedViewRoot = (worktreesDir: string) => join(worktreesDir, "references");
export const managedViewRef = (cwd: string) => `refs/seszat/views/${basename(cwd)}`;

// Only publication/eligibility and final removal share this lock. Git transfers
// are serialized per store separately. Take this before entering SQLite.
export const withManagedReferenceLock = Semaphore.makeUnsafe(1).withPermits(1);

const ViewRecord = Schema.Struct({
  pending: Schema.optionalKey(Schema.Literal(true)),
  cwd: Schema.String,
  store: Schema.String,
  ref: Schema.String,
  reference: Schema.optionalKey(ManagedReference),
  commitSha: Schema.String,
  createdAt: Schema.String,
  directoryIdentity: Schema.String,
  gitCommonDirectoryIdentity: Schema.String,
});
export type ManagedViewRecord = typeof ViewRecord.Type;
const decodeRecord = Schema.decodeUnknownSync(Schema.fromJsonString(ViewRecord));

export const managedDirectoryIdentity = (cwd: string) =>
  Effect.tryPromise(async () => {
    const stat = await lstat(cwd, { bigint: true });
    return stat.isDirectory() ? `${stat.dev}:${stat.ino}:${stat.birthtimeNs}` : null;
  }).pipe(Effect.orElseSucceed(() => null));

export const readManagedViewRecord = (cwd: string) =>
  Effect.tryPromise(async () => {
    const file = cwd + ".json";
    if (!(await lstat(file)).isFile()) return null;
    const record = decodeRecord(await readFile(file, "utf8"));
    return record.cwd === cwd &&
      record.ref === managedViewRef(cwd) &&
      (!record.pending || record.reference?.commitSha === record.commitSha) &&
      /^(?:[0-9a-f]{40}|[0-9a-f]{64})$/.test(record.commitSha)
      ? record
      : null;
  }).pipe(Effect.orElseSucceed(() => null));

// Ordinary attachments must not publish a checkout that is still being prepared.
export const readManagedView = (cwd: string) =>
  readManagedViewRecord(cwd).pipe(Effect.map((record) => (record?.pending ? null : record)));

export const managedViewRefState = Effect.fnUntraced(function* (
  git: GitVcsDriver["Service"],
  { store, ref, commitSha }: ManagedViewRecord,
) {
  const result = yield* git.execute({
    cwd: store,
    operation: "ManagedReferences.verifyRef",
    args: ["for-each-ref", "--format=%(refname) %(objectname) %(symref)", ref],
  });
  if (result.exitCode !== 0 || result.stdoutTruncated || result.stderrTruncated || result.stderr)
    return "changed";
  if (!result.stdout) return "absent";
  return result.stdout.trimEnd() === `${ref} ${commitSha}` ? "retained" : "changed";
});

export const managedPathAbsent = (target: string) =>
  Effect.tryPromise(async () => {
    try {
      await lstat(target);
      return false;
    } catch (cause) {
      return cause instanceof Error && "code" in cause && cause.code === "ENOENT";
    }
  });

// Even an empty or missing folder can still have a Git registration. Git can
// omit a partial admin directory from the list if interrupted during add.
export const isManagedViewUnregistered = Effect.fnUntraced(function* (
  git: GitVcsDriver["Service"],
  { store, cwd }: ManagedViewRecord,
) {
  if (!(yield* managedPathAbsent(join(store, ".git", "worktrees", basename(cwd))))) return false;
  const listed = yield* git.execute({
    operation: "ManagedReferences.verifyUnregistered",
    cwd: store,
    args: ["worktree", "list", "--porcelain", "-z"],
  });
  return (
    listed.exitCode === 0 &&
    !listed.stdoutTruncated &&
    !listed.stderrTruncated &&
    !listed.stderr &&
    listed.stdout.startsWith(`worktree ${store}\0`) &&
    !listed.stdout.split("\0").includes(`worktree ${cwd}`)
  );
});

export const removeManagedViewRecord = (cwd: string) =>
  Effect.tryPromise(() => unlink(cwd + ".json")).pipe(Effect.ignore({ log: true }));
