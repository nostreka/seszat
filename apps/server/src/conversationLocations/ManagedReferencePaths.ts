import { ManagedReference } from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as Semaphore from "effect/Semaphore";
import * as Schema from "effect/Schema";
import { lstat, readFile, unlink } from "node:fs/promises";
import { basename, join } from "node:path";

export const managedStoreRoot = (baseDir: string) => join(baseDir, "managed-repositories");
export const managedViewRoot = (worktreesDir: string) => join(worktreesDir, "references");
export const managedViewRef = (cwd: string) => `refs/seszat/views/${basename(cwd)}`;

// Only publication/eligibility and final removal share this lock. Git transfers
// are serialized per store separately. Take this before entering SQLite.
export const withManagedReferenceLock = Semaphore.makeUnsafe(1).withPermits(1);

const ViewRecord = Schema.Struct({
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

export const readManagedView = (cwd: string) =>
  Effect.tryPromise(async () => {
    const file = cwd + ".json";
    if (!(await lstat(file)).isFile()) return null;
    const record = decodeRecord(await readFile(file, "utf8"));
    return record.cwd === cwd &&
      record.ref === managedViewRef(cwd) &&
      /^(?:[0-9a-f]{40}|[0-9a-f]{64})$/.test(record.commitSha)
      ? record
      : null;
  }).pipe(Effect.orElseSucceed(() => null));

export const removeManagedViewRecord = (cwd: string) =>
  Effect.tryPromise(() => unlink(cwd + ".json")).pipe(Effect.ignore({ log: true }));
