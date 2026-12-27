import {
  ConversationLocationError,
  ManagedReference,
  type ConversationLocationPreparation,
  type SourceLocation,
} from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as DateTime from "effect/DateTime";
import type * as FileSystem from "effect/FileSystem";
import type * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import { randomUUID } from "node:crypto";
import type { ServerConfig } from "../config.ts";
import type { GitVcsDriver } from "../vcs/GitVcsDriver.ts";
import { worktreeDisk, worktreeMinimumFreeBytes } from "../workspace/worktreeDisk.ts";
import { MANAGED_REFERENCE_MARKER } from "../workspace/ForgePathAccess.ts";
import { makeManagedRepositoryGit, isOfflineError } from "./ManagedRepositoryGit.ts";
import {
  managedDirectoryIdentity,
  managedStoreRoot,
  managedViewRoot,
  managedViewRef,
  readManagedView,
  withManagedReferenceLock,
  type ManagedViewRecord,
} from "./ManagedReferencePaths.ts";
import { namedReferenceSource } from "./RepositoryCheckouts.ts";

type Dependencies = {
  git: GitVcsDriver["Service"];
  fs: FileSystem.FileSystem;
  path: Path.Path;
  config: ServerConfig["Service"];
};
const fail = (message: string) => new ConversationLocationError({ message });
const decodeReference = Schema.decodeEffect(Schema.fromJsonString(ManagedReference));
const currentRef = "refs/seszat/last-verified";
const now = DateTime.now.pipe(Effect.map(DateTime.formatIso));
const validSha = /^(?:[0-9a-f]{40}|[0-9a-f]{64})$/;

export const makeManagedReferences = (deps: Dependencies) => {
  const { fs, path, config, git } = deps;
  const driver = makeManagedRepositoryGit({ fs, path, git });
  const stores = managedStoreRoot(config.baseDir);
  const views = managedViewRoot(config.worktreesDir);

  const privateRoot = Effect.fn("ManagedReferences.root")(function* (root: string) {
    yield* fs.makeDirectory(root, { recursive: true, mode: 0o700 });
    if (!(yield* managedDirectoryIdentity(root)))
      return yield* fail("Cannot verify managed storage directory.");
    const marker = path.join(root, MANAGED_REFERENCE_MARKER);
    if (!(yield* fs.exists(marker)))
      yield* fs.writeFileString(marker, "", { flag: "wx", mode: 0o600 }).pipe(
        Effect.catchIf(
          (e) => e.reason._tag === "AlreadyExists",
          () => Effect.void,
        ),
      );
    return yield* fs.realPath(root);
  });

  const diskCheck = Effect.fn("ManagedReferences.space")(function* (directory: string) {
    const disk = yield* worktreeDisk(directory, path);
    if (disk && disk.freeBytes < worktreeMinimumFreeBytes(disk.totalBytes))
      return yield* fail(
        "Insufficient free space for a repository reference. Existing checkouts were preserved.",
      );
  });

  const write = Effect.fn("ManagedReferences.write")(function* (file: string, value: unknown) {
    const tmp = file + "." + randomUUID() + ".tmp";
    yield* fs.writeFileString(tmp, JSON.stringify(value), { flag: "wx", mode: 0o600 }).pipe(
      Effect.andThen(fs.rename(tmp, file)),
      Effect.onError(() => fs.remove(tmp, { force: true }).pipe(Effect.ignore)),
    );
  });

  const retain = (store: string, ref: string, sha: string) =>
    git
      .execute({
        cwd: store,
        operation: "ManagedReferences.retain",
        args: ["update-ref", ref, sha],
      })
      .pipe(Effect.mapError(() => fail("Could not retain the checked repository commit.")));

  // Registration is evidence of ownership, never a request to read an arbitrary
  // store. Validate both real directories and the Git link before using it.
  const inspect = Effect.fn("ManagedReferences.inspect")(
    function* (cwd: string, expected?: ManagedReference) {
      const record = yield* readManagedView(cwd);
      if (
        !record ||
        (expected && expected.commitSha !== record.commitSha) ||
        path.dirname(cwd) !== (yield* fs.realPath(views)) ||
        path.dirname(path.dirname(record.store)) !== (yield* fs.realPath(stores)) ||
        path.basename(record.store) !== "repository" ||
        (yield* fs.realPath(record.store)) !== record.store ||
        (yield* managedDirectoryIdentity(cwd)) !== record.directoryIdentity ||
        (yield* managedDirectoryIdentity(path.join(record.store, ".git"))) !==
          record.gitCommonDirectoryIdentity
      )
        return null;
      const base = expected ?? record.reference;
      if (!base || base.commitSha !== record.commitSha) return null;
      const status = yield* driver.inspectView(record.store, cwd, record.commitSha);
      if (status.state === "invalid") return null;
      return {
        commitSha: base.commitSha,
        branch: base.branch,
        checkedAt: base.checkedAt,
        offline: base.offline,
        ...(status.state === "extra" ? { extraFiles: true } : {}),
        ...(status.incomplete ? { incomplete: true } : {}),
      } satisfies ManagedReference;
    },
    Effect.orElseSucceed(() => null),
  );

  const missing = (cwd: string) => fs.exists(cwd).pipe(Effect.map((exists) => !exists));
  const inside = (root: string, cwd: string) =>
    fs.realPath(root).pipe(
      Effect.map((real) => real === cwd || cwd.startsWith(real + path.sep)),
      Effect.orElseSucceed(() => false),
    );
  const fromPath = Effect.fn("ManagedReferences.fromPath")(function* (location: SourceLocation) {
    if (location.kind !== "forge-mirror") return undefined;
    if (yield* inside(stores, location.cwd))
      return yield* fail("The private Git store cannot be attached.");
    if (!(yield* inside(views, location.cwd))) return undefined;
    const ref = yield* inspect(location.cwd);
    if (!ref || ref.extraFiles)
      return yield* fail("This managed checkout is no longer clean. Attach by repository name.");
    return ref;
  });

  const check = Effect.fn("ManagedReferences.check")(function* (store: string, remote: string) {
    yield* diskCheck(store);
    yield* driver.ensureStore(store, remote);
    const file = path.join(path.dirname(store), "last.json");
    const fetched = yield* driver
      .fetchDefault(store, "origin")
      .pipe(Effect.catchIf(isOfflineError, () => Effect.succeed(null)));
    if (fetched === null) {
      const last = yield* fs.readFileString(file).pipe(
        Effect.flatMap(decodeReference),
        Effect.orElseSucceed(() => null),
      );
      if (!last || !validSha.test(last.commitSha))
        return yield* fail("Offline. There is no verified copy of this repository on this host.");
      const tip = yield* git
        .execute({
          cwd: store,
          operation: "ManagedReferences.offline",
          args: ["rev-parse", "--verify", currentRef + "^{commit}"],
        })
        .pipe(Effect.orElseSucceed(() => null));
      if (tip?.stdout.trim() !== last.commitSha)
        return yield* fail("The cached revision could not be verified.");
      return { ...last, offline: true };
    }
    const last: ManagedReference = { ...fetched, checkedAt: yield* now, offline: false };
    yield* retain(store, currentRef, last.commitSha);
    yield* write(file, last);
    return last;
  });

  // One transfer per overlapping set of requests. A later attach always checks
  // the remote again, including when a previous check was offline.
  const transfers = new Map<string, ReturnType<typeof check>>();
  const gates = new Map<string, Semaphore.Semaphore>();
  const fetchOnce = Effect.fn("ManagedReferences.fetchOnce")(function* (
    store: string,
    remote: string,
    gate: Semaphore.Semaphore,
  ) {
    const candidate = yield* Effect.cached(
      gate
        .withPermits(1)(check(store, remote))
        .pipe(
          Effect.ensuring(
            Effect.sync(() => {
              transfers.delete(store);
            }),
          ),
        ),
    );
    const pending = transfers.get(store);
    if (pending) return yield* pending;
    transfers.set(store, candidate);
    return yield* candidate;
  });

  const open = Effect.fn("ManagedReferences.open")(
    function* (
      source: { cwd: string; managedRepository: string },
      prior: ConversationLocationPreparation | null,
      save: (preparation: ConversationLocationPreparation) => Effect.Effect<void, unknown>,
    ) {
      const named = namedReferenceSource(config.baseDir, source.managedRepository);
      if (!named || named.cwd !== source.cwd)
        return yield* fail("Invalid managed repository source.");
      const root = yield* privateRoot(stores);
      const viewRoot = yield* privateRoot(views);
      const directory = path.join(root, path.basename(path.dirname(named.cwd)));
      yield* fs.makeDirectory(directory, { recursive: true, mode: 0o700 });
      if ((yield* fs.realPath(directory)) !== directory)
        return yield* fail("Repository store path changed.");
      const store = path.join(directory, "repository");
      const pin = prior?.managedReference;
      if (pin && (!validSha.test(pin.commitSha) || path.dirname(prior!.cwd) !== viewRoot))
        return yield* fail("Invalid saved checkout selection.");
      const gate = gates.get(store) ?? Semaphore.makeUnsafe(1);
      gates.set(store, gate);
      const reference = pin ?? (yield* fetchOnce(store, named.managedRepository, gate));
      const sha = reference.commitSha;
      return yield* gate.withPermits(1)(
        Effect.gen(function* () {
          if (pin) yield* driver.ensureStore(store, named.managedRepository);
          const pointer = path.join(directory, sha + ".json");
          const candidate = pin
            ? prior!.cwd
            : yield* fs.readFileString(pointer).pipe(
                Effect.flatMap(Schema.decodeEffect(Schema.fromJsonString(Schema.String))),
                Effect.orElseSucceed(() => null),
              );
          const persist = (cwd: string, selected: ManagedReference) =>
            save({
              cwd,
              worktreePath: null,
              branch: null,
              baseCommit: sha,
              targetRef: "origin/" + selected.branch,
              managedReference: selected,
            });
          if (candidate && path.dirname(candidate) === viewRoot && (yield* fs.exists(candidate))) {
            const reused = yield* withManagedReferenceLock(
              Effect.gen(function* () {
                const record = yield* readManagedView(candidate);
                if (record?.store !== store) return null;
                const ready = yield* inspect(candidate, reference);
                if (!ready || ready.extraFiles) return null;
                yield* persist(candidate, ready);
                return { cwd: candidate, reference: ready };
              }),
            );
            if (reused) return reused;
            if (pin)
              return yield* fail(
                "The pinned checkout was changed or incompletely registered. Attach again with a new request ID.",
              );
          }
          // Never reuse a retired path. A conversation reopening a missing directory
          // must not adopt a later instance, even at the same SHA.
          if (pin && candidate && (yield* readManagedView(candidate)))
            return yield* fail("The selected reference is no longer available.");
          const cwd = path.join(viewRoot, randomUUID());
          yield* diskCheck(viewRoot);
          yield* persist(cwd, reference);
          const ref = managedViewRef(cwd);
          yield* retain(store, ref, sha);
          yield* driver
            .createView(store, cwd, sha)
            .pipe(
              Effect.onError(() =>
                git
                  .execute({
                    cwd: store,
                    operation: "ManagedReferences.release",
                    args: ["update-ref", "-d", ref, sha],
                  })
                  .pipe(Effect.ignore),
              ),
            );
          const directoryIdentity = yield* managedDirectoryIdentity(cwd);
          const gitCommonDirectoryIdentity = yield* managedDirectoryIdentity(
            path.join(store, ".git"),
          );
          if (!directoryIdentity || !gitCommonDirectoryIdentity)
            return yield* fail("Unable to verify the new reference directory.");
          const record: ManagedViewRecord = {
            cwd,
            store,
            ref,
            commitSha: sha,
            createdAt: yield* now,
            directoryIdentity,
            gitCommonDirectoryIdentity,
            reference,
          };
          yield* write(cwd + ".json", record);
          const ready = yield* inspect(cwd, reference);
          if (!ready || ready.extraFiles)
            return yield* fail("The new reference did not match the requested commit.");
          yield* write(pointer, cwd);
          return { cwd, reference: ready };
        }),
      );
    },
    Effect.mapError((e) =>
      e instanceof ConversationLocationError
        ? e
        : fail("Could not prepare managed repository storage. Check disk space and permissions."),
    ),
  );

  return { open, inspect, fromPath, missing, driver };
};
