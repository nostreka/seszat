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
import { withWorkspaceLease } from "../workspace/workspaceLease.ts";
import { worktreeDisk, worktreeMinimumFreeBytes } from "../workspace/worktreeDisk.ts";
import { MANAGED_REFERENCE_MARKER } from "../workspace/ForgePathAccess.ts";
import { makeManagedRepositoryGit, isOfflineError } from "./ManagedRepositoryGit.ts";
import {
  isManagedViewUnregistered,
  managedDirectoryIdentity,
  managedStoreRoot,
  managedViewRoot,
  managedViewRef,
  managedViewRefState,
  readManagedView,
  readManagedViewRecord,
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
const decodeVerification = Schema.decodeEffect(
  Schema.fromJsonString(Schema.Struct({ login: Schema.String, reference: ManagedReference })),
);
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
  const fromPath = Effect.fn("ManagedReferences.fromPath")(function* (
    location: SourceLocation,
    active?: ManagedReference,
  ) {
    if (location.kind !== "forge-mirror") return undefined;
    if (yield* inside(stores, location.cwd))
      return yield* fail("The private Git store cannot be attached.");
    if (!(yield* inside(views, location.cwd))) return undefined;
    const ref = yield* inspect(location.cwd, active);
    if (!ref || ref.extraFiles)
      return yield* fail("This managed checkout is no longer clean. Attach by repository name.");
    return ref;
  });

  // `login` was read when this was requested. The result is saved, or a saved one used, only if Git
  // still signs in the same way afterwards. Null never matches, so an unknown login saves nothing.
  const check = Effect.fn("ManagedReferences.check")(function* (
    store: string,
    login: string | null,
  ) {
    yield* diskCheck(store);
    const file = path.join(path.dirname(store), "last.json");
    const fetched = yield* driver
      .fetchDefault(store, "origin")
      .pipe(Effect.catchIf(isOfflineError, () => Effect.succeed(null)));
    const sameLogin = login !== null && (yield* driver.loginFingerprint(store)) === login;
    if (fetched === null) {
      if (!sameLogin)
        return yield* fail(
          "Offline. Seszat could not confirm which Git login this host uses for this repository, so it did not use the saved copy.",
        );
      const last = yield* fs.readFileString(file).pipe(
        Effect.flatMap(decodeVerification),
        Effect.orElseSucceed(() => null),
      );
      if (!last || !validSha.test(last.reference.commitSha))
        return yield* fail(
          "Offline. There is no verified copy of this repository for this Git login.",
        );
      if (last.login !== login)
        return yield* fail(
          "Offline. The saved copy of this repository was verified with a different Git login.",
        );
      const tip = yield* git
        .execute({
          cwd: store,
          operation: "ManagedReferences.offline",
          args: ["rev-parse", "--verify", currentRef + "^{commit}"],
        })
        .pipe(Effect.orElseSucceed(() => null));
      if (tip?.stdout.trim() !== last.reference.commitSha)
        return yield* fail("The cached revision could not be verified.");
      return { ...last.reference, offline: true };
    }
    const reference: ManagedReference = { ...fetched, checkedAt: yield* now, offline: false };
    if (login && !sameLogin)
      return yield* fail("The Git login changed during the repository check. Attach again.");
    if (sameLogin) {
      yield* retain(store, currentRef, reference.commitSha);
      yield* write(file, { login, reference });
    }
    return reference;
  });

  // One transfer per overlapping set of requests with the same login. A later attach always checks
  // the remote again, including when a previous check was offline.
  const transfers = new Map<string, ReturnType<typeof check>>();
  const gates = new Map<string, Semaphore.Semaphore>();
  const fetchOnce = Effect.fn("ManagedReferences.fetchOnce")(function* (
    store: string,
    remote: string,
    gate: Semaphore.Semaphore,
    login: string | null,
  ) {
    const checked = gate.withPermits(1)(
      driver.ensureStore(store, remote).pipe(Effect.andThen(check(store, login))),
    );
    if (login === null) return yield* checked;
    const candidate = yield* Effect.cached(
      checked.pipe(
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
      const pin = prior?.managedReference;
      if (pin && (!validSha.test(pin.commitSha) || path.dirname(prior!.cwd) !== viewRoot))
        return yield* fail("Invalid saved checkout selection.");
      // Recompute the store even on retry. The saved view proves ownership of the
      // directory, not that Git still uses the login that verified this revision.
      const key = path.basename(path.dirname(named.cwd));
      const login = yield* driver.loginFingerprint(root, named.managedRepository);
      const directory = path.join(root, login ? key + "-" + login : key);
      const store = path.join(directory, "repository");
      if (pin) {
        const saved = yield* readManagedViewRecord(prior!.cwd);
        if (!saved || saved.commitSha !== pin.commitSha)
          return yield* fail("The selected reference is no longer available.");
        if (!login || saved.store !== store)
          return yield* fail("Cannot resume this checkout with the current Git login.");
      } else {
        yield* fs.makeDirectory(directory, { recursive: true, mode: 0o700 });
      }
      if ((yield* fs.realPath(directory)) !== directory)
        return yield* fail("Repository store path changed.");
      const gate = gates.get(store) ?? Semaphore.makeUnsafe(1);
      gates.set(store, gate);
      const reference = pin ?? (yield* fetchOnce(store, named.managedRepository, gate, login));
      const sha = reference.commitSha;
      return yield* gate.withPermits(1)(
        Effect.gen(function* () {
          if (pin) {
            if (!(yield* fs.exists(store)))
              return yield* fail("The original reference store is unavailable.");
            yield* driver.ensureStore(store, named.managedRepository);
            if ((yield* driver.loginFingerprint(store)) !== login)
              return yield* fail("Cannot resume this checkout with the current Git login.");
          }
          const pointer = path.join(directory, sha + ".json");
          const candidate = pin
            ? prior!.cwd
            : login === null
              ? null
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
          // Hold the same folder lease as host maintenance, including through worktree add.
          // A retry can only finish its own reservation, never a path from the reuse pointer.
          const finish = Effect.fnUntraced(function* (record: ManagedViewRecord, resume: boolean) {
            const { cwd, ref, directoryIdentity, gitCommonDirectoryIdentity } = record;
            const unchanged = Effect.gen(function* () {
              return (
                (yield* fs.realPath(cwd)) === cwd &&
                (yield* managedDirectoryIdentity(cwd)) === directoryIdentity &&
                (yield* managedDirectoryIdentity(path.join(store, ".git"))) ===
                  gitCommonDirectoryIdentity
              );
            });
            if (
              record.store !== store ||
              record.commitSha !== sha ||
              record.reference?.commitSha !== sha ||
              !(yield* unchanged)
            )
              return yield* fail("The pending reference directory or repository changed.");
            if (!resume || (yield* fs.readDirectory(cwd)).length === 0) {
              if (resume && !(yield* isManagedViewUnregistered(git, record)))
                return yield* fail("The pending reference still has a Git registration.");
              const state = resume ? yield* managedViewRefState(git, record) : "absent";
              if (state === "changed") return yield* fail("The pending retention ref changed.");
              if (resume) yield* diskCheck(viewRoot);
              if (state === "absent")
                yield* git.execute({
                  cwd: store,
                  operation: "ManagedReferences.retain",
                  args: ["update-ref", "--no-deref", ref, sha, ""],
                });
              yield* driver.addView(store, cwd, sha);
            }
            const status = yield* driver.inspectView(store, cwd, sha);
            if (
              status.state !== "clean" ||
              !(yield* unchanged) ||
              (yield* managedViewRefState(git, record)) !== "retained"
            )
              return yield* fail("The new reference did not match the requested commit.");
            const ready = { ...reference, ...(status.incomplete ? { incomplete: true } : {}) };
            const { pending: _, ...registered } = record;
            yield* write(cwd + ".json", registered);
            yield* write(pointer, cwd);
            return { cwd, reference: ready };
          });
          if (candidate && path.dirname(candidate) === viewRoot && (yield* fs.exists(candidate))) {
            const reused = yield* withWorkspaceLease(
              candidate,
              Effect.gen(function* () {
                const record = yield* readManagedViewRecord(candidate);
                if (record?.store !== store) return null;
                if (record.pending) return pin ? yield* finish(record, true) : null;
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
          if (pin) return yield* fail("The selected reference is no longer available.");
          const cwd = path.join(viewRoot, randomUUID());
          yield* diskCheck(viewRoot);
          return yield* withWorkspaceLease(
            cwd,
            Effect.gen(function* () {
              yield* fs.makeDirectory(cwd, { mode: 0o700 });
              const directoryIdentity = yield* managedDirectoryIdentity(cwd);
              const gitCommonDirectoryIdentity = yield* managedDirectoryIdentity(
                path.join(store, ".git"),
              );
              if (!directoryIdentity || !gitCommonDirectoryIdentity)
                return yield* fail("Unable to verify the new reference directory.");
              const record: ManagedViewRecord = {
                pending: true,
                cwd,
                store,
                ref: managedViewRef(cwd),
                commitSha: sha,
                createdAt: yield* now,
                directoryIdentity,
                gitCommonDirectoryIdentity,
                reference,
              };
              yield* write(cwd + ".json", record);
              yield* persist(cwd, reference);
              return yield* finish(record, false);
            }),
          );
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
