import { LocationId, SourceLocation } from "@seszat/contracts";
import * as HostProcess from "@seszat/shared/HostProcess";
// @effect-diagnostics-next-line nodeBuiltinImport:off -- Effect's Crypto has no incremental digest.
import * as NodeCrypto from "node:crypto";
// @effect-diagnostics-next-line nodeBuiltinImport:off -- Effect has no filesystem type query.
import * as NodeFSP from "node:fs/promises";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as DateTime from "effect/DateTime";
import * as Equal from "effect/Equal";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as PlatformError from "effect/PlatformError";
import * as Schema from "effect/Schema";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import { ServerEnvironmentIdentity } from "../environment/ServerEnvironment.ts";
import { makeForgePathAccess } from "../workspace/ForgePathAccess.ts";
import { GitVcsDriver } from "../vcs/GitVcsDriver.ts";
import { isForeignFolder } from "../workspace/foreignFolder.ts";
import { SourceLocationStore } from "./SourceLocationStore.ts";

export class SourceLocationRegistryError extends Schema.TaggedError<SourceLocationRegistryError>()(
  "SourceLocationRegistryError",
  { operation: Schema.String, cwd: Schema.String, message: Schema.String, cause: Schema.Defect() },
) {
  /** A missing Git directory or marker does not mean the checkout itself is gone. */
  get directoryMissing(): boolean {
    return (
      PlatformError.isPlatformError(this.cause) &&
      this.cause.reason._tag === "NotFound" &&
      this.cause.reason.pathOrDescriptor === this.cwd
    );
  }
}

export class SourceLocationRegistry extends Context.Service<
  SourceLocationRegistry,
  {
    /** Classify a launch root without adopting it or writing markers/health. */
    readonly isForgeMirror: (cwd: string) => Effect.Effect<boolean, SourceLocationRegistryError>;
    /** Resolve canonical Git storage or a plain directory before adopting the location. */
    readonly recordingRoot: (cwd: string) => Effect.Effect<string, SourceLocationRegistryError>;
    readonly adopt: (input: {
      readonly cwd: string;
      readonly mode?: "working" | "reference";
      readonly expectedRecordingRoot?: string;
    }) => Effect.Effect<SourceLocation, SourceLocationRegistryError>;
    /** Read-only check; never repairs a missing marker or registers a location. */
    readonly validate: (
      location: SourceLocation,
    ) => Effect.Effect<void, SourceLocationRegistryError>;
    /** A removed Git working directory whose source evidence has been retained. */
    readonly isRetainedMissing: (
      location: SourceLocation,
    ) => Effect.Effect<boolean, SourceLocationRegistryError>;
    /** Whether the location's Git storage is gone, or another repository took its path. */
    readonly isRepositoryGone: (
      location: SourceLocation,
    ) => Effect.Effect<boolean, SourceLocationRegistryError>;
    /**
     * Validate a registered location, or adopt the Git repository its ordinary folder became
     * in place. The folder's own registration stays as history; any other change fails.
     */
    readonly resolveCurrent: (
      location: SourceLocation,
      mode: "working" | "reference",
    ) => Effect.Effect<SourceLocation, SourceLocationRegistryError>;
    /** Validate retained Git storage even after its working directory is gone. */
    readonly validateRepository: (
      location: SourceLocation,
    ) => Effect.Effect<void, SourceLocationRegistryError>;
  }
>()("@seszat/server/sourceRecording/SourceLocationRegistry") {}

const isRegistryError = Schema.is(SourceLocationRegistryError);
const LocationJson = Schema.fromJsonString(SourceLocation);
const decodeLocation = Schema.decodeEffect(LocationJson);
const encodeLocation = Schema.encodeEffect(LocationJson);
const sameLocation = (left: SourceLocation, right: SourceLocation) =>
  Object.keys(SourceLocation.fields).every((key) =>
    Equal.equals(left[key as keyof SourceLocation], right[key as keyof SourceLocation]),
  );
/** Canonical Git storage shared by a repository's worktrees, or the plain directory itself. */
export const recordingRoot = (location: Pick<SourceLocation, "cwd" | "gitCommonDirectory">) =>
  location.gitCommonDirectory ?? location.cwd;

const BTRFS_SUPER_MAGIC = 0x9123683e;
const BTRFS_VOLUME_CACHE_TTL_MS = 15_000;
// Linux encodes the major number in bits 8–19 and 44–63 of dev_t.
const isAnonymousLinuxDevice = (dev: bigint) => (dev & 0xfffff000000fff00n) === 0n;

// Darwin assigns st_dev at mount time; an APFS reboot can renumber the same
// volume. Keep persisted markers intact, but compare its inode and birthtime
// within the same environment and canonical path instead of the device number.
export const directoryIdentityKey = (platform: NodeJS.Platform, identity: string | null) =>
  platform === "darwin" && identity !== null
    ? identity.replace(/^\d+:(\d+:-?\d+)$/, "$1")
    : identity;

const matchesLegacyBtrfsIdentity = (recorded: string, observed: string) => {
  const legacy = /^(\d+):(\d+:-?\d+)$/u.exec(recorded);
  return (
    legacy !== null &&
    isAnonymousLinuxDevice(BigInt(legacy[1]!)) &&
    /^btrfs-[0-9a-f]+:(\d+:-?\d+)$/u.exec(observed)?.[1] === legacy[2]
  );
};

export const sameDirectoryIdentity = (
  platform: NodeJS.Platform,
  recorded: string | null,
  observed: string | null,
) => {
  if (directoryIdentityKey(platform, recorded) === directoryIdentityKey(platform, observed))
    return true;
  if (platform !== "linux" || recorded === null || observed === null) return false;
  // Older records have only the anonymous device number, inode and birth time.
  return matchesLegacyBtrfsIdentity(recorded, observed);
};

export const sameRecordedDirectoryIdentity = (
  platform: NodeJS.Platform,
  left: string | null,
  right: string | null,
) =>
  sameDirectoryIdentity(platform, left, right) ||
  (platform === "linux" &&
    left !== null &&
    right !== null &&
    matchesLegacyBtrfsIdentity(right, left));

export const sameGitCommonDirectory = (
  platform: NodeJS.Platform,
  left: Pick<SourceLocation, "environmentId" | "gitCommonDirectory" | "gitCommonDirectoryIdentity">,
  right: Pick<
    SourceLocation,
    "environmentId" | "gitCommonDirectory" | "gitCommonDirectoryIdentity"
  >,
) =>
  left.gitCommonDirectory !== null &&
  left.gitCommonDirectoryIdentity !== null &&
  right.gitCommonDirectory !== null &&
  right.gitCommonDirectoryIdentity !== null &&
  left.environmentId === right.environmentId &&
  left.gitCommonDirectory === right.gitCommonDirectory &&
  sameRecordedDirectoryIdentity(
    platform,
    left.gitCommonDirectoryIdentity,
    right.gitCommonDirectoryIdentity,
  );

const defaultBtrfsVolumeId = Effect.fnUntraced(function* (cwd: string) {
  const unavailable = (cause: unknown) =>
    new SourceLocationRegistryError({
      operation: "inspect",
      cwd,
      message: "Filesystem identity is unavailable.",
      cause,
    });
  const { type } = yield* Effect.tryPromise({
    try: () => NodeFSP.statfs(cwd),
    catch: unavailable,
  });
  if (type !== BTRFS_SUPER_MAGIC) return null;
  // On Btrfs, statfs f_fsid includes the subvolume ID. Node exposes only the type.
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const output = yield* spawner
    .string(ChildProcess.make("stat", ["-f", "-c", "%t:%i", "--", cwd], { stderr: "ignore" }))
    .pipe(Effect.timeout("1 second"), Effect.mapError(unavailable));
  const id = /^9123683e:([0-9a-f]{1,16})$/u.exec(output.trim())?.[1];
  if (id === undefined) return yield* unavailable("stat did not report a Btrfs filesystem ID.");
  return id;
});

export const BtrfsVolumeId = Context.Reference<
  (
    cwd: string,
  ) => Effect.Effect<
    string | null,
    SourceLocationRegistryError,
    ChildProcessSpawner.ChildProcessSpawner
  >
>("t3/sourceRecording/BtrfsVolumeId", {
  defaultValue: () => defaultBtrfsVolumeId,
});

export const layer = Layer.effect(
  SourceLocationRegistry,
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const forgePaths = makeForgePathAccess({ fileSystem: fs, path });
    const git = yield* GitVcsDriver;
    const store = yield* SourceLocationStore;
    const environment = yield* ServerEnvironmentIdentity;
    const platform = yield* HostProcess.Platform;
    const btrfsVolumeId = yield* BtrfsVolumeId;
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;

    const identityKey = (identity: string | null) => directoryIdentityKey(platform, identity);
    const matchesDirectoryIdentity = (recorded: string | null, observed: string | null) =>
      sameDirectoryIdentity(platform, recorded, observed);

    const fail = (operation: string, cwd: string, cause: unknown) =>
      new SourceLocationRegistryError({
        operation,
        cwd,
        cause,
        message:
          typeof cause === "string" ? cause : `Source location ${operation} failed for ${cwd}.`,
      });
    const wrap = <A, E>(operation: string, cwd: string, effect: Effect.Effect<A, E>) =>
      effect.pipe(
        Effect.mapError((cause) => (isRegistryError(cause) ? cause : fail(operation, cwd, cause))),
      );
    const btrfsVolumeCache = new Map<
      bigint,
      { readonly volumeId: string; readonly expiresAt: number }
    >();
    const resolveBtrfsVolume = Effect.fnUntraced(function* (
      cwd: string,
      dev: bigint,
      localVolumes?: Map<bigint, string | null>,
    ) {
      if (localVolumes?.has(dev)) return localVolumes.get(dev)!;
      if (btrfsVolumeId === defaultBtrfsVolumeId) {
        const unavailable = (cause: unknown) =>
          new SourceLocationRegistryError({
            operation: "inspect",
            cwd,
            message: "Filesystem identity is unavailable.",
            cause,
          });
        const { type } = yield* Effect.tryPromise({
          try: () => NodeFSP.statfs(cwd),
          catch: unavailable,
        });
        if (type !== BTRFS_SUPER_MAGIC) {
          localVolumes?.set(dev, null);
          return null;
        }
        const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
        const cached = btrfsVolumeCache.get(dev);
        if (cached !== undefined && cached.expiresAt > nowMs) {
          localVolumes?.set(dev, cached.volumeId);
          return cached.volumeId;
        }
        const output = yield* spawner
          .string(ChildProcess.make("stat", ["-f", "-c", "%t:%i", "--", cwd], { stderr: "ignore" }))
          .pipe(Effect.timeout("1 second"), Effect.mapError(unavailable));
        const id = /^9123683e:([0-9a-f]{1,16})$/u.exec(output.trim())?.[1];
        if (id === undefined)
          return yield* unavailable("stat did not report a Btrfs filesystem ID.");
        btrfsVolumeCache.set(dev, { volumeId: id, expiresAt: nowMs + BTRFS_VOLUME_CACHE_TTL_MS });
        localVolumes?.set(dev, id);
        return id;
      }
      const volume = yield* btrfsVolumeId(cwd).pipe(
        Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
      );
      localVolumes?.set(dev, volume);
      return volume;
    });
    const directoryIdentity = Effect.fn("SourceLocationRegistry.directoryIdentity")(function* (
      cwd: string,
      localVolumes?: Map<bigint, string | null>,
    ) {
      const stat = yield* fs.stat(cwd);
      if (stat.type !== "Directory" || Option.isNone(stat.ino) || Option.isNone(stat.birthtime)) {
        return yield* fail("inspect", cwd, "Directory instance identity is unavailable.");
      }
      const volume =
        platform === "linux" && isAnonymousLinuxDevice(stat.dev)
          ? yield* resolveBtrfsVolume(cwd, stat.dev, localVolumes)
          : null;
      const device = volume === null ? stat.dev.toString() : `btrfs-${volume}`;
      return `${device}:${stat.ino.value}:${stat.birthtime.value.getTime()}`;
    });
    const inspect = Effect.fn("SourceLocationRegistry.inspect")(function* (requestedCwd: string) {
      const requested = yield* fs.realPath(requestedCwd);
      // Another user's folder is a plain folder here, whatever its owner keeps in it.
      // One Git process answers the whole identity: worktree root, git-dir and common-dir.
      const requestedForeign = yield* isForeignFolder(fs, requested);
      const identity = requestedForeign
        ? null
        : yield* git.execute({
            cwd: requested,
            operation: "source.location.identity",
            args: [
              "rev-parse",
              "--path-format=absolute",
              "--show-toplevel",
              "--absolute-git-dir",
              "--git-common-dir",
            ],
            allowNonZeroExit: true,
            maxOutputBytes: 16_384,
          });
      const isGit = identity?.exitCode === 0;
      const directories =
        identity !== null && isGit
          ? /^([^\n]+)\n([^\n]+)\n([^\n]+)\n$/.exec(identity.stdout)
          : null;
      if (
        identity !== null &&
        (identity.stdoutTruncated ||
          (isGit ? directories === null : !identity.stderr.includes("not a git repository")))
      ) {
        return yield* fail(
          "inspect",
          requested,
          "Git could not establish the repository identity.",
        );
      }
      const localVolumes = new Map<bigint, string | null>();
      const cwd = directories === null ? requested : yield* fs.realPath(directories[1]!);
      const foreign = requestedForeign || (cwd !== requested && (yield* isForeignFolder(fs, cwd)));
      const physicalIdentity = yield* directoryIdentity(cwd, localVolumes);
      const gitDirectory = directories === null ? null : yield* fs.realPath(directories[2]!);
      const gitCommonDirectory = directories === null ? null : yield* fs.realPath(directories[3]!);
      const mirror = yield* forgePaths.isForgeMirror(cwd);
      return {
        foreign,
        environmentId: yield* environment.getEnvironmentId,
        cwd,
        kind: mirror
          ? ("forge-mirror" as const)
          : !isGit
            ? ("directory" as const)
            : ("git-worktree" as const),
        directoryIdentity: physicalIdentity,
        gitDirectory,
        gitCommonDirectory,
        gitCommonDirectoryIdentity:
          gitCommonDirectory === null
            ? null
            : yield* directoryIdentity(gitCommonDirectory, localVolumes),
      };
    });
    const matches = (
      location: SourceLocation,
      physical: Awaited<Effect.Success<ReturnType<typeof inspect>>>,
    ) =>
      location.environmentId === physical.environmentId &&
      location.cwd === physical.cwd &&
      location.kind === physical.kind &&
      matchesDirectoryIdentity(location.directoryIdentity, physical.directoryIdentity) &&
      location.gitDirectory === physical.gitDirectory &&
      location.gitCommonDirectory === physical.gitCommonDirectory &&
      matchesDirectoryIdentity(
        location.gitCommonDirectoryIdentity,
        physical.gitCommonDirectoryIdentity,
      );
    // Ordinary folders are often synchronized between machines, and a development server can
    // open a worktree the installed one registered, so each environment publishes its own marker.
    const markerDirectory = (location: Pick<SourceLocation, "cwd" | "gitDirectory">) =>
      location.gitDirectory === null
        ? path.join(location.cwd, ".seszat-source-recording")
        : path.join(location.gitDirectory, "seszat-source-recording");
    const markerPath = (location: Pick<SourceLocation, "cwd" | "gitDirectory" | "environmentId">) =>
      path.join(
        markerDirectory(location),
        `location-${encodeURIComponent(location.environmentId)}.json`,
      );
    const readMarker = (marker: string) =>
      fs.readFileString(marker).pipe(Effect.flatMap(decodeLocation));
    // Markers were once shared by all environments. Such a marker still identifies its
    // writer; one written by another environment is no marker here.
    const ownMarker = Effect.fn("SourceLocationRegistry.ownMarker")(function* (
      location: Pick<SourceLocation, "cwd" | "gitDirectory" | "environmentId">,
    ) {
      const own = markerPath(location);
      if (yield* fs.exists(own)) return { path: own, location: yield* readMarker(own) };
      const shared = path.join(markerDirectory(location), "location.json");
      if (!(yield* fs.exists(shared))) return null;
      const marked = yield* readMarker(shared);
      return marked.environmentId === location.environmentId
        ? { path: shared, location: marked }
        : null;
    });

    // Link publishes a complete, fsynced JSON file without replacing a concurrent winner.
    const publish = Effect.fn("SourceLocationRegistry.publish")(function* (
      location: SourceLocation,
    ) {
      const marker = markerPath(location);
      const directory = path.dirname(marker);
      yield* fs.makeDirectory(directory, { recursive: true });
      if ((yield* fs.realPath(directory)) !== directory) {
        return yield* fail(
          "adopt",
          location.cwd,
          "Recording marker directory must not redirect to another path.",
        );
      }
      // Like .pytest_cache, a folder's marker directory ignores itself if Git appears later.
      if (location.gitDirectory === null)
        yield* fs.writeFileString(path.join(directory, ".gitignore"), "*\n");
      const parentHandle = yield* fs.open(path.dirname(directory), { flag: "r" });
      yield* parentHandle.sync;
      const temporary = yield* fs.makeTempFileScoped({ directory, prefix: ".location-" });
      const file = yield* fs.open(temporary, { flag: "w", mode: 0o600 });
      yield* file.writeAll(new TextEncoder().encode(yield* encodeLocation(location)));
      yield* file.sync;
      yield* fs.link(temporary, marker).pipe(
        Effect.catchIf(
          (error) => error.reason._tag === "AlreadyExists",
          () => Effect.void,
        ),
      );
      const directoryHandle = yield* fs.open(directory, { flag: "r" });
      yield* directoryHandle.sync;
      return yield* readMarker(marker);
    }, Effect.scoped);

    const adopt: SourceLocationRegistry["Service"]["adopt"] = (input) =>
      wrap(
        "adopt",
        input.cwd,
        Effect.gen(function* () {
          const physical = yield* inspect(input.cwd);
          if (
            input.expectedRecordingRoot !== undefined &&
            input.expectedRecordingRoot !== recordingRoot(physical)
          ) {
            return yield* fail(
              "adopt",
              input.cwd,
              "Source recording root changed during preparation.",
            );
          }
          // Another user's folder is registered like a reference: no marker, nothing recorded.
          const reference = input.mode === "reference" || physical.foreign;
          const { foreign: _foreign, ...physicalLocation } = physical;
          if (!reference && physical.kind === "forge-mirror") {
            return yield* fail(
              "adopt",
              physical.cwd,
              "Managed Forge mirrors are reference-only. Prepare a separate working location.",
            );
          }
          // Never inspect a private recording marker inside an immutable mirror.
          const marker = physical.kind === "forge-mirror" ? null : yield* ownMarker(physical);
          const hasMarker = marker !== null;
          let location: SourceLocation;
          if (hasMarker) {
            location = marker.location;
            if (!matches(location, physical))
              return yield* fail(
                "adopt",
                physical.cwd,
                `Location marker belongs to a different directory instance: ${marker.path} identifies ${location.cwd} as registered at ${location.registeredAt}. If this directory is a copy or replacement, remove that marker to register it as a new location.`,
              );
          } else {
            // Reference IDs reconcile without a filesystem write. Only a read-only
            // row can be promoted; a lost recording marker never resurrects evidence.
            const referenceId = LocationId.make(
              `location:reference:${NodeCrypto.createHash("sha256")
                .update(
                  [
                    physical.environmentId,
                    physical.cwd,
                    physical.kind,
                    identityKey(physical.directoryIdentity),
                    physical.gitDirectory ?? "",
                    physical.gitCommonDirectory ?? "",
                    identityKey(physical.gitCommonDirectoryIdentity) ?? "",
                  ].join("\0"),
                )
                .digest("hex")}`,
            );
            const existing = yield* store.get(referenceId);
            const reusable =
              existing?.health.state === "read-only" && matches(existing.location, physical)
                ? existing.location
                : null;
            location = reusable ?? {
              ...physicalLocation,
              id: reference ? referenceId : LocationId.make(`location:${NodeCrypto.randomUUID()}`),
              registeredAt: DateTime.formatIso(yield* DateTime.now),
            };
            if (!reference) location = yield* publish(location);
            if (!matches(location, physical))
              return yield* fail(
                "adopt",
                physical.cwd,
                "Concurrent registration resolved a different directory instance.",
              );
          }
          // Recheck after publication before registering anything against a reused path.
          // An existing marker or a reference needed no write since the inspection above.
          if (!hasMarker && !reference && !matches(location, yield* inspect(location.cwd)))
            return yield* fail("adopt", location.cwd, "Directory changed during registration.");
          yield* store.register({
            location,
            health: {
              locationId: location.id,
              hasCoverageGaps: false,
              state: reference
                ? "read-only"
                : location.kind === "directory"
                  ? "not-git"
                  : "incomplete",
              checkedAt: location.registeredAt,
              error:
                !reference && location.kind === "git-worktree"
                  ? "Source recorder has not been prepared."
                  : null,
            },
          });
          const stored = yield* store.get(location.id);
          if (
            reference &&
            !hasMarker &&
            stored?.health.state === "read-only" &&
            matches(stored.location, physical)
          ) {
            return stored.location;
          }
          if (stored === null || !sameLocation(stored.location, location)) {
            return yield* fail(
              "adopt",
              location.cwd,
              "Persisted location identity conflicts with its marker.",
            );
          }
          if (!reference && stored.health.state === "read-only") {
            yield* store.setHealth({
              locationId: location.id,
              state: location.kind === "directory" ? "not-git" : "incomplete",
              checkedAt: DateTime.formatIso(yield* DateTime.now),
              error:
                location.kind === "git-worktree" ? "Source recorder has not been prepared." : null,
            });
          }
          return location;
        }),
      );

    // True while the directory is exactly this location; false for the same ordinary
    // folder instance after Git was initialized at its root. Anything else fails.
    const check = Effect.fn("SourceLocationRegistry.check")(function* (location: SourceLocation) {
      const physical = yield* inspect(location.cwd);
      const current = matches(location, physical);
      const becameRepository =
        location.kind === "directory" &&
        physical.kind === "git-worktree" &&
        physical.environmentId === location.environmentId &&
        physical.cwd === location.cwd &&
        matchesDirectoryIdentity(location.directoryIdentity, physical.directoryIdentity);
      if (!current && !becameRepository)
        return yield* fail("validate", location.cwd, "Physical directory identity changed.");
      const stored = yield* store.get(location.id);
      if (stored === null || !sameLocation(stored.location, location))
        return yield* fail(
          "validate",
          location.cwd,
          "Location is not registered with this identity.",
        );
      if (stored.health.state === "read-only") return current;
      if (location.kind === "forge-mirror")
        return yield* fail(
          "validate",
          location.cwd,
          "Forge mirrors cannot be recording locations.",
        );
      const marked = yield* ownMarker(location);
      if (marked === null || !sameLocation(marked.location, location))
        return yield* fail("validate", location.cwd, "Location marker identity changed.");
      return current;
    });
    const validate: SourceLocationRegistry["Service"]["validate"] = (location) =>
      wrap(
        "validate",
        location.cwd,
        Effect.gen(function* () {
          if (!(yield* check(location)))
            return yield* fail(
              "validate",
              location.cwd,
              "This folder became a Git repository. Register the repository as its new location.",
            );
        }),
      );
    const resolveCurrent: SourceLocationRegistry["Service"]["resolveCurrent"] = (location, mode) =>
      wrap(
        "validate",
        location.cwd,
        Effect.gen(function* () {
          return (yield* check(location)) ? location : yield* adopt({ cwd: location.cwd, mode });
        }),
      );
    const validateRepository: SourceLocationRegistry["Service"]["validateRepository"] = (
      location,
    ) =>
      wrap(
        "validateRepository",
        location.cwd,
        Effect.gen(function* () {
          const stored = yield* store.get(location.id);
          if (
            stored === null ||
            !sameLocation(stored.location, location) ||
            location.environmentId !== (yield* environment.getEnvironmentId)
          ) {
            return yield* fail(
              "validateRepository",
              location.cwd,
              "Location is not registered in this environment.",
            );
          }
          const common = location.gitCommonDirectory;
          if (
            common === null ||
            location.gitCommonDirectoryIdentity === null ||
            (yield* fs.realPath(common)) !== common ||
            !matchesDirectoryIdentity(
              location.gitCommonDirectoryIdentity,
              yield* directoryIdentity(common),
            )
          ) {
            return yield* fail(
              "validateRepository",
              location.cwd,
              "Retained Git repository identity is unavailable or changed.",
            );
          }
          return;
        }),
      );
    return SourceLocationRegistry.of({
      recordingRoot: Effect.fn("SourceLocationRegistry.recordingRoot")((cwd: string) =>
        wrap("inspect", cwd, inspect(cwd).pipe(Effect.map(recordingRoot))),
      ),
      adopt,
      validate,
      resolveCurrent,
      validateRepository,
      isRepositoryGone: Effect.fn("SourceLocationRegistry.isRepositoryGone")((location) =>
        wrap(
          "validateRepository",
          location.cwd,
          Effect.gen(function* () {
            const common = location.gitCommonDirectory;
            if (common === null) return false;
            if (!(yield* fs.exists(common))) return true;
            return !matchesDirectoryIdentity(
              location.gitCommonDirectoryIdentity,
              yield* directoryIdentity(common),
            );
          }),
        ),
      ),
      isRetainedMissing: Effect.fn("SourceLocationRegistry.isRetainedMissing")((location) =>
        wrap(
          "validate",
          location.cwd,
          Effect.gen(function* () {
            const stored = yield* store.get(location.id);
            if (
              stored === null ||
              stored.releasePending ||
              !sameLocation(stored.location, location) ||
              stored.health.state !== "retained"
            )
              return false;
            // Resuming recreates a thread's own folder, which is then another directory.
            return (
              !(yield* fs.exists(location.cwd)) ||
              !matchesDirectoryIdentity(
                location.directoryIdentity,
                yield* directoryIdentity(location.cwd),
              )
            );
          }),
        ),
      ),
      isForgeMirror: Effect.fn("SourceLocationRegistry.isForgeMirror")((cwd) =>
        wrap("inspect", cwd, forgePaths.isForgeMirror(cwd)),
      ),
    });
  }),
);
