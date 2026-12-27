import { ConversationLocationError, type SourceLocation } from "@seszat/contracts";
import * as NodePath from "node:path";
import { withoutRemoteUrlCredentials } from "@seszat/shared/cloneUrl";
import { sourceControlDefinitions } from "../sourceControl/sourceControlDefinitions.ts";
import { makeForgePathAccess } from "../workspace/ForgePathAccess.ts";
import { remoteAddress } from "./ManagedRepositoryGit.ts";
import { managedStoreRoot } from "./ManagedReferencePaths.ts";
import { parseGitRemoteRepository } from "@seszat/shared/git";
import * as HostProcess from "@seszat/shared/HostProcess";
import { expandHomePath } from "@seszat/provider-core/server/pathExpansion";
import { resolveProjectSettings } from "@seszat/shared/projectSettings";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Semaphore from "effect/Semaphore";
import * as NodeCrypto from "node:crypto";
import * as NodeOS from "node:os";

import { ServerConfig } from "../config.ts";
import { GitWorkflowService } from "../git/GitWorkflowService.ts";
import { parseRemoteNames, parseRemoteRefWithRemoteNames } from "../git/remoteRefs.ts";
import { ProjectStoreV2 } from "../orchestration-v2/ProjectStore.ts";
import { RepositoryIdentityResolver } from "../project/RepositoryIdentityResolver.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import { SourceControlRepositoryService } from "../sourceControl/SourceControlRepositoryService.ts";
import { SourceLocationStore } from "../sourceRecording/SourceLocationStore.ts";
import { GitVcsDriver } from "../vcs/GitVcsDriver.ts";

const FETCH_TIMEOUT = Duration.seconds(20);

export class RepositoryCheckouts extends Context.Service<
  RepositoryCheckouts,
  {
    /**
     * Fetches the default branch of a main checkout and, where automatic pull is on, fast-forwards
     * it under the automatic pull rules. Never fails: an outdated copy is still readable.
     */
    readonly refresh: (location: SourceLocation) => Effect.Effect<void>;
    /** What a reader of this checkout should know about its age, as of the last refresh. */
    readonly notice: (location: SourceLocation) => Effect.Effect<string | null>;
    /**
     * The managed store to read a repository from. `recordedCwd` is the path an earlier request
     * was recorded with; it is kept while it is a checkout of this repository, so a retry stays
     * the same request.
     */
    readonly referenceSource: (
      repository: string,
      recordedCwd?: string,
    ) => Effect.Effect<
      {
        type: "path";
        cwd: string;
        managedRepository?: string;
      },
      ConversationLocationError
    >;
    /**
     * The main checkout of a repository on this machine, cloned when there is none. `baseRef`
     * selects the clone that has it locally; `recordedCwd` works as in `referenceSource`.
     */
    readonly locate: (
      repository: string,
      baseRef?: string,
      recordedCwd?: string,
    ) => Effect.Effect<string, ConversationLocationError>;
  }
>()("@seszat/server/conversationLocations/RepositoryCheckouts") {}

/**
 * `owner/name` means GitHub; other hosts are named, as in `git.example.com/team/app`. Those are
 * usually private, and a rejected SSH clone falls back to HTTPS while the reverse is GitHub-only.
 */
function repositoryCloneUrl(repository: string): string | null {
  const value = repository.trim();
  if (
    value.startsWith("-") ||
    /[\u0000-\u001f?#]/u.test(value) ||
    withoutRemoteUrlCredentials(value) !== value
  )
    return null;
  // The name also becomes a folder path.
  if (value.split(/[/:]/u).some((segment) => segment === "." || segment === "..")) return null;
  if (parseGitRemoteRepository(value) !== null) return value;
  if (!/^[\w.-]+(?:\/[\w.-]+)+$/u.test(value)) return null;
  const segments = value.split("/");
  const url =
    segments.length > 2 && segments[0]!.includes(".")
      ? value.toLowerCase().startsWith("github.com/")
        ? `https://${value}`
        : `ssh://git@${value}`
      : segments.length === 2
        ? `https://github.com/${value}`
        : null;
  return url !== null && parseGitRemoteRepository(url) !== null ? url : null;
}

// A custom port can name another forge with the same host and paths.
export function repositoryStorageKey(url: string) {
  const key = sourceControlDefinitions.repositoryKeyFromRemote(url);
  const parsed = /^(ssh|https?|git):\/\//i.test(url) && URL.canParse(url) ? new URL(url) : null;
  const port = parsed?.protocol === "ssh:" && parsed.port === "22" ? "" : parsed?.port;
  return port ? key.replace("/", ":" + port + "/") : key;
}

export function namedReferenceSource(baseDir: string, repository: string) {
  const remote = repositoryCloneUrl(repository);
  if (remote === null) return null;
  const address = remoteAddress(remote);
  if (!address || address.hasCredentials) return null;
  const key = NodeCrypto.createHash("sha256")
    .update(repositoryStorageKey(remote) + "\0" + address.address)
    .digest("hex");
  return {
    type: "path" as const,
    cwd: NodePath.join(managedStoreRoot(baseDir), key, "repository"),
    managedRepository: remote,
  };
}

// Both clone selection and worktree preparation must agree which bases are local.
// Missing names fall back to the primary remote only after choosing the clone.
export const resolveCheckoutBase = Effect.fn("RepositoryCheckouts.resolveCheckoutBase")(function* (
  git: GitVcsDriver["Service"],
  cwd: string,
  baseRef: string,
) {
  const operation = "RepositoryCheckouts.resolveCheckoutBase";
  const remotes = yield* git.execute({ operation, cwd, args: ["remote"] });
  const remoteRef = parseRemoteRefWithRemoteNames(
    baseRef.replace(/^(?:refs\/)?remotes\//u, ""),
    parseRemoteNames(remotes.stdout),
  );
  if (remoteRef) return { remoteName: remoteRef.remoteName, base: baseRef };
  const local = yield* git.execute({
    operation,
    cwd,
    args: ["rev-parse", "--verify", "--quiet", "--end-of-options", `${baseRef}^{commit}`],
    allowNonZeroExit: true,
  });
  if (local.exitCode !== 0) return null;
  const remoteName = yield* git
    .resolvePrimaryRemoteName(cwd)
    .pipe(Effect.orElseSucceed(() => undefined));
  if (remoteName && baseRef === (yield* git.resolveDefaultBranchName(cwd, remoteName))) {
    // Default branches without local commits converge on the same fetched tip.
    const own = yield* git.execute({
      operation,
      cwd,
      args: ["rev-list", "--count", `refs/remotes/${remoteName}/${baseRef}..refs/heads/${baseRef}`],
      allowNonZeroExit: true,
    });
    if (own.exitCode === 0 && own.stdout.trim() === "0") return { remoteName, base: baseRef };
  }
  return { remoteName: undefined, base: local.stdout.trim() };
});

// Linked worktrees follow the work on their own branch.
const isMainCheckout = (location: SourceLocation) =>
  location.gitDirectory !== null && location.gitDirectory === location.gitCommonDirectory;

export const layer = Layer.effect(
  RepositoryCheckouts,
  Effect.gen(function* () {
    const git = yield* GitVcsDriver;
    const workflow = yield* GitWorkflowService;
    const projects = yield* ProjectStoreV2;
    const serverSettings = yield* ServerSettingsService;
    const locations = yield* SourceLocationStore;
    const identities = yield* RepositoryIdentityResolver;
    const sourceControl = yield* SourceControlRepositoryService;
    const config = yield* ServerConfig;
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const unreachable = new Set<string>();
    const access = makeForgePathAccess({ fileSystem: fs, path });
    const isCheckoutOf = (cwd: string, key: string) =>
      fs.exists(path.join(cwd, ".git")).pipe(
        Effect.flatMap((exists) => (exists ? identities.resolve(cwd) : Effect.succeed(null))),
        Effect.map(
          (identity) =>
            identity !== null && repositoryStorageKey(identity.locator.remoteUrl) === key,
        ),
        Effect.orElseSucceed(() => false),
      );
    const referenceSource = Effect.fn("RepositoryCheckouts.referenceSource")(function* (
      repository: string,
      recordedCwd?: string,
    ) {
      const source = namedReferenceSource(config.baseDir, repository);
      if (source === null)
        return yield* new ConversationLocationError({
          message:
            "This is not a repository name. Use owner/name, host/owner/name or a clone URL without credentials.",
        });
      if (
        recordedCwd !== undefined &&
        (yield* isCheckoutOf(recordedCwd, repositoryStorageKey(source.managedRepository)))
      )
        return { type: "path" as const, cwd: recordedCwd };
      return source;
    });

    const defaultBranch = Effect.fn("RepositoryCheckouts.defaultBranch")(function* (cwd: string) {
      const remoteName = yield* git.resolvePrimaryRemoteName(cwd);
      const branch = yield* git.resolveDefaultBranchName(cwd, remoteName);
      return branch === null ? null : { remoteName, branch };
    });

    const pullsAutomatically = Effect.fn("RepositoryCheckouts.pullsAutomatically")(function* (
      cwd: string,
    ) {
      const settings = yield* serverSettings.getSettings;
      const project = yield* projects.findActiveByWorkspaceRoot(cwd);
      return Option.isSome(project)
        ? resolveProjectSettings(settings, project.value.projectId).settings.defaultAutoPull
        : settings.defaultAutoPull;
    });

    const refresh = Effect.fn("RepositoryCheckouts.refresh")(
      function* (location: SourceLocation) {
        if (!isMainCheckout(location)) return;
        const { cwd } = location;
        const target = yield* defaultBranch(cwd);
        if (target === null) return;
        const fetched = yield* git
          .fetchRemoteTrackingBranch({
            cwd,
            remoteName: target.remoteName,
            remoteBranch: target.branch,
          })
          .pipe(Effect.timeout(FETCH_TIMEOUT), Effect.option);
        if (Option.isNone(fetched)) {
          unreachable.add(cwd);
          return;
        }
        unreachable.delete(cwd);
        if (location.kind !== "forge-mirror" && (yield* pullsAutomatically(cwd)))
          yield* workflow.autoPullDefaultBranch(cwd, target.branch);
      },
      Effect.ignoreCause({ log: true }),
    );

    const notice = Effect.fn("RepositoryCheckouts.notice")(
      function* (location: SourceLocation) {
        if (!isMainCheckout(location)) return null;
        const target = yield* defaultBranch(location.cwd);
        if (target === null) return null;
        const remote = `${target.remoteName}/${target.branch}`;
        const { stdout } = yield* git.execute({
          operation: "RepositoryCheckouts.behind",
          cwd: location.cwd,
          args: ["rev-list", "--count", `HEAD..refs/remotes/${remote}`],
        });
        const behind = Number.parseInt(stdout, 10);
        const offline = unreachable.has(location.cwd);
        if (!offline && !(behind > 0)) return null;
        return [
          `Checkout ${JSON.stringify(location.cwd)} may be outdated:`,
          [
            ...(behind > 0 ? [`it lacks ${behind} commit(s) of ${remote}`] : []),
            ...(offline ? [`${target.remoteName} could not be fetched`] : []),
          ].join(" and ") + ".",
          `Its files and the instructions below come from that older state. Read current ones with \`git show ${remote}:<path>\`.`,
        ].join(" ");
      },
      Effect.orElseSucceed(() => null),
    );

    // Hidden and temporary folders hold worktrees, scratch clones and caches that get cleaned up.
    const isLasting = (directory: string) =>
      !directory.split(path.sep).some((segment) => segment.startsWith(".")) &&
      !directory.startsWith(NodeOS.tmpdir() + path.sep);

    const cloneDestinations = Effect.fn("RepositoryCheckouts.cloneDestinations")(function* (
      key: string,
    ) {
      const settings = yield* serverSettings.getSettings;
      const configured = settings.addProjectBaseDirectory;
      const base =
        configured === ""
          ? path.join(config.baseDir, "repositories")
          : path.resolve(expandHomePath(configured, yield* HostProcess.HomeDirectory));
      const segments =
        configured === "" || settings.ghqCloneLayout ? key.split("/") : [path.basename(key)];
      // A forge can use one repository's name as another's namespace. Keep the alternative
      // directly under the base so no repository in that hierarchy can enclose it.
      const suffix = NodeCrypto.createHash("sha256").update(key).digest("hex").slice(0, 12);
      const alternate = path.join(base, `${path.basename(key)}-${suffix}`);
      let preferred = base;
      for (const segment of segments) {
        if (preferred !== base && (yield* fs.exists(path.join(preferred, ".git"))))
          return { preferred: null, alternate };
        preferred = path.join(preferred, segment);
      }
      return { preferred, alternate };
    });

    // One at a time, so a second request finds the clone the first one made.
    const locating = yield* Semaphore.make(1);
    const locate = Effect.fn("RepositoryCheckouts.locate")(
      function* (repository: string, baseRef?: string, recordedCwd?: string) {
        const cloneUrl = repositoryCloneUrl(repository);
        if (cloneUrl === null)
          return yield* new ConversationLocationError({
            message:
              "This is not a repository name. Use owner/name for GitHub, host/owner/name or a clone URL without credentials.",
          });
        const key = repositoryStorageKey(cloneUrl);
        if (recordedCwd !== undefined && (yield* isCheckoutOf(recordedCwd, key)))
          return recordedCwd;
        const isRepository = (cwd: string) =>
          access.isForgeMirror(cwd).pipe(
            Effect.flatMap((protectedRoot) =>
              protectedRoot ? Effect.succeed(false) : isCheckoutOf(cwd, key),
            ),
            Effect.orElseSucceed(() => false),
          );
        const { preferred, alternate } = yield* cloneDestinations(key);
        if (!baseRef && preferred && (yield* isRepository(preferred))) return preferred;
        if (!baseRef && (yield* isRepository(alternate))) return alternate;

        const known = new Map<string, string>();
        if (baseRef) {
          if (preferred) known.set(preferred, "preferred");
          known.set(alternate, "alternate");
        }
        for (const { location, releasePending } of yield* locations.list()) {
          if (releasePending || location.kind !== "git-worktree") continue;
          const common = location.gitCommonDirectory;
          if (common === null || path.basename(common) !== ".git") continue;
          const root = path.dirname(common);
          if (isLasting(root) && (known.get(root) ?? "") < location.registeredAt)
            known.set(root, location.registeredAt);
        }
        const matches = (yield* Effect.filter([...known], ([root]) => isRepository(root), {
          concurrency: 4,
        }))
          .toSorted(([, left], [, right]) => right.localeCompare(left))
          .map(([root]) => root);
        if (baseRef && matches.length > 1) {
          const bases = yield* Effect.forEach(
            matches,
            (cwd) =>
              resolveCheckoutBase(git, cwd, baseRef).pipe(
                Effect.map((result) => ({ cwd, base: result?.base ?? null })),
              ),
            { concurrency: 4 },
          );
          const found = bases.filter(({ base }) => base !== null);
          const first = found[0];
          const other = found.find(({ base }) => base !== first?.base);
          if (first && other)
            return yield* new ConversationLocationError({
              message: `${JSON.stringify(first.cwd)} and ${JSON.stringify(other.cwd)} have different commits for ${JSON.stringify(baseRef)}. Prepare from the path of the one you want.`,
            });
          if (first) return first.cwd;
        }
        if (matches[0]) return matches[0];

        const destination =
          preferred &&
          (!(yield* fs.exists(preferred)) || (yield* fs.readDirectory(preferred)).length === 0)
            ? preferred
            : alternate;
        if (yield* access.isForgeMirror(destination))
          return yield* new ConversationLocationError({
            message: "The clone destination is read-only.",
          });
        const cloned = yield* sourceControl.cloneRepository(
          { remoteUrl: cloneUrl, destinationPath: destination },
          { timeoutMs: null },
        );
        return cloned.cwd;
      },
      Effect.mapError((error) =>
        error._tag === "ConversationLocationError"
          ? error
          : new ConversationLocationError({ message: error.message }),
      ),
      (effect) => locating.withPermits(1)(effect),
    );

    return RepositoryCheckouts.of({ refresh, notice, locate, referenceSource });
  }),
);
