import {
  AuthOrchestrationOperateScope,
  EnvironmentAuthorizationError,
  isRuntimeModeAbove,
  ThreadImageMime,
  type ConversationChangeLocation,
  type ProjectEntry,
  type ReviewDiffFileStat,
  type ThreadId,
  type ThreadReadResourceInput,
  type ThreadReadResourceResult,
} from "@seszat/contracts";
import { imageMimeTypeFromBytes } from "@seszat/shared/image";
import { readImageDimensions } from "@seszat/shared/imageDimensions";
import { Effect, Fiber, FileSystem, Path, Schema } from "effect";
import { fileDownload } from "../assets/AssetAccess.ts";
import { AssetSigner } from "../assets/AssetSigner.ts";
import { makeIsServerInternalPath } from "../auth/serverInternalPaths.ts";
import { ServerConfig } from "../config.ts";
import { ConversationLocationService } from "../conversationLocations/ConversationLocationService.ts";
import { ProjectionStoreV2 } from "../orchestration-v2/ProjectionStore.ts";
import { RuntimePolicyV2 } from "../orchestration-v2/RuntimePolicy.ts";
import { ProviderInstanceRegistry } from "../provider/ProviderInstanceRegistry.ts";
import { isWithinRoot } from "../workspace/KnownWorkspaces.ts";
import { WorkspaceEntries } from "../workspace/WorkspaceEntries.ts";
import { WorkspaceFileSystem, type WorkspaceReadLimits } from "../workspace/WorkspaceFileSystem.ts";
import { ConversationChangesService } from "./ConversationChangesService.ts";
import { ReviewService } from "./ReviewService.ts";

const denied = () =>
  new EnvironmentAuthorizationError({
    message: "Thread file access is unavailable.",
    requiredScope: AuthOrchestrationOperateScope,
  });

const SEARCH_LIMIT = 20;
// Matches the thread may not read are dropped, so more than the limit are looked up.
const SEARCH_CANDIDATES = 200;

type Source = Extract<ThreadReadResourceResult, { kind: "changes" }>["sources"][number];

export const makeThreadReader = Effect.gen(function* () {
  const projections = yield* ProjectionStoreV2;
  const providers = yield* ProviderInstanceRegistry;
  const policies = yield* RuntimePolicyV2;
  const files = yield* WorkspaceFileSystem;
  const entries = yield* WorkspaceEntries;
  const changes = yield* ConversationChangesService;
  const conversationLocations = yield* ConversationLocationService;
  const review = yield* ReviewService;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const internal = yield* makeIsServerInternalPath;
  const signer = yield* AssetSigner;
  const { browserArtifactsDir } = yield* ServerConfig;

  const access = Effect.fnUntraced(function* (threadId: ThreadId) {
    const { thread, run, attempt } = yield* projections.getThreadReadContext(threadId);
    // A subagent is checked against its own provider policy, like any other thread.
    if (thread.applicationAgent || thread.workflowRun || thread.deletedAt || thread.archivedAt)
      return yield* denied();
    const modelSelection = run?.modelSelection ?? thread.modelSelection;
    const instance = yield* providers.getInstance(modelSelection.instanceId);
    if (!instance?.enabled || !instance.threadReadScope) return yield* denied();
    const provider = yield* instance.snapshot.getSnapshot;
    if (
      !provider.enabled ||
      !provider.installed ||
      provider.applicationOnly ||
      provider.availability === "unavailable"
    )
      return yield* denied();
    // Widening permissions while a turn is running takes effect on its next turn.
    const started = attempt?.startedModes;
    if (run && (!started || attempt?.providerInstanceId !== modelSelection.instanceId))
      return yield* denied();
    const policy = yield* policies.resolve({
      suppressOwnerInstructions: true,
      allowLegacyLocalGuidance: false,
      includeTempDir: false,
      thread: started
        ? {
            ...thread,
            runtimeMode: isRuntimeModeAbove(thread.runtimeMode, started.runtimeMode)
              ? started.runtimeMode
              : thread.runtimeMode,
            interactionMode: started.interactionMode === "plan" ? "plan" : thread.interactionMode,
          }
        : thread,
      modelSelection,
    });
    const scope = yield* instance.threadReadScope(policy);
    if (!scope || !policy.cwd || policy.applicationAgent) return yield* denied();
    const cwd = policy.cwd;
    const roots =
      scope.roots === "workspace"
        ? yield* Effect.forEach([cwd, ...(policy.workspace?.extraRoots ?? [])], (root) =>
            fs.realPath(root),
          )
        : undefined;
    const limits: WorkspaceReadLimits = {
      ...(roots ? { roots } : {}),
      ...(scope.refused ? { refuses: scope.refused.matches } : {}),
    };
    const revision = JSON.stringify([
      run?.id,
      attempt?.id,
      thread.ownerSubject,
      thread.runtimeMode,
      policy.runtimeMode,
      thread.interactionMode,
      policy.interactionMode,
      thread.modelSelection.instanceId,
      modelSelection.instanceId,
      cwd,
      roots,
      scope.refused?.rules,
    ]);
    return { instance, cwd, limits, revision };
  });

  const read = Effect.fnUntraced(function* (
    input: ThreadReadResourceInput,
    cwd: string,
    limits: WorkspaceReadLimits,
  ): Effect.fn.Return<ThreadReadResourceResult, unknown> {
    const { roots, refuses } = limits;
    if (input.kind === "search") {
      // The next key cancels this request. The lookup outlives it, or typing would keep restarting
      // the first scan of a large folder.
      const lookup = yield* entries
        .search({ cwd, query: input.query, limit: SEARCH_CANDIDATES, kind: "file" })
        .pipe(Effect.forkDetach);
      const found = yield* Fiber.join(lookup);
      // Reading may follow a link into another allowed folder. Search names only what is in this one.
      const within = { ...limits, roots: [yield* fs.realPath(cwd)] };
      const matches: string[] = [];
      for (const entry of found.entries) {
        const readable = yield* files
          .resolveRead({ cwd, relativePath: path.join(cwd, entry.path) }, within)
          .pipe(Effect.orElseSucceed(() => null));
        if (readable === null) continue;
        if (matches.length === SEARCH_LIMIT)
          return { kind: "search", files: matches, truncated: true };
        matches.push(entry.path);
      }
      return { kind: "search", files: matches, truncated: found.truncated };
    }
    if (input.kind === "list") {
      const realCwd = yield* fs.realPath(cwd);
      const within = { ...limits, roots: [realCwd] };
      const allowedDirectory = Effect.fnUntraced(function* (directory: string) {
        const real = yield* fs.realPath(directory).pipe(Effect.orElseSucceed(() => null));
        if (real === null || !isWithinRoot(path, real, realCwd)) return false;
        if (yield* internal(real)) return false;
        return !refuses || (!refuses(real) && !refuses(real + path.sep));
      });
      const targetDirectory =
        input.directoryPath === "" ? cwd : path.resolve(cwd, input.directoryPath);
      if (!(yield* allowedDirectory(targetDirectory)))
        return { kind: "unavailable", reason: "missing" };
      const listed = yield* entries
        .list({ cwd, directoryPath: input.directoryPath })
        .pipe(Effect.result);
      if (listed._tag === "Failure") return { kind: "unavailable", reason: "missing" };
      const visible: ProjectEntry[] = [];
      for (const entry of listed.success.entries) {
        const entryPath = path.join(cwd, entry.path);
        if (entry.kind === "directory") {
          if (yield* allowedDirectory(entryPath)) visible.push(entry);
          continue;
        }
        const readable = yield* files
          .resolveRead({ cwd, relativePath: entryPath }, within)
          .pipe(Effect.orElseSucceed(() => null));
        if (readable !== null) visible.push(entry);
      }
      return { kind: "list", entries: visible, truncated: listed.success.truncated };
    }
    if (input.kind === "file" || input.kind === "image" || input.kind === "download") {
      // Resolve links such as ../notes.md on the host. The actual target is
      // checked against the agent's roots after resolving symbolic links.
      const relativePath =
        !path.isAbsolute(input.path) &&
        !input.path.startsWith("~/") &&
        input.path.split("/").includes("..")
          ? cwd + path.sep + input.path
          : input.path;
      if (input.kind === "download") {
        const file = yield* files.resolveRead({ cwd, relativePath }, limits).pipe(
          Effect.flatMap((real) =>
            real === null
              ? Effect.succeed(null)
              : fileDownload({ _tag: "media-file", threadId: input.threadId, path: real }),
          ),
          Effect.provideService(AssetSigner, signer),
          Effect.provideService(Path.Path, path),
          Effect.orElseSucceed(() => null),
        );
        return file
          ? { kind: "download", path: relativePath, ...file }
          : { kind: "unavailable", reason: "missing" };
      }
      if (input.kind === "image") {
        let within = limits;
        if (input.inline) {
          // Only browser captures can load before a click. A symlink cannot expand the scope.
          if (
            path.dirname(relativePath) !== browserArtifactsDir ||
            !/^browser-screenshot-[\w.-]+\.png$/.test(path.basename(relativePath))
          )
            return yield* denied();
          const dir = yield* fs.realPath(browserArtifactsDir);
          if (roots && !roots.some((root) => isWithinRoot(path, dir, root))) return yield* denied();
          within = { ...limits, roots: [dir] };
        }
        const file = yield* files.readBytes({ cwd, relativePath }, within).pipe(Effect.result);
        if (file._tag === "Failure" || file.success.exists === false)
          return { kind: "unavailable", reason: "missing" };
        const { bytes, truncated } = file.success;
        if (truncated) return { kind: "unavailable", reason: "too-large" };
        const mime = imageMimeTypeFromBytes(bytes);
        if (!Schema.is(ThreadImageMime)(mime) || !readImageDimensions(bytes))
          return { kind: "unavailable", reason: "binary" };
        return {
          kind: "image",
          path: file.success.relativePath,
          mime,
          base64: bytes.toString("base64"),
        };
      }
      const file = yield* files.readFile({ cwd, relativePath }, limits).pipe(Effect.result);
      if (file._tag === "Failure")
        return {
          kind: "unavailable",
          reason: file.failure._tag === "WorkspaceBinaryFileError" ? "binary" : "missing",
        };
      if (file.success.exists === false) return { kind: "unavailable", reason: "missing" };
      return {
        kind: "file",
        path: file.success.relativePath,
        contents: file.success.contents,
        truncated: file.success.truncated,
      };
    }

    // Use this thread's recorded roots and revision pairs, never a caller's cwd or refs.
    const { threadId } = input;
    // An expired work folder is gone, so it is no longer among the roots. The thread worked
    // there, so the commits recorded in it stay readable. A folder that later took its path
    // gets no such exception.
    const isExpired = (directory: string) =>
      conversationLocations.read(threadId).pipe(
        Effect.map(({ attachments }) =>
          attachments.some(
            ({ attachment, location }) =>
              attachment.role === "working" &&
              attachment.detachedAt !== null &&
              location.cwd === directory,
          ),
        ),
        Effect.orElseSucceed(() => false),
      );
    const allowed = Effect.fnUntraced(function* (directory: string) {
      if (yield* internal(directory)) return false;
      if (!roots) return true;
      const real = yield* fs.realPath(directory).pipe(Effect.orElseSucceed(() => undefined));
      if (!real) return yield* isExpired(directory);
      return roots.some((root) => isWithinRoot(path, real, root));
    });
    const evidence = yield* changes.read({ threadId }, allowed);
    const sources: Source[] = [];
    const locations: ConversationChangeLocation[] = [];
    for (const repo of evidence.repositories) {
      for (const location of repo.locations) {
        if (
          location.threadId !== threadId ||
          location.origin !== "conversation" ||
          location.kind !== "git-worktree" ||
          !(yield* allowed(location.cwd))
        )
          continue;
        const { locationId, cwd } = location;
        locations.push(location);
        if (location.availability === "live")
          sources.push({ locationId, rangeId: null, cwd, title: repo.name });
        for (const range of location.ranges) {
          sources.push({ locationId, rangeId: range.id, cwd, title: range.title });
        }
      }
    }
    // A project opened before location recording can still have a live worktree.
    if (
      !sources.some((source) => source.cwd === cwd && !source.rangeId) &&
      (yield* allowed(cwd)) &&
      (yield* fs.exists(path.join(cwd, ".git")))
    ) {
      sources.unshift({ locationId: null, rangeId: null, cwd, title: path.basename(cwd) });
    }
    if (input.kind === "changes") return { kind: "changes", sources };
    const source = sources.find(
      (item) => item.locationId === input.locationId && item.rangeId === input.rangeId,
    );
    if (!source) return { kind: "unavailable", reason: "changed" };
    const preview = Effect.fnUntraced(function* (file?: ReviewDiffFileStat) {
      if (source.locationId && source.rangeId) {
        const range = locations
          .find((item) => item.locationId === source.locationId)
          ?.ranges.find((item) => item.id === source.rangeId);
        if (!range) return;
        const patch = yield* changes.rangeDiff({
          threadId,
          locationId: source.locationId,
          fromCommit: range.fromCommit,
          toCommit: range.toCommit,
          ...(file ? { file } : {}),
        });
        return { diff: patch.diff, files: patch.files, truncated: patch.truncated };
      }
      const result = yield* review.getDiffPreview(
        {
          cwd: source.cwd,
          sourceKind: "working-tree",
          ...(file
            ? { file: { ...file, sourceKind: "working-tree" as const } }
            : input.path
              ? { metadataOnly: true }
              : {}),
        },
        allowed,
      );
      const patch = result.sources.find((item) => item.kind === "working-tree");
      if (!patch) return;
      return {
        diff: patch.diff,
        files: patch.files ?? [],
        truncated: patch.truncated || !!result.incomplete || !!patch.patchesDeferred,
      };
    });
    const patch = yield* preview();
    if (!patch) return { kind: "unavailable", reason: "no-repository" };
    const sourceRoots = [
      source.cwd,
      yield* fs.realPath(source.cwd).pipe(Effect.orElseSucceed(() => source.cwd)),
    ];
    const hidden = (file: ReviewDiffFileStat) =>
      !!refuses &&
      [file.path, file.previousPath].some(
        (name) => name !== null && sourceRoots.some((root) => refuses(path.resolve(root, name))),
      );
    if (!input.path) {
      if (!refuses) return { kind: "diff", ...patch };
      // Keep the text only when each section is a listed file the rules allow. Otherwise
      // list the allowed files, which load one by one, as in a large comparison.
      const files = patch.files.filter((file) => !hidden(file));
      const headers = new Set(
        files.map((file) => `diff --git a/${file.previousPath ?? file.path} b/${file.path}`),
      );
      const exact =
        files.length === patch.files.length &&
        (patch.diff === "" ||
          patch.diff
            .split(/(?=^diff --git )/m)
            .every((section) => headers.has(section.split("\n", 1)[0]!)));
      return exact
        ? { kind: "diff", ...patch }
        : { kind: "diff", diff: "", truncated: true, files };
    }
    // A large comparison can omit a whole file. Only forward paths and
    // rename pairs confirmed by Git for this comparison.
    const file = patch.files.find((item) => item.path === input.path);
    if (file && hidden(file)) return { kind: "unavailable", reason: "changed" };
    const single = file && (yield* preview(file));
    if (
      !single ||
      single.files.length !== 1 ||
      single.files[0]?.path !== input.path ||
      hidden(single.files[0])
    )
      return { kind: "unavailable", reason: "changed" };
    return { kind: "diff", ...single };
  });

  return (
    input: ThreadReadResourceInput,
    authorize: Effect.Effect<void, EnvironmentAuthorizationError>,
  ) =>
    Effect.gen(function* () {
      yield* authorize;
      const before = yield* access(input.threadId);
      const result = yield* read(input, before.cwd, before.limits);
      const after = yield* access(input.threadId);
      yield* authorize;
      if (before.instance !== after.instance || before.revision !== after.revision)
        return yield* denied();
      if (Buffer.byteLength(JSON.stringify(result)) > 2 * 1024 * 1024)
        return { kind: "unavailable", reason: "too-large" } as const;
      return result;
    }).pipe(Effect.mapError(denied));
});
