import * as Config from "effect/Config";
import * as Option from "effect/Option";
import * as Effect from "effect/Effect";
import type * as FileSystem from "effect/FileSystem";
import type * as Path from "effect/Path";
import type { PlatformError } from "effect/PlatformError";
import * as Schema from "effect/Schema";
import { ServerConfig } from "../config.ts";
import {
  managedStoreRoot,
  managedViewRoot,
} from "../conversationLocations/ManagedReferencePaths.ts";

const FORGE_CHECKOUT_MARKER_FILE = ".git/seszat-forge.json";
export const MANAGED_REFERENCE_MARKER = ".seszat-managed-references";

export class ForgeMirrorReadOnlyError extends Schema.TaggedError<ForgeMirrorReadOnlyError>()(
  "ForgeMirrorReadOnlyError",
  { path: Schema.String },
) {
  override get message() {
    return `Forge mirror '${this.path}' is read-only. Prepare or select a separate worktree before editing or starting a process.`;
  }
}

export const isForgeMirrorReadOnlyError = Schema.is(ForgeMirrorReadOnlyError);

const MAX_SYMLINK_DEPTH = 40;

/** Inspect the actual destination without Git, registration, or filesystem writes. */
export function makeForgePathAccess({
  fileSystem: fs,
  path,
}: {
  readonly fileSystem: FileSystem.FileSystem;
  readonly path: Path.Path;
}) {
  let cachedReadOnlyRoot: { readonly raw: string; readonly resolved: string } | null = null;

  const resolveTarget = (
    target: string,
    depth = 0,
    visited = new Set<string>(),
  ): Effect.Effect<string, PlatformError> =>
    Effect.gen(function* () {
      const absolute = path.resolve(target);
      const real = yield* fs.realPath(absolute).pipe(
        Effect.catchIf(
          (error) => error.reason._tag === "NotFound" || error.reason._tag === "BadResource",
          () => Effect.succeed(null),
        ),
      );
      if (real !== null) return real;
      // A dangling file or directory link can still lead into a mirror; bound depth and
      // track visited link paths so cyclic dangling symlinks terminate instead of recursing forever.
      if (depth < MAX_SYMLINK_DEPTH && !visited.has(absolute)) {
        const link = yield* fs.readLink(absolute).pipe(
          Effect.catchIf(
            (error) =>
              error.reason._tag === "NotFound" ||
              error.reason._tag === "BadResource" ||
              error.reason._tag === "InvalidData" ||
              error.reason._tag === "Unknown",
            () => Effect.succeed(null),
          ),
        );
        if (link !== null) {
          const nextVisited = new Set(visited);
          nextVisited.add(absolute);
          return yield* resolveTarget(
            path.resolve(path.dirname(absolute), link),
            depth + 1,
            nextVisited,
          );
        }
      }
      const parent = path.dirname(absolute);
      if (parent === absolute || visited.has(absolute)) return absolute;
      const nextVisited = new Set(visited);
      nextVisited.add(absolute);
      return path.join(yield* resolveTarget(parent, depth, nextVisited), path.basename(absolute));
    }).pipe(Effect.withSpan("ForgePathAccess.resolveTarget"));

  const contains = (root: string, target: string) => {
    const relative = path.relative(root, target);
    return relative !== ".." && !relative.startsWith(`..${path.sep}`) && !path.isAbsolute(relative);
  };
  // Every folder up to the root is looked at anyway, so a busy event loop is waited for once.
  const hasMarker = (target: string) => {
    const directories = [target];
    for (let parent = path.dirname(target); parent !== directories.at(-1); ) {
      directories.push(parent);
      parent = path.dirname(parent);
    }
    return Effect.forEach(
      directories.flatMap((directory) => [
        path.join(directory, MANAGED_REFERENCE_MARKER),
        path.join(directory, FORGE_CHECKOUT_MARKER_FILE),
      ]),
      (marker) =>
        fs.stat(marker).pipe(
          Effect.as(true),
          Effect.catchIf(
            (error) => error.reason._tag === "NotFound" || error.reason._tag === "BadResource",
            () => Effect.succeed(false),
          ),
        ),
      { concurrency: "unbounded" },
    ).pipe(Effect.map((found) => found.includes(true)));
  };
  const isForgeMirror = Effect.fn("ForgePathAccess.isForgeMirror")(function* (target: string) {
    const canonical = yield* resolveTarget(target);
    const requested = path.resolve(target);
    // Both ends matter: deleting an outbound symlink changes the view itself.
    if (yield* hasMarker(canonical)) return true;
    if (requested !== canonical && (yield* hasMarker(requested))) return true;
    // Even a missing marker must not open up this installation's private roots.
    const config = yield* Effect.serviceOption(ServerConfig);
    if (Option.isSome(config)) {
      for (const directory of [
        managedViewRoot(config.value.worktreesDir),
        managedStoreRoot(config.value.baseDir),
      ]) {
        if (contains(directory, requested) || contains(yield* resolveTarget(directory), canonical))
          return true;
      }
    }
    const root = yield* Config.String("SESZAT_READ_ONLY_ROOT").pipe(Config.option, Effect.orDie);
    if (Option.isSome(root) && root.value !== "") {
      const resolvedRoot =
        cachedReadOnlyRoot !== null && cachedReadOnlyRoot.raw === root.value
          ? cachedReadOnlyRoot.resolved
          : yield* resolveTarget(root.value).pipe(
              Effect.tap((resolved) =>
                Effect.sync(() => {
                  cachedReadOnlyRoot = { raw: root.value, resolved };
                }),
              ),
            );
      if (contains(resolvedRoot, canonical)) return true;
    }
    return false;
  });
  const assertWritable = Effect.fn("ForgePathAccess.assertWritable")(function* (target: string) {
    if (yield* isForgeMirror(target)) return yield* new ForgeMirrorReadOnlyError({ path: target });
  });
  return { isForgeMirror, assertWritable };
}
