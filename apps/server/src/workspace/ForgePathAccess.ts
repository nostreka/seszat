import * as Config from "effect/Config";
import * as Option from "effect/Option";
import * as Effect from "effect/Effect";
import type * as FileSystem from "effect/FileSystem";
import type * as Path from "effect/Path";
import type { PlatformError } from "effect/PlatformError";
import * as Schema from "effect/Schema";

const FORGE_CHECKOUT_MARKER_FILE = ".git/seszat-forge.json";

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

  const isForgeMirror = Effect.fn("ForgePathAccess.isForgeMirror")(function* (target: string) {
    const canonical = yield* resolveTarget(target);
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
      const relative = path.relative(resolvedRoot, canonical);
      if (
        relative === "" ||
        (relative !== ".." && !relative.startsWith(`..${path.sep}`) && !path.isAbsolute(relative))
      )
        return true;
    }
    let directory = canonical;
    const targetStat = yield* fs.stat(directory).pipe(
      Effect.catchIf(
        (error) => error.reason._tag === "NotFound" || error.reason._tag === "BadResource",
        () => Effect.succeed(null),
      ),
    );
    if (targetStat !== null && targetStat.type !== "Directory") directory = path.dirname(directory);
    while (true) {
      const marker = yield* fs.stat(path.join(directory, FORGE_CHECKOUT_MARKER_FILE)).pipe(
        Effect.catchIf(
          (error) => error.reason._tag === "NotFound" || error.reason._tag === "BadResource",
          () => Effect.succeed(null),
        ),
      );
      if (marker !== null) return true;
      const parent = path.dirname(directory);
      if (parent === directory) return false;
      directory = parent;
    }
  });
  const assertWritable = Effect.fn("ForgePathAccess.assertWritable")(function* (target: string) {
    if (yield* isForgeMirror(target)) return yield* new ForgeMirrorReadOnlyError({ path: target });
  });
  return { isForgeMirror, assertWritable };
}
