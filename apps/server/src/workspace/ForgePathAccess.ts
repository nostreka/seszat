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

/** Inspect the actual destination without Git, registration, or filesystem writes. */
export function makeForgePathAccess({
  fileSystem: fs,
  path,
}: {
  readonly fileSystem: FileSystem.FileSystem;
  readonly path: Path.Path;
}) {
  const resolveTarget = Effect.fn("ForgePathAccess.resolveTarget")(function* (
    target: string,
  ): Effect.fn.Return<string, PlatformError> {
    const absolute = path.resolve(target);
    const real = yield* fs.realPath(absolute).pipe(
      Effect.catchIf(
        (error) => error.reason._tag === "NotFound",
        () => Effect.succeed(null),
      ),
    );
    if (real !== null) return real;
    // A dangling file or directory link can still lead into a mirror.
    const link = yield* fs.readLink(absolute).pipe(
      Effect.catchIf(
        (error) => error.reason._tag === "NotFound",
        () => Effect.succeed(null),
      ),
    );
    if (link !== null) return yield* resolveTarget(path.resolve(path.dirname(absolute), link));
    const parent = path.dirname(absolute);
    if (parent === absolute) return absolute;
    return path.join(yield* resolveTarget(parent), path.basename(absolute));
  });

  const isForgeMirror = Effect.fn("ForgePathAccess.isForgeMirror")(function* (target: string) {
    const canonical = yield* resolveTarget(target);
    const root = yield* Config.String("SESZAT_READ_ONLY_ROOT").pipe(Config.option, Effect.orDie);
    if (Option.isSome(root) && root.value !== "") {
      const relative = path.relative(yield* resolveTarget(root.value), canonical);
      if (
        relative === "" ||
        (relative !== ".." && !relative.startsWith(`..${path.sep}`) && !path.isAbsolute(relative))
      )
        return true;
    }
    let directory = canonical;
    const targetStat = yield* fs.stat(directory).pipe(
      Effect.catchIf(
        (error) => error.reason._tag === "NotFound",
        () => Effect.succeed(null),
      ),
    );
    if (targetStat !== null && targetStat.type !== "Directory") directory = path.dirname(directory);
    while (true) {
      const gitEntry = yield* fs.stat(path.join(directory, ".git")).pipe(
        Effect.catchIf(
          (error) => error.reason._tag === "NotFound",
          () => Effect.succeed(null),
        ),
      );
      if (
        gitEntry?.type === "Directory" &&
        (yield* fs.exists(path.join(directory, FORGE_CHECKOUT_MARKER_FILE)))
      )
        return true;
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
