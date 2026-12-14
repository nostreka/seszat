import * as Effect from "effect/Effect";
import type * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";

/**
 * Whether `cwd` belongs to another OS user, as the folders of a person whose agents run as
 * their own Linux user do. The server may read there, but it writes, records and checkpoints
 * nothing, and asks Git nothing: Git refuses a repository that is someone else's.
 */
export const isForeignFolder = (fs: FileSystem.FileSystem, cwd: string): Effect.Effect<boolean> => {
  const own = process.getuid?.();
  return own === undefined
    ? Effect.succeed(false)
    : fs.stat(cwd).pipe(
        Effect.map((info) => Option.isSome(info.uid) && info.uid.value !== own),
        Effect.orElseSucceed(() => false),
      );
};
