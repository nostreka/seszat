import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as NodeCrypto from "node:crypto";

/**
 * The folder name of a thread's temporary directory. Derived from the id alone, so cleanup can
 * tell which folders belong to threads it knows. Short, because tools put Unix sockets in here
 * and the whole socket path may take at most about 104 bytes.
 */
export const threadTempKey = (threadId: string) =>
  NodeCrypto.createHash("sha256").update(threadId).digest("hex").slice(0, 12);

/** Where threads whose agents run as the server's own user keep their temporary directories. */
export const threadTempRoot = (baseDir: string, path: Path.Path) => path.resolve(baseDir, "tmp");

/**
 * Creates the thread's temporary directory for the server's own user, or returns undefined when
 * it can't be created, so the thread still runs with the host's.
 */
export const ensureThreadTempDir = Effect.fn("ensureThreadTempDir")(function* (
  baseDir: string,
  threadId: string,
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const directory = path.join(threadTempRoot(baseDir, path), threadTempKey(threadId));
  return yield* fileSystem.makeDirectory(directory, { recursive: true, mode: 0o700 }).pipe(
    Effect.as(directory),
    Effect.catch((cause) =>
      Effect.logWarning("Could not create the thread's temporary directory.", {
        threadId,
        directory,
        cause,
      }).pipe(Effect.as(undefined)),
    ),
  );
});
