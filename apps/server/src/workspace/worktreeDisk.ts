// @effect-diagnostics-next-line nodeBuiltinImport:off -- statfs reports the filesystem that will hold the checkout.
import { stat, statfs } from "node:fs/promises";
import * as Effect from "effect/Effect";
import type * as Path from "effect/Path";

const probeNearest = <A>(
  directory: string,
  path: Path.Path,
  probe: (existing: string) => Promise<A | null>,
) =>
  Effect.promise(async () => {
    // The prepared directory may not exist yet on the first checkout.
    for (let current = directory; ; current = path.dirname(current)) {
      try {
        return await probe(current);
      } catch (error) {
        if (
          !(error instanceof Error && "code" in error && error.code === "ENOENT") ||
          current === path.dirname(current)
        )
          return null;
      }
    }
  });

export const worktreeDisk = (directory: string, path: Path.Path) =>
  probeNearest(directory, path, async (existing) => {
    const { blocks, bavail, bsize } = await statfs(existing);
    if (blocks <= 0 || bsize <= 0) return null;
    return { freeBytes: bavail * bsize, totalBytes: blocks * bsize, used: 1 - bavail / blocks };
  });

/** Identifies the volume that holds a directory, or will once it is created. */
export const worktreeVolume = (directory: string, path: Path.Path) =>
  probeNearest(directory, path, async (existing) => (await stat(existing, { bigint: true })).dev);

export const worktreeMinimumFreeBytes = (totalBytes: number) =>
  Math.min(15 * 1024 ** 3, totalBytes * 0.15);
