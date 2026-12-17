// @effect-diagnostics-next-line nodeBuiltinImport:off -- statfs reports the filesystem that will hold the checkout.
import { statfs } from "node:fs/promises";
import * as Effect from "effect/Effect";
import type * as Path from "effect/Path";

export const worktreeDisk = (directory: string, path: Path.Path) =>
  Effect.promise(async () => {
    // The prepared directory may not exist yet on the first checkout.
    for (let current = directory; ; current = path.dirname(current)) {
      try {
        const { blocks, bavail, bsize } = await statfs(current);
        if (blocks <= 0 || bsize <= 0) return null;
        return { freeBytes: bavail * bsize, totalBytes: blocks * bsize, used: 1 - bavail / blocks };
      } catch (error) {
        if (
          !(error instanceof Error && "code" in error && error.code === "ENOENT") ||
          current === path.dirname(current)
        )
          return null;
      }
    }
  });
