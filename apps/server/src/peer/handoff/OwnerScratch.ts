import { ThreadHandoffError } from "@seszat/contracts";
import * as HostProcess from "@seszat/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import { OwnerUsers, ownerScratchRoot } from "../../orchestration-v2/OwnerUsers.ts";
import { MAX_HANDOFF_BUNDLE_BYTES } from "./HandoffGit.ts";
import * as HandoffScratch from "./HandoffScratch.ts";

/** A mapped owner may be the only user able to read or write their scratch folder. */
export const make = Effect.gen(function* () {
  const users = Option.getOrUndefined(yield* Effect.serviceOption(OwnerUsers));
  const path = yield* Path.Path;
  const command = yield* HostProcess.ExecutablePath;
  const entry = yield* path
    .fromFileUrl(
      new URL(import.meta.url.endsWith(".ts") ? "../../bin.ts" : "./bin.mjs", import.meta.url),
    )
    .pipe(Effect.orDie);
  const prefix = (yield* HostProcess.IsExecutable) ? [] : [entry];
  return Effect.fnUntraced(function* (cwd: string, subject?: string | null) {
    if (!users?.configured) return undefined;
    const owner = yield* users.forOwner(subject);
    if (!owner) return undefined;
    if (path.dirname(cwd) !== ownerScratchRoot(owner) || path.resolve(cwd) !== cwd)
      return yield* HandoffScratch.invalid;
    const undo = Effect.suspend(() =>
      users.run(owner, { command: "rm", args: ["-rf", "--", cwd] }),
    ).pipe(Effect.ignore);
    const unpack = (archive: Uint8Array) =>
      users
        .run(owner, { command, args: [...prefix, "__unpack-scratch", cwd], stdin: archive })
        .pipe(
          Effect.mapError(() => HandoffScratch.invalid),
          Effect.flatMap((result) =>
            result.code === 0 ? Effect.void : Effect.fail(HandoffScratch.invalid),
          ),
        );
    const pack = Effect.gen(function* () {
      const chunks: Uint8Array[] = [];
      let bundleBytes = 0;
      const result = yield* users
        .run(owner, {
          command,
          args: [...prefix, "__pack-scratch", cwd],
          outputMode: "truncate",
          maxOutputBytes: 1024,
          onStdoutChunk(chunk) {
            bundleBytes += chunk.byteLength;
            if (bundleBytes <= MAX_HANDOFF_BUNDLE_BYTES) chunks.push(chunk);
          },
        })
        .pipe(
          Effect.mapError(
            (cause) =>
              new ThreadHandoffError({
                reason: "failed",
                message: "Could not run the folder transfer as its owner.",
                cause,
              }),
          ),
        );
      if (result.code !== 0 || !bundleBytes || bundleBytes > MAX_HANDOFF_BUNDLE_BYTES)
        return yield* new ThreadHandoffError({
          reason: "failed",
          message: "Could not pack the thread's folder as its owner.",
        });
      return { bytes: Buffer.concat(chunks, bundleBytes), bundleBytes };
    });
    return { pack, unpack, undo };
  });
});
