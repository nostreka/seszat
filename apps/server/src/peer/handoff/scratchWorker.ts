import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import { buffer } from "node:stream/consumers";
import * as HandoffScratch from "./HandoffScratch.ts";

/** Staging files never cross accounts. Only the tar bytes travel through the pipe. */
export async function runScratchWorker(
  command: "__pack-scratch" | "__unpack-scratch",
  cwd: string,
) {
  if (command === "__unpack-scratch") {
    await Effect.runPromise(
      HandoffScratch.unpack(await buffer(process.stdin), cwd).pipe(
        Effect.provide(NodeServices.layer),
      ),
    );
    return;
  }
  const archive = await Effect.runPromise(
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const temp = yield* fs.makeTempDirectoryScoped({ prefix: "seszat-handoff-" });
      const packed = yield* HandoffScratch.pack(path.dirname(cwd), cwd, temp);
      return yield* fs.readFile(packed.bundlePath);
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );
  process.stdout.write(archive);
}
