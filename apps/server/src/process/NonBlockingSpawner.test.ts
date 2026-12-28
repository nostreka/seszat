import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import * as HostProcess from "@seszat/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import * as ProcessLauncher from "./ProcessLauncher.ts";

const layer = ProcessLauncher.layerServer.pipe(Layer.provideMerge(NodeServices.layer));

describe.runIf(HostProcess.Platform.defaultValue() === "linux")("NonBlockingSpawner", () => {
  it.live("notices when a command it already launched is removed, disabled or moved", () =>
    // Catches: a remembered PATH search or binary hiding that the command can no longer start.
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
      const root = yield* fs.makeTempDirectoryScoped();
      const [first, second] = [path.join(root, "first"), path.join(root, "second")];
      yield* fs.makeDirectory(first);
      yield* fs.makeDirectory(second);
      const shell = yield* fs.realPath("/bin/sh");
      const run = spawner
        .string(
          ChildProcess.make("tool", ["-c", "echo ran"], { cwd: root, env: { PATH: `${first}:${second}` } }),
        )
        .pipe(
          Effect.map((output) => output.trim()),
          Effect.catch((error) => Effect.succeed(error.reason._tag)),
        );

      yield* fs.copyFile(shell, path.join(second, "tool"));
      yield* fs.chmod(path.join(second, "tool"), 0o755);
      expect([yield* run, yield* run]).toEqual(["ran", "ran"]);

      yield* fs.chmod(path.join(second, "tool"), 0o644);
      expect(yield* run).toBe("PermissionDenied");

      yield* fs.remove(path.join(second, "tool"));
      expect(yield* run).toBe("NotFound");

      yield* fs.copyFile(shell, path.join(first, "tool"));
      yield* fs.chmod(path.join(first, "tool"), 0o755);
      expect(yield* run).toBe("ran");

      // A script with a missing interpreter fails to start although the file itself is executable.
      yield* fs.writeFileString(path.join(first, "tool"), `#!${root}/gone\n`);
      expect(yield* run).toBe("NotFound");
    }).pipe(Effect.scoped, Effect.provide(layer)),
  );

  it.live("keeps the output of many commands started at once apart", () =>
    // Catches: a stdio socket accepted on another listener reaching the wrong command.
    Effect.gen(function* () {
      const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
      const names = Array.from({ length: 60 }, (_, index) => `command-${index}`);
      const outputs = yield* Effect.forEach(
        names,
        (name) => spawner.string(ChildProcess.make("echo", [name])),
        { concurrency: "unbounded" },
      );
      expect(outputs.map((output) => output.trim())).toEqual(names);
    }).pipe(Effect.provide(layer)),
  );
});
