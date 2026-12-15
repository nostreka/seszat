import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { ThreadId, type TerminalSessionSnapshot } from "@seszat/contracts";
import * as HostProcess from "@seszat/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import { ChildProcessSpawner } from "effect/process";

import * as ServerConfig from "../config.ts";
import { TerminalManager } from "../terminal/Manager.ts";
import * as EditorSessionService from "./EditorSessionService.ts";

it.effect(
  "skips cold-open remote nvim probe when socket is absent while preserving busy-terminal check and PATH re-resolution",
  () =>
    // Catches: wasted nvim subprocess spawn on cold open, bypassing EditorSessionBusyError when running, or stale cached nvim path after PATH change.
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const root = yield* fs.makeTempDirectoryScoped({ prefix: "editor-session-test-" });
        const binDir1 = path.join(root, "bin1");
        const binDir2 = path.join(root, "bin2");
        const repoDir = path.join(root, "repo");
        yield* fs.makeDirectory(binDir1, { recursive: true });
        yield* fs.makeDirectory(binDir2, { recursive: true });
        yield* fs.makeDirectory(repoDir, { recursive: true });
        const nvim1 = path.join(binDir1, "nvim");
        const nvim2 = path.join(binDir2, "nvim");
        yield* fs.writeFileString(nvim1, "#!/bin/sh\nexit 0\n");
        yield* fs.writeFileString(nvim2, "#!/bin/sh\nexit 0\n");
        yield* fs.chmod(nvim1, 0o755);
        yield* fs.chmod(nvim2, 0o755);
        yield* fs.writeFileString(path.join(repoDir, "hello.ts"), "export const x = 1;\n");

        let clientProbeSpawns = 0;
        let running = false;
        const openedArgvs: Array<ReadonlyArray<string>> = [];

        const spawnerLayer = Layer.mock(ChildProcessSpawner.ChildProcessSpawner)({
          exitCode: () => {
            clientProbeSpawns += 1;
            return Effect.succeed(1 as never);
          },
        });
        const terminalsLayer = Layer.mock(TerminalManager)({
          status: () =>
            Effect.succeed(running ? ({ status: "running" } as never) : null),
          open: (input) => {
            openedArgvs.push(input.commandArgv ?? []);
            return Effect.succeed({} as TerminalSessionSnapshot);
          },
        });

        const service = yield* EditorSessionService.EditorSessionService.pipe(
          Effect.provide(
            EditorSessionService.layer.pipe(
              Layer.provide(
                Layer.mergeAll(
                  ServerConfig.ServerConfig.layerTest(root, root),
                  spawnerLayer,
                  terminalsLayer,
                ),
              ),
            ),
          ),
        );

        const threadId = ThreadId.make("thread-editor-1");
        const first = yield* service
          .openFile({ threadId, cwd: repoDir, relativePath: "hello.ts" })
          .pipe(Effect.provideService(HostProcess.Environment, { PATH: binDir1 }));
        expect(first.outcome).toBe("launched");
        expect(clientProbeSpawns).toBe(0);
        expect(openedArgvs[0]?.[0]).toBe(nvim1);

        // Busy terminal check still blocks launching even when socket does not exist yet.
        running = true;
        const busyError = yield* Effect.flip(
          service
            .openFile({ threadId, cwd: repoDir, relativePath: "hello.ts" })
            .pipe(Effect.provideService(HostProcess.Environment, { PATH: binDir1 })),
        );
        expect(busyError._tag).toBe("EditorSessionBusyError");
        expect(clientProbeSpawns).toBe(0);

        // Changing PATH re-resolves nvim immediately instead of reusing the old cached binary.
        running = false;
        const second = yield* service
          .openFile({ threadId, cwd: repoDir, relativePath: "hello.ts" })
          .pipe(Effect.provideService(HostProcess.Environment, { PATH: binDir2 }));
        expect(second.outcome).toBe("launched");
        expect(openedArgvs[1]?.[0]).toBe(nvim2);
      }),
    ).pipe(Effect.provide(NodeServices.layer)),
);
