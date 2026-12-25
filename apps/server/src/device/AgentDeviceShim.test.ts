import { execFile } from "node:child_process";
import { promisify } from "node:util";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";

import { bindAgentDeviceLauncher } from "./AgentDeviceShim.ts";

const execFileAsync = promisify(execFile);

const TestLayer = NodeServices.layer;

const runLauncher = (launcher: string, args: ReadonlyArray<string>, exitCode = 0) =>
  Effect.promise(() =>
    execFileAsync(launcher, [...args], {
      env: { ...process.env, FAKE_AGENT_DEVICE_EXIT: String(exitCode) },
    }).then(
      ({ stdout, stderr }) => ({ code: 0, stdout, stderr }),
      (error: { code?: number; stdout?: string; stderr?: string }) => ({
        code: typeof error.code === "number" ? error.code : 1,
        stdout: error.stdout ?? "",
        stderr: error.stderr ?? "",
      }),
    ),
  );

it.layer(TestLayer)("AgentDeviceShim help notes", (it) => {
  it.effect(
    "distinguishes install and reinstall in help output without touching JSON or other topics",
    () =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const dir = yield* fs.makeTempDirectoryScoped({ prefix: "agent-device-shim-test-" });
        const entryPath = path.join(dir, "fake-agent-device.mjs");
        yield* fs.writeFileString(
          entryPath,
          [
            'process.stdout.write("HELP:" + process.argv.slice(2).join(" ") + "\\n");',
            "process.exit(Number(process.env.FAKE_AGENT_DEVICE_EXIT ?? 0));",
          ].join("\n"),
        );

        const launcher = yield* bindAgentDeviceLauncher({
          entryPath,
          stateDir: dir,
          session: "session-1",
          targetArgs: ["--platform", "ios", "--udid", "SIM-1"],
        });

        const helpReinstall = yield* runLauncher(launcher, ["help", "reinstall"]);
        expect(helpReinstall.code).toBe(0);
        expect(helpReinstall.stdout).toContain("HELP:help reinstall");
        expect(helpReinstall.stdout).toContain(
          "reinstall uninstalls the app first and wipes its local app data",
        );
        expect(helpReinstall.stdout).toContain("install <app> <path>");

        const reinstallHelpFlag = yield* runLauncher(launcher, ["reinstall", "--help"]);
        expect(reinstallHelpFlag.code).toBe(0);
        expect(reinstallHelpFlag.stdout).toContain(
          "reinstall uninstalls the app first and wipes its local app data",
        );

        const reinstallShortFlag = yield* runLauncher(launcher, ["reinstall", "-h"]);
        expect(reinstallShortFlag.code).toBe(0);
        expect(reinstallShortFlag.stdout).toContain(
          "reinstall uninstalls the app first and wipes its local app data",
        );

        const helpInstall = yield* runLauncher(launcher, ["help", "install"]);
        expect(helpInstall.code).toBe(0);
        expect(helpInstall.stdout).toContain(
          "install updates an already-installed app in place and keeps its local app data",
        );
        expect(helpInstall.stdout).toContain("reinstall");

        const installHelpFlag = yield* runLauncher(launcher, ["install", "--help"]);
        expect(installHelpFlag.code).toBe(0);
        expect(installHelpFlag.stdout).toContain(
          "install updates an already-installed app in place and keeps its local app data",
        );

        const jsonHelp = yield* runLauncher(launcher, ["help", "reinstall", "--json"]);
        expect(jsonHelp.code).toBe(0);
        expect(jsonHelp.stdout).not.toContain("Note:");

        const otherTopic = yield* runLauncher(launcher, ["help", "open"]);
        expect(otherTopic.code).toBe(0);
        expect(otherTopic.stdout).not.toContain("Note:");

        const failedHelp = yield* runLauncher(launcher, ["help", "reinstall"], 1);
        expect(failedHelp.code).toBe(1);
        expect(failedHelp.stdout).not.toContain("Note:");
      }),
  );
});
