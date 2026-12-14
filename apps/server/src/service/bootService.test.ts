import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import * as HostProcess from "@seszat/shared/HostProcess";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import * as ProcessRunner from "../processRunner.ts";
import * as BootService from "./bootService.ts";

const linuxNode = "/usr/bin/node";
const linuxEntry = "/usr/lib/node_modules/@seszat/server/dist/bin.mjs";
const linuxPlan: BootService.BootServicePlan = {
  program: [linuxNode, linuxEntry, "serve"],
  baseDir: "/home/user/.seszat",
  logPath: "/home/user/.seszat/userdata/logs/boot-service.log",
  unitPath: "/home/user/.config/systemd/user/seszat.service",
};

it("renders the standalone Node CLI systemd unit with SESZAT_HOME and OOM protection", () => {
  const unit = BootService.renderBootServiceUnit(linuxPlan);

  expect(unit).toContain(`ExecStart=${linuxNode} ${linuxEntry} serve`);
  expect(unit).toContain("Environment=SESZAT_HOME=/home/user/.seszat");
  expect(unit).toContain("Environment=SESZAT_BOOT_SERVICE_UNIT=seszat.service");
  expect(unit).toContain("KillMode=mixed");
  expect(unit).toContain("OOMPolicy=continue");
});

it("reads the served Seszat home back out of a rendered unit or plist", () => {
  const plan = (baseDir: string): BootService.BootServicePlan => ({
    program: [linuxNode, linuxEntry, "serve"],
    baseDir,
    logPath: `${baseDir}/userdata/logs/boot-service.log`,
    unitPath: "/home/user/.config/systemd/user/seszat.service",
  });

  expect(
    BootService.bootServiceBaseDirOf(BootService.renderBootServiceUnit(plan("/home/user/.seszat"))),
  ).toBe("/home/user/.seszat");
  // Spaces and specifiers are quoted and escaped on the way in.
  expect(
    BootService.bootServiceBaseDirOf(
      BootService.renderBootServiceUnit(plan("/home/user/Seszat Data/100%")),
    ),
  ).toBe("/home/user/Seszat Data/100%");
  expect(
    BootService.bootServiceBaseDirOf(
      BootService.renderBootServicePlist(plan("/Users/user/a&b"), {
        homeDir: "/Users/user",
        environmentPath: "/usr/bin",
      }),
    ),
  ).toBe("/Users/user/a&b");
  expect(BootService.bootServiceBaseDirOf("[Service]\nExecStart=/x\n")).toBeUndefined();
});

const macPlan: BootService.BootServicePlan = {
  program: [
    "/opt/homebrew/bin/node",
    "/opt/homebrew/lib/node_modules/@seszat/server/dist/bin.mjs",
    "serve",
  ],
  baseDir: "/Users/user/.seszat",
  logPath: "/Users/user/.seszat/userdata/logs/boot-service.log",
  unitPath: "/Users/user/Library/LaunchAgents/dev.seszat.service.plist",
};
const macRenderOptions = {
  homeDir: "/Users/user",
  environmentPath: "/opt/homebrew/bin:/usr/bin:/bin",
};

it("renders the macOS launch agent with PATH, SESZAT_HOME, stdio logs, and XML escaping", () => {
  const plist = BootService.renderBootServicePlist(macPlan, macRenderOptions);

  expect(plist).toContain("<string>dev.seszat.service</string>");
  expect(plist).toContain("<key>SESZAT_HOME</key>\n    <string>/Users/user/.seszat</string>");
  expect(plist).toContain(
    `    <key>PATH</key>\n    <string>${macRenderOptions.environmentPath}</string>`,
  );
  expect(plist).toContain("<key>RunAtLoad</key>\n  <true/>");
  expect(plist).toContain("<key>KeepAlive</key>\n  <true/>");
  expect(plist).toContain("<key>ExitTimeOut</key>\n  <integer>90</integer>");
  expect(plist).toContain(
    "<key>StandardOutPath</key>\n  <string>/Users/user/.seszat/userdata/logs/boot-service.log</string>",
  );

  const escaped = BootService.renderBootServicePlist(
    { ...macPlan, baseDir: "/Users/user/Seszat & <Home>" },
    { homeDir: "/Users/user", environmentPath: "/Users/user/Tools & <Bin>:/usr/bin" },
  );
  expect(escaped).toContain("<string>/Users/user/Seszat &amp; &lt;Home&gt;</string>");
  expect(escaped).toContain("<string>/Users/user/Tools &amp; &lt;Bin&gt;:/usr/bin</string>");
});

const makeHarness = Effect.fn("test.make_boot_service_harness")(function* (
  platform: NodeJS.Platform = "linux",
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const home = yield* fs.makeTempDirectoryScoped({ prefix: "seszat-boot-service-test-" });
  const baseDir = path.join(home, ".seszat");
  const unitPath =
    platform === "darwin"
      ? path.join(home, "Library", "LaunchAgents", BootService.BOOT_SERVICE_PLIST_FILE)
      : path.join(home, ".config", "systemd", "user", BootService.BOOT_SERVICE_UNIT_FILE);

  const commands: string[] = [];
  const timeouts = new Map<string, unknown>();
  const control: { failCommand: string | undefined; active: boolean; enabled: boolean } = {
    failCommand: undefined,
    active: true,
    enabled: true,
  };
  const runner = ProcessRunner.ProcessRunner.of({
    run: (input: ProcessRunner.ProcessRunInput) =>
      Effect.sync(() => {
        const command = `${input.command} ${input.args.join(" ")}`;
        commands.push(command);
        timeouts.set(command, input.timeout);
        if (command === "systemctl --user stop seszat.service") control.active = false;
        if (command === "systemctl --user restart seszat.service") control.active = true;
        const failed =
          command === control.failCommand ||
          (input.args[1] === "is-active" && !control.active) ||
          (input.args[1] === "is-enabled" && !control.enabled);
        return {
          stdout:
            input.command === "loginctl" && input.args[0] === "show-user"
              ? "yes\n"
              : input.args[1] === "is-enabled"
                ? "enabled\n"
                : "",
          stderr: "",
          code: ChildProcessSpawner.ExitCode(failed ? 1 : 0),
          timedOut: false,
          stdoutTruncated: false,
          stderrTruncated: false,
          stdoutInvalidUtf8: false,
          stderrInvalidUtf8: false,
        };
      }),
  });
  const makeService = (serviceBaseDir = baseDir) =>
    BootService.make({
      baseDir: serviceBaseDir,
      logsDir: path.join(serviceBaseDir, "userdata", "logs"),
      host: { execPath: linuxNode, entryScript: linuxEntry },
    }).pipe(
      Effect.provideService(ProcessRunner.ProcessRunner, runner),
      Effect.provide(
        Layer.mergeAll(
          Layer.succeed(HostProcess.Platform, platform),
          Layer.succeed(HostProcess.UserId, 501),
          Layer.succeed(HostProcess.ExecutablePath, linuxNode),
          Layer.succeed(HostProcess.Arguments, [linuxNode, linuxEntry]),
          Layer.succeed(HostProcess.IsExecutable, false),
          ConfigProvider.layer(ConfigProvider.fromEnv({ env: { HOME: home } })),
        ),
      ),
    );
  const service = yield* makeService();
  return { service, makeService, fs, unitPath, baseDir, commands, timeouts, control };
});

it.layer(NodeServices.layer)("boot service lifecycle", (it) => {
  it.effect("installs once, refuses to overwrite an existing unit, and uninstalls cleanly", () =>
    Effect.gen(function* () {
      const { service, fs, unitPath, baseDir, timeouts } = yield* makeHarness();
      expect((yield* service.status).installed).toBe(false);

      const installed = yield* service.install;
      expect(installed.unitPath).toBe(unitPath);
      expect(yield* service.status).toMatchObject({
        supported: true,
        installed: true,
        current: true,
        installedBaseDir: baseDir,
      });

      // Never overwrite an already installed unit file.
      const before = yield* fs.readFileString(unitPath);
      const duplicate = yield* service.install.pipe(Effect.flip);
      expect(duplicate._tag).toBe("BootServiceAlreadyInstalledError");
      expect(yield* fs.readFileString(unitPath)).toBe(before);

      expect(yield* service.uninstall).toBe(true);
      expect((yield* service.status).installed).toBe(false);
      // Stop timeout must exceed systemd's 90s TimeoutStopSec.
      expect(timeouts.get("systemctl --user disable --now seszat.service")).toEqual(
        Duration.seconds(120),
      );
    }),
  );

  it.effect("restart stops and starts an installed service, and skips another home's unit", () =>
    Effect.gen(function* () {
      const { service, commands, fs, makeService } = yield* makeHarness();
      expect(yield* service.restart).toBe("skipped");
      yield* service.install;
      commands.length = 0;

      expect(yield* service.restart).toBe("restarted");
      expect(commands).toEqual([
        "systemctl --user stop seszat.service",
        "systemctl --user daemon-reload",
        "systemctl --user enable seszat.service",
        "systemctl --user reset-failed seszat.service",
        "systemctl --user restart seszat.service",
      ]);

      const path = yield* Path.Path;
      const otherHome = yield* fs.makeTempDirectoryScoped({ prefix: "seszat-other-home-" });
      const other = yield* makeService(path.join(otherHome, ".seszat"));
      commands.length = 0;
      expect(yield* other.restart).toBe("skipped");
      expect(commands).toEqual([]);
    }),
  );

  it.effect("pauses only this home's running service for maintenance, even when it fails", () =>
    Effect.gen(function* () {
      const { service, commands, control, makeService, fs } = yield* makeHarness();
      yield* service.install;

      const failure = yield* service
        .withStopped(Effect.failSync(() => (control.active ? "running" : "repair failed")))
        .pipe(Effect.flip);
      expect(failure).toBe("repair failed");
      expect(control.active).toBe(true);

      control.active = false;
      control.enabled = false;
      commands.length = 0;
      yield* service.withStopped(Effect.sync(() => commands.push("repair")));
      expect(commands).toContain("systemctl --user stop seszat.service");
      expect(commands).not.toContain("systemctl --user restart seszat.service");

      const otherHome = yield* fs.makeTempDirectoryScoped({ prefix: "seszat-doctor-other-" });
      const other = yield* makeService(otherHome);
      commands.length = 0;
      control.active = true;
      expect(yield* other.withStopped(Effect.sync(() => control.active))).toBe(true);
      expect(commands).toEqual([]);
    }),
  );

  it.effect("fails closed on Windows", () =>
    Effect.gen(function* () {
      const { service } = yield* makeHarness("win32");
      expect((yield* service.status).supported).toBe(false);
      expect((yield* service.install.pipe(Effect.flip))._tag).toBe("BootServiceUnsupportedError");
      expect((yield* service.restart.pipe(Effect.flip))._tag).toBe("BootServiceUnsupportedError");
    }),
  );
});
