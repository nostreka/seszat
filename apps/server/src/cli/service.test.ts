import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, expect, it } from "@effect/vitest";
import * as HostProcess from "@seszat/shared/HostProcess";
import * as NetService from "@seszat/shared/Net";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import { Command } from "effect/cli";
import { afterEach, vi } from "vite-plus/test";

import packageJson from "../../package.json" with { type: "json" };
import * as BootService from "../service/bootService.ts";
import { formatServiceStatus, serviceCommand } from "./service.ts";

afterEach(() => vi.restoreAllMocks());

const status = {
  supported: true,
  installed: true,
  current: true,
  unitPath: "/home/me/.config/systemd/user/seszat.service",
  logPath: "/home/me/.seszat/userdata/logs/boot-service.log",
} as const;

it("reports the installed service and host paths", () => {
  assert.equal(
    formatServiceStatus(status),
    [
      "Seszat service",
      "  Status: installed",
      "  Unit: /home/me/.config/systemd/user/seszat.service",
      "  Logs: /home/me/.seszat/userdata/logs/boot-service.log",
    ].join("\n"),
  );
});

it("explains how to install when not installed and how to recreate a stale unit", () => {
  const notInstalled = formatServiceStatus({ ...status, installed: false, current: false });
  assert.include(notInstalled, "seszat service install");

  const stale = formatServiceStatus({ ...status, current: false });
  assert.include(stale, "@seszat/server");
  assert.include(stale, "seszat service uninstall");
  assert.include(stale, "seszat service install");
});

it("formats systemd problems with seszat commands", () => {
  const output = formatServiceStatus({
    ...status,
    current: false,
    problems: ["linger-disabled", "service-stopped"],
  });

  expect(output).toContain("[linger-disabled]");
  expect(output).toContain("last login session ends");
  expect(output).toContain('sudo loginctl enable-linger "$(id -un)"');
  expect(output).toContain("[service-stopped]");
  expect(output).toContain("seszat service restart");
});

it("explains where the service is supported", () => {
  assert.include(
    formatServiceStatus({ ...status, supported: false, installed: false }),
    "Supported on: Linux with systemd, macOS with launchd",
  );
});

function makeTestService(
  serviceStatus: BootService.BootServiceStatus,
  restartResult: "queued" | "restarted" | "skipped",
) {
  const installs: Array<true> = [];
  const restarts: Array<true> = [];
  const uninstalls: Array<true> = [];
  const service = BootService.BootService.of({
    install: Effect.sync(() => {
      installs.push(true);
      return {
        program: ["/usr/bin/node", "/usr/lib/node_modules/@seszat/server/dist/bin.mjs", "serve"],
        baseDir: serviceStatus.installedBaseDir ?? "/home/me/.seszat",
        unitPath: serviceStatus.unitPath,
        logPath: serviceStatus.logPath,
      };
    }),
    status: Effect.succeed(serviceStatus),
    restart: Effect.sync(() => {
      restarts.push(true);
      return restartResult;
    }),
    withStopped: (operation) => operation,
    uninstall: Effect.sync(() => {
      uninstalls.push(true);
      return serviceStatus.installed;
    }),
  });
  return { service, installs, restarts, uninstalls };
}

const runServiceCli = (args: ReadonlyArray<string>) => {
  const output: string[] = [];
  return Command.runWith(serviceCommand, { version: packageJson.version })(args).pipe(
    Effect.provideService(HostProcess.Environment, {}),
    Effect.provideService(Console.Console, {
      ...globalThis.console,
      log: (value: string) => output.push(value),
    }),
    Effect.provide(ConfigProvider.layer(ConfigProvider.fromEnv({ env: {} }))),
    Effect.as(output),
  );
};

it.layer(Layer.mergeAll(NodeServices.layer, NetService.layer))("service commands", (it) => {
  it.effect("installs the user service for this home", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "seszat-service-cli-test-" });
      const { service, installs } = makeTestService(
        { ...status, installed: false, installedBaseDir: baseDir },
        "skipped",
      );
      vi.spyOn(BootService, "layer").mockReturnValue(
        Layer.succeed(BootService.BootService, service),
      );

      const output = yield* runServiceCli(["install", "--base-dir", baseDir]);
      expect(installs).toEqual([true]);
      expect(output.join("\n")).toContain("Installed and started the Seszat service.");
      expect(output.join("\n")).toContain(status.unitPath);
    }),
  );

  it.effect("restart reports whether the owner's request was completed, queued or skipped", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "seszat-service-cli-test-" });
      for (const [outcome, message] of [
        ["restarted", "Restarted the Seszat service."],
        ["queued", "Queued a restart of the Seszat service."],
        ["skipped", "No Seszat service is installed for this home."],
      ] as const) {
        const { service, restarts } = makeTestService(status, outcome);
        vi.spyOn(BootService, "layer").mockReturnValue(
          Layer.succeed(BootService.BootService, service),
        );
        const output = yield* runServiceCli(["restart", "--base-dir", baseDir]);

        expect(restarts).toEqual([true]);
        expect(output).toEqual([message]);
      }
    }),
  );

  // Catches: `seszat service uninstall` removing the one per-user unit while it serves another home.
  it.effect.each([
    { label: "this home's service", otherHome: false, unreadable: false, removed: [true] },
    { label: "another home's service", otherHome: true, unreadable: false, removed: [] },
    { label: "an unreadable service", otherHome: false, unreadable: true, removed: [true] },
  ])("uninstall removes only $label", (input) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const baseDir = yield* fs.makeTempDirectoryScoped({ prefix: "seszat-service-cli-test-" });
      const { service, uninstalls } = makeTestService(
        { ...status, installedBaseDir: input.otherHome ? "/home/me/.seszat" : baseDir },
        "skipped",
      );
      vi.spyOn(BootService, "layer").mockReturnValue(
        Layer.succeed(
          BootService.BootService,
          input.unreadable
            ? {
                ...service,
                status: Effect.fail(new BootService.BootServiceInstallError({ cause: "EACCES" })),
              }
            : service,
        ),
      );

      const output = yield* runServiceCli(["uninstall", "--base-dir", baseDir]);

      expect(uninstalls).toEqual(input.removed);
      expect(output.join("\n")).toContain(input.otherHome ? "/home/me/.seszat" : "Removed");
    }),
  );
});
