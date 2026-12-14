import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import { Command, GlobalFlag } from "effect/cli";

import type * as ServerConfig from "../config.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as BootService from "../service/bootService.ts";
import { projectLocationFlags, resolveCliAuthConfig } from "./config.ts";

export const layer = (config: ServerConfig.ServerConfig["Service"]) =>
  BootService.layer({
    baseDir: config.baseDir,
    logsDir: config.logsDir,
  }).pipe(Layer.provide(ProcessRunner.layer));

const baseDirOption = (baseDir: string) => `--base-dir '${baseDir.replaceAll("'", `'"'"'`)}'`;

export function formatServiceStatus(
  status: BootService.BootServiceStatus,
  /** Set when the installed unit serves a Seszat home other than the one asked about. */
  otherBaseDir?: string,
): string {
  if (!status.supported) {
    return "Seszat service\n  Status: unavailable on this machine\n  Supported on: Linux with systemd, macOS with launchd";
  }
  if (!status.installed) {
    return [
      "Seszat service",
      "  Status: not installed",
      "  Next: Run `seszat service install` to set up the user background service.",
    ].join("\n");
  }
  if (otherBaseDir !== undefined) {
    return [
      "Seszat service",
      "  Status: installed for another Seszat home",
      `  Base dir: ${otherBaseDir}`,
      `  Next: Pass \`${baseDirOption(otherBaseDir)}\` to manage it.`,
    ].join("\n");
  }
  const problems = (status.problems ?? []).map(
    (problem) => `  [${problem}] ${BootService.formatBootServiceProblem(problem)}`,
  );
  return [
    "Seszat service",
    `  Status: ${status.current ? "installed" : "needs attention"}`,
    `  Unit: ${status.unitPath}`,
    `  Logs: ${status.logPath}`,
    ...problems,
    ...(status.current || problems.length > 0
      ? []
      : [
          "  Next: The unit differs from this `@seszat/server` CLI. Run `seszat service uninstall` then `seszat service install` to recreate it.",
        ]),
  ].join("\n");
}

const runServiceCommand = Effect.fn("cli.service.run")(function* <A, E>(
  flags: { readonly baseDir: Parameters<typeof resolveCliAuthConfig>[0]["baseDir"] },
  run: (baseDir: string) => Effect.Effect<A, E, BootService.BootService | Path.Path>,
) {
  const logLevel = yield* GlobalFlag.LogLevel;
  const config = yield* resolveCliAuthConfig(flags, logLevel);
  return yield* run(config.baseDir).pipe(Effect.provide(layer(config)));
});

/** The home an installed unit serves when it is not `baseDir`; a unit naming no home counts as ours. */
const otherBaseDirOf = Effect.fn("cli.service.other_base_dir")(function* (
  status: BootService.BootServiceStatus,
  baseDir: string,
) {
  const path = yield* Path.Path;
  return status.installedBaseDir !== undefined &&
    path.resolve(status.installedBaseDir) !== path.resolve(baseDir)
    ? status.installedBaseDir
    : undefined;
});

const serviceInstallCommand = Command.make("install", projectLocationFlags).pipe(
  Command.withDescription("Install and start the Seszat user background service."),
  Command.withHandler((flags) =>
    runServiceCommand(flags, () =>
      Effect.gen(function* () {
        const service = yield* BootService.BootService;
        const plan = yield* service.install;
        yield* Console.log(
          [
            "Installed and started the Seszat service.",
            `  Unit: ${plan.unitPath}`,
            `  Home: ${plan.baseDir}`,
            `  Logs: ${plan.logPath}`,
          ].join("\n"),
        );
      }),
    ),
  ),
);

const serviceRestartCommand = Command.make("restart", projectLocationFlags).pipe(
  Command.withDescription("Restart the Seszat user background service."),
  Command.withHandler((flags) =>
    runServiceCommand(flags, (baseDir) =>
      Effect.gen(function* () {
        const service = yield* BootService.BootService;
        const status = yield* service.status;
        const outcome = yield* service.restart;
        const otherBaseDir = yield* otherBaseDirOf(status, baseDir);
        yield* Console.log(
          outcome !== "skipped"
            ? `${outcome === "queued" ? "Queued a restart of" : "Restarted"} the Seszat service.`
            : otherBaseDir !== undefined
              ? `The Seszat service serves ${otherBaseDir}, so it was not restarted. Pass \`${baseDirOption(otherBaseDir)}\` to restart it.`
              : "No Seszat service is installed for this home.",
        );
      }),
    ),
  ),
);

const serviceUninstallCommand = Command.make("uninstall", projectLocationFlags).pipe(
  Command.withDescription("Stop and remove the Seszat user background service."),
  Command.withHandler((flags) =>
    runServiceCommand(flags, (baseDir) =>
      Effect.gen(function* () {
        const service = yield* BootService.BootService;
        const otherBaseDir = yield* service.status.pipe(
          Effect.flatMap((status) => otherBaseDirOf(status, baseDir)),
          Effect.orElseSucceed(() => undefined),
        );
        if (otherBaseDir !== undefined) {
          yield* Console.log(
            `The Seszat service serves ${otherBaseDir}, so it was not removed. Pass \`${baseDirOption(otherBaseDir)}\` to remove it.`,
          );
          return;
        }
        const removed = yield* service.uninstall;
        yield* Console.log(
          removed ? "Removed the Seszat service." : "Seszat service is not installed.",
        );
      }),
    ),
  ),
);

const serviceStatusCommand = Command.make("status", projectLocationFlags).pipe(
  Command.withDescription("Show whether the Seszat user background service is installed."),
  Command.withHandler((flags) =>
    runServiceCommand(flags, (baseDir) =>
      Effect.gen(function* () {
        const service = yield* BootService.BootService;
        const status = yield* service.status;
        yield* Console.log(formatServiceStatus(status, yield* otherBaseDirOf(status, baseDir)));
      }),
    ),
  ),
);

export const serviceCommand = Command.make("service").pipe(
  Command.withDescription("Manage the Seszat user background service."),
  Command.withSubcommands([
    serviceInstallCommand,
    serviceRestartCommand,
    serviceUninstallCommand,
    serviceStatusCommand,
  ]),
);
