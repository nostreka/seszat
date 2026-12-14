import { HostExtension, type HostLayers } from "./HostExtension.ts";
import { environmentCommand } from "./cli/environment.ts";
import { doctorCommand } from "./cli/doctor.ts";
import * as NodeRuntime from "@effect/platform-node/NodeRuntime";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as References from "effect/References";
import * as Runtime from "effect/Runtime";
import * as Layer from "effect/Layer";
import { FetchHttpClient } from "effect/http";
import { Command } from "effect/cli";
import * as CliError from "effect/cli/CliError";

import * as NetService from "@seszat/shared/Net";
import packageJson from "../package.json" with { type: "json" };
import { acpMcpBridgeCommand, acpMcpCallCommand } from "./cli/acpMcpBridge.ts";
import { authCommand } from "./cli/auth.ts";
import { browserCommand } from "./cli/browser.ts";
import { settingsSyncCommand } from "./cli/settingsSync.ts";
import { pairCommand } from "./cli/pair.ts";
import { extendConnectionAttemptTimeout, keepOutboundFetchOnHttp1 } from "./outboundHttp.ts";
import { sharedServerCommandFlags } from "./cli/config.ts";
import { maintenanceCommand } from "./cli/maintenance.ts";
import { speechWorkerCommand } from "./cli/speechWorker.ts";
import { policyCommand } from "./cli/policy.ts";
import { projectCommand } from "./cli/project.ts";
import { threadCommand } from "./cli/thread.ts";
import { workflowCommand } from "./cli/workflow.ts";
import { runDefaultServerCommand, serveCommand, startCommand } from "./cli/server.ts";
import { claudeHistoryCommand } from "./cli/claudeHistory.ts";
import { sshHelperCommand } from "./cli/sshHelper.ts";
import { serviceCommand } from "./cli/service.ts";
import { themeCommand } from "./cli/theme.ts";
import { traceCommand } from "./cli/trace.ts";

const layerCliRuntime = Layer.mergeAll(
  NodeServices.layer,
  NetService.layer,
  NodeCrypto.layer,
  FetchHttpClient.layer,
);

export const makeCli = () =>
  Command.make("seszat", { ...sharedServerCommandFlags }).pipe(
    Command.withDescription("Run the Seszat server."),
    Command.withHandler(runDefaultServerCommand),
    Command.withSubcommands([
      Command.make("help").pipe(
        Command.withDescription("Show command help."),
        Command.withHandler(() =>
          Effect.fail(new CliError.ShowHelp({ commandPath: ["seszat"], errors: [] })),
        ),
      ),
      acpMcpBridgeCommand,
      acpMcpCallCommand,
      startCommand,
      serveCommand,
      pairCommand,
      settingsSyncCommand,
      authCommand,
      environmentCommand,
      browserCommand,
      policyCommand,
      projectCommand,
      threadCommand,
      workflowCommand,
      maintenanceCommand,
      serviceCommand,
      speechWorkerCommand,
      claudeHistoryCommand,
      sshHelperCommand,

      themeCommand,
      traceCommand,
      doctorCommand,
    ]),
  );

export const cli = makeCli();

export function runCli(host?: HostLayers) {
  extendConnectionAttemptTimeout();
  keepOutboundFetchOnHttp1();
  Command.run(cli, { version: packageJson.version }).pipe(
    Effect.scoped,
    Effect.provideService(HostExtension, host),
    Effect.provide(layerCliRuntime),
    // runMain reports a fatal error with console.log, which corrupts `--json` output on stdout.
    Effect.tapCause((cause) =>
      Cause.hasInterruptsOnly(cause) || !Runtime.getErrorReported(Cause.squash(cause))
        ? Effect.void
        : Effect.logError(cause).pipe(Effect.provideService(References.LogToStderr, true)),
    ),
    NodeRuntime.runMain({ disableErrorReporting: true }),
  );
}
