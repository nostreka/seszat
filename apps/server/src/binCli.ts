import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeRuntime from "@effect/platform-node/NodeRuntime";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NetService from "@seszat/shared/Net";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as References from "effect/References";
import * as Runtime from "effect/Runtime";
import { Command } from "effect/cli";
import * as CliError from "effect/cli/CliError";
import * as FetchHttpClient from "effect/http/FetchHttpClient";

import packageJson from "../package.json" with { type: "json" };
import {
  HostExtension,
  HostDevLinks,
  HostPeerLinks,
  HostAttachmentKeeperReader,
  HostSettingsServiceReader,
  HostFileService,
  type HostLayers,
} from "./HostExtension.ts";
import type { acpMcpBridgeCommand, acpMcpCallCommand } from "./cli/acpMcpBridge.ts";
import type { authCommand } from "./cli/auth.ts";
import type { browserCommand } from "./cli/browser.ts";
import type { claudeHistoryCommand } from "./cli/claudeHistory.ts";
import type { doctorCommand } from "./cli/doctor.ts";
import type { environmentCommand } from "./cli/environment.ts";
import type { maintenanceCommand } from "./cli/maintenance.ts";
import type { pairCommand } from "./cli/pair.ts";
import type { policyCommand } from "./cli/policy.ts";
import type { projectCommand } from "./cli/project.ts";
import type { serveCommand, startCommand } from "./cli/serverCommand.ts";
import { sharedServerCommandFlags } from "./cli/serverFlags.ts";
import type { serviceCommand } from "./cli/service.ts";
import type { settingsSyncCommand } from "./cli/settingsSync.ts";
import type { speechWorkerCommand } from "./cli/speechWorker.ts";
import type { sshHelperCommand } from "./cli/sshHelper.ts";
import type { themeCommand } from "./cli/theme.ts";
import type { threadCommand } from "./cli/thread.ts";
import type { traceCommand } from "./cli/trace.ts";
import type { workflowCommand } from "./cli/workflow.ts";
import { extendConnectionAttemptTimeout, keepOutboundFetchOnHttp1 } from "./outboundHttp.ts";

const layerCliRuntime = Layer.mergeAll(
  NodeServices.layer,
  NodeCrypto.layer,
  NetService.layer,
  FetchHttpClient.layer,
);

const helpCommand = Command.make("help").pipe(
  Command.withDescription("Show command help."),
  Command.withHandler(() =>
    Effect.fail(new CliError.ShowHelp({ commandPath: ["seszat"], errors: [] })),
  ),
);

function makeSubcommandStub(
  name: string,
  description?: string,
  shortDescription?: string,
  unlisted?: boolean,
) {
  const base = Command.make(name);
  const described =
    description === undefined ? base : base.pipe(Command.withDescription(description));
  const withShort =
    shortDescription === undefined
      ? described
      : described.pipe(Command.withShortDescription(shortDescription));
  return unlisted ? withShort.pipe(Command.unlisted) : withShort;
}

type LoadedCliSubcommand =
  | typeof helpCommand
  | typeof acpMcpBridgeCommand
  | typeof acpMcpCallCommand
  | typeof startCommand
  | typeof serveCommand
  | typeof pairCommand
  | typeof settingsSyncCommand
  | typeof authCommand
  | typeof environmentCommand
  | typeof browserCommand
  | typeof policyCommand
  | typeof projectCommand
  | typeof threadCommand
  | typeof workflowCommand
  | typeof maintenanceCommand
  | typeof serviceCommand
  | typeof speechWorkerCommand
  | typeof claudeHistoryCommand
  | typeof sshHelperCommand
  | typeof themeCommand
  | typeof traceCommand
  | typeof doctorCommand;

type CliSubcommand = LoadedCliSubcommand | ReturnType<typeof makeSubcommandStub>;

interface LazySubcommandDescriptor {
  readonly name: string;
  readonly description?: string;
  readonly shortDescription?: string;
  readonly unlisted?: boolean;
  readonly load: () => Promise<LoadedCliSubcommand>;
}

const subcommandEntries: ReadonlyArray<CliSubcommand | LazySubcommandDescriptor> = [
  helpCommand,
  {
    name: "acp-mcp-bridge",
    description: "Bridge Seszat's MCP endpoint to stdio for ACP agents.",
    unlisted: true,
    load: () => import("./cli/acpMcpBridge.ts").then((m) => m.acpMcpBridgeCommand),
  },
  {
    name: "acp-mcp-call",
    description: "Call one Seszat MCP tool from an ACP agent terminal.",
    unlisted: true,
    load: () => import("./cli/acpMcpBridge.ts").then((m) => m.acpMcpCallCommand),
  },
  {
    name: "start",
    description: "Run the Seszat server.",
    load: () => import("./cli/serverCommand.ts").then((m) => m.startCommand),
  },
  {
    name: "serve",
    description: "Run the Seszat server for direct client connections.",
    load: () => import("./cli/serverCommand.ts").then((m) => m.serveCommand),
  },
  {
    name: "pair",
    description: "Mint a pairing token for a running Seszat server and print it as a QR code.",
    load: () => import("./cli/pair.ts").then((m) => m.pairCommand),
  },
  {
    name: "settings-sync",
    description: "Connect this installation to the shared preferences service.",
    load: () => import("./cli/settingsSync.ts").then((m) => m.settingsSyncCommand),
  },
  {
    name: "auth",
    description: "Manage the local auth control plane for headless deployments.",
    load: () => import("./cli/auth.ts").then((m) => m.authCommand),
  },
  {
    name: "environment",
    description:
      "Name this environment, or link other Seszat environments so agents here can work there.",
    load: () => import("./cli/environment.ts").then((m) => m.environmentCommand),
  },
  {
    name: "browser",
    description: "Open pages in Seszat's browser and set it up on this host.",
    load: () => import("./cli/browser.ts").then((m) => m.browserCommand),
  },
  {
    name: "policy",
    description: "Inspect the administrator's managed policy.",
    load: () => import("./cli/policy.ts").then((m) => m.policyCommand),
  },
  {
    name: "project",
    description: "Manage projects.",
    load: () => import("./cli/project.ts").then((m) => m.projectCommand),
  },
  {
    name: "thread",
    description: "Start, message, and read threads on the running server.",
    load: () => import("./cli/thread.ts").then((m) => m.threadCommand),
  },
  {
    name: "workflow",
    description: "Start, inspect and steer durable workflow runs on the running server.",
    load: () => import("./cli/workflow.ts").then((m) => m.workflowCommand),
  },
  {
    name: "maintenance",
    description: "Inspect or apply Seszat disk-retention maintenance.",
    load: () => import("./cli/maintenance.ts").then((m) => m.maintenanceCommand),
  },
  {
    name: "service",
    description: "Manage the Seszat user background service.",
    load: () => import("./cli/service.ts").then((m) => m.serviceCommand),
  },
  {
    name: "__speech-worker",
    unlisted: true,
    load: () => import("./cli/speechWorker.ts").then((m) => m.speechWorkerCommand),
  },
  {
    name: "__claude-history",
    unlisted: true,
    load: () => import("./cli/claudeHistory.ts").then((m) => m.claudeHistoryCommand),
  },
  {
    name: "__ssh-helper",
    unlisted: true,
    load: () => import("./cli/sshHelper.ts").then((m) => m.sshHelperCommand),
  },
  {
    name: "theme",
    description: "Inspect and set environment-wide theme defaults.",
    load: () => import("./cli/theme.ts").then((m) => m.themeCommand),
  },
  {
    name: "trace",
    description: "Inspect the local server trace file.",
    load: () => import("./cli/trace.ts").then((m) => m.traceCommand),
  },
  {
    name: "doctor",
    description:
      "Inspect this Seszat data directory and repair it. Pauses and restarts the background service as needed.",
    load: () => import("./cli/doctor.ts").then((m) => m.doctorCommand),
  },
];

function isLazyDescriptor(
  entry: CliSubcommand | LazySubcommandDescriptor,
): entry is LazySubcommandDescriptor {
  return "load" in entry;
}

// Loading a subcommand whose name only appears as a flag value costs one module; missing one breaks it.
function subcommandsToLoad(args: ReadonlyArray<string>): "all" | ReadonlySet<string> {
  // The wizard and shell completions walk the whole command tree.
  return args.some((arg) => /^--(?:completions|wizard|no-wizard)(?:=|$)/.test(arg))
    ? "all"
    : new Set(args);
}

async function buildCli({ args }: { readonly args?: ReadonlyArray<string> } = {}) {
  const selection = args === undefined ? "all" : subcommandsToLoad(args);

  const subcommands: ReadonlyArray<CliSubcommand> = await Promise.all(
    subcommandEntries.map((entry) => {
      if (!isLazyDescriptor(entry)) return entry;
      if (selection === "all" || selection.has(entry.name)) {
        return entry.load();
      }
      return makeSubcommandStub(
        entry.name,
        entry.description,
        entry.shortDescription,
        entry.unlisted,
      );
    }),
  );

  return Command.make("seszat", { ...sharedServerCommandFlags }).pipe(
    Command.withDescription("Run the Seszat server."),
    Command.withHandler((flags) =>
      Effect.promise(() => import("./cli/serverCommand.ts")).pipe(
        Effect.flatMap(({ runDefaultServerCommand }) => runDefaultServerCommand(flags)),
      ),
    ),
    Command.withSubcommands(subcommands),
  );
}

export const makeCli = (options?: { readonly args?: ReadonlyArray<string> }) =>
  Effect.promise(() => buildCli(options));

export const runCliWith = (args: ReadonlyArray<string>, options?: { readonly version?: string }) =>
  makeCli({ args }).pipe(
    Effect.flatMap((command) =>
      Command.runWith(command, { version: options?.version ?? packageJson.version })(args),
    ),
  );

export function runCli(host?: HostLayers) {
  extendConnectionAttemptTimeout();
  keepOutboundFetchOnHttp1();
  const args = process.argv.slice(2);
  makeCli({ args }).pipe(
    Effect.flatMap((command) => Command.run(command, { version: packageJson.version })),
    Effect.scoped,
    Effect.provideService(HostExtension, host),
    Effect.provideService(HostFileService, host?.fileService),
    Effect.provideService(HostPeerLinks, host?.peerLinks ?? (() => [])),
    Effect.provideService(HostDevLinks, host?.devLinks),
    Effect.provideService(HostSettingsServiceReader, host?.settingsService ?? (() => undefined)),
    Effect.provideService(HostAttachmentKeeperReader, host?.attachmentKeeper ?? (() => undefined)),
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
