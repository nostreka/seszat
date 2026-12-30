import { ManagedStorageSettings } from "@seszat/contracts";
import * as Console from "effect/Console";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { CliError, Command, Flag } from "effect/cli";

import * as ServerConfig from "../config.ts";
import type {
  MaintenanceSectionReport,
  MaintenanceServerState,
} from "../maintenance/MaintenanceContext.ts";
import type { SqliteMaintenanceReport } from "../maintenance/SqliteMaintenance.ts";
import type { WorkspaceMaintenanceReport } from "../maintenance/WorkspaceMaintenanceService.ts";
import type { NativeHistoryOutcome } from "../provider/NativeHistory/ProviderHistoryMaintenance.ts";
import { isProcessAlive, readPersistedServerRuntimeState } from "../serverRuntimeState.ts";
import { baseDirFlag, resolveServerConfig } from "./config.ts";

const encodeJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

/** Nobody waits on a connection here, so large folders are measured to the end. */
const PROPOSED_MEASURE_MS = 60 * 60_000;

const applyFlag = Flag.Boolean("apply").pipe(
  Flag.withDefault(false),
  Flag.withDescription("Apply eligible cleanup. Without this flag maintenance is read-only."),
);
const jsonFlag = Flag.Boolean("json").pipe(
  Flag.withDefault(false),
  Flag.withDescription("Print the complete maintenance report as JSON."),
);

const proposedFlag = Flag.String("managed-storage").pipe(
  Flag.optional,
  Flag.withDescription(
    'Only list what the server would remove from its own worktrees and scratch folders under these settings, without saving them, for example \'{"managedRetention":{"finishedHours":48,"discardLocalChanges":true,"scratchHours":48}}\'.',
  ),
);
const decodeProposed = Schema.decodeUnknownEffect(Schema.fromJsonString(ManagedStorageSettings), {
  // A misspelled setting must not produce a list for something else.
  onExcessProperty: "error",
});

const resolveServerState = Effect.fn("maintenance.resolveServerState")(function* (
  statePath: string,
) {
  const persisted = yield* readPersistedServerRuntimeState(statePath);
  if (Option.isSome(persisted) && isProcessAlive(persisted.value.pid)) {
    return {
      mode: "live",
      origin: persisted.value.origin,
      pid: persisted.value.pid,
    } satisfies MaintenanceServerState;
  }
  return { mode: "offline" } satisfies MaintenanceServerState;
});

const formatReport = (report: {
  readonly mode: MaintenanceServerState["mode"];
  readonly apply: boolean;
  readonly threads: MaintenanceSectionReport;
  readonly workspaces: WorkspaceMaintenanceReport;
  readonly history: NativeHistoryOutcome & {
    readonly status: MaintenanceSectionReport["status"];
    readonly summary: string;
  };
  readonly sqlite: MaintenanceSectionReport & {
    readonly databases: ReadonlyArray<SqliteMaintenanceReport & { readonly path: string }>;
  };
}) =>
  [
    `Seszat maintenance ${report.apply ? "apply" : "dry-run"} (${report.mode})`,
    `Threads: ${report.threads.summary}`,
    `Workspaces: ${report.workspaces.entries.length} inspected; ${report.workspaces.entries.filter((entry) => entry.status === "eligible").length} eligible; ${report.workspaces.entries.filter((entry) => entry.status === "removed").length} removed.`,
    ...report.workspaces.warnings.map((warning) => `Workspace warning: ${warning}`),
    `Native history: ${report.history.planned.length} planned; ${report.history.deleted.length} deleted; ${report.history.preserved.length} preserved; ${report.history.failures.length} failed; ${report.history.reportErrors.length} report errors.`,
    `SQLite: ${report.sqlite.summary}`,
  ].join("\n");

const formatBytes = (bytes: number) => `${(bytes / 1024 ** 3).toFixed(2)} GiB`;

const formatRemovals = (report: WorkspaceMaintenanceReport) => {
  const removals = report.entries
    .flatMap((entry) => (entry.removal ? [{ ...entry, removal: entry.removal }] : []))
    .sort((a, b) => (b.removal.bytes ?? 0) - (a.removal.bytes ?? 0));
  const total = removals.reduce((sum, { removal }) => sum + (removal.bytes ?? 0), 0);
  return [
    ...removals.map(({ path, removal, inactiveSince, reason }) =>
      [
        `${removal.bytesComplete ? "" : ">= "}${formatBytes(removal.bytes ?? 0)}`,
        removal.kind,
        path,
        `idle since ${inactiveSince ?? "unknown"}`,
        removal.threads
          .map(
            ({ threadId, title, ownerSubject }) =>
              `${title ?? "Untitled"} (${threadId}${ownerSubject === null ? "" : `, belongs to ${ownerSubject}`})`,
          )
          .join("; "),
        reason,
      ].join("\t"),
    ),
    ...report.warnings.map((warning) => `Warning: ${warning}`),
    `${String(removals.length)} removals, ${formatBytes(total)}. Nothing was changed.`,
  ].join("\n");
};

export const maintenanceCommand = Command.make("maintenance", {
  baseDir: baseDirFlag,
  apply: applyFlag,
  json: jsonFlag,
  managedStorage: proposedFlag,
}).pipe(
  Command.withDescription("Inspect or apply Seszat disk-retention maintenance."),
  Command.withHandler((flags) =>
    Effect.gen(function* () {
      if (flags.apply && Option.isSome(flags.managedStorage))
        return yield* new CliError.UserError({
          cause: "--managed-storage only lists removals and cannot be combined with --apply.",
        });
      const proposed = Option.isSome(flags.managedStorage)
        ? yield* decodeProposed(flags.managedStorage.value).pipe(
            Effect.mapError(
              (cause) =>
                new CliError.UserError({ cause: `Invalid --managed-storage: ${cause.message}` }),
            ),
          )
        : null;
      const config = yield* resolveServerConfig(
        {
          mode: Option.none(),
          port: Option.none(),
          host: Option.none(),
          baseDir: flags.baseDir,
          cwd: Option.none(),
          bootstrapFd: Option.none(),
          autoBootstrapProjectFromCwd: Option.none(),
          logWebSocketEvents: Option.none(),
          tailscaleServeEnabled: Option.none(),
          tailscaleServePort: Option.none(),
          lan: Option.none(),
        },
        Option.none(),
      );
      const [
        SqlClient,
        { SourceRecordingLive },
        ServerEnvironment,
        NodeSqliteClient,
        { ProviderHistoryMaintenanceLive },
        { reclaimSqliteSpace },
        {
          MAINTENANCE_PREVIEW_SOCKET_ENV,
          WorkspaceMaintenanceService,
          layer: workspaceMaintenanceLayer,
          make: makeWorkspaceMaintenance,
        },
        ProcessRunner,
        { ProviderHistoryMaintenance },
        GitVcsDriver,
      ] = yield* Effect.promise(() =>
        Promise.all([
          import("effect/sql/SqlClient"),
          import("../sourceRecording/runtimeLayer.ts"),
          import("../environment/ServerEnvironment.ts"),
          import("@seszat/shared/nodeSqliteClient"),
          import("../maintenance/ProviderHistoryRuntime.ts"),
          import("../maintenance/SqliteMaintenance.ts"),
          import("../maintenance/WorkspaceMaintenanceService.ts"),
          import("../processRunner.ts"),
          import("../provider/NativeHistory/ProviderHistoryMaintenance.ts"),
          import("../vcs/GitVcsDriver.ts"),
        ]),
      );
      const configLayer = ServerConfig.layer(config);
      const persistence = NodeSqliteClient.layer({
        filename: config.dbPath,
        readonly: !flags.apply,
      }).pipe(
        // Final source snapshots share the live server's database. Wait for short writes.
        Layer.tap(
          (context) => Context.get(context, SqlClient.SqlClient)`PRAGMA busy_timeout = 5000`,
        ),
      );
      const sources = SourceRecordingLive.pipe(
        Layer.provide(ServerEnvironment.layerIdentity),
        Layer.provide(Layer.merge(configLayer, persistence)),
      );
      const git = GitVcsDriver.layer.pipe(Layer.provide(configLayer));
      const workspace = workspaceMaintenanceLayer.pipe(
        Layer.provide(Layer.mergeAll(configLayer, persistence, git, sources)),
      );
      const history = ProviderHistoryMaintenanceLive.pipe(Layer.provide(configLayer));
      const maintenanceLayer = Layer.mergeAll(configLayer, workspace, history);
      if (proposed !== null) {
        const previewSocketPath = process.env[MAINTENANCE_PREVIEW_SOCKET_ENV] || undefined;
        const previewWorkspace = (
          previewSocketPath !== undefined
            ? Layer.effect(
                WorkspaceMaintenanceService,
                makeWorkspaceMaintenance({ previewSocketPath }),
              ).pipe(Layer.provide(ProcessRunner.layer))
            : workspaceMaintenanceLayer
        ).pipe(Layer.provide(Layer.mergeAll(configLayer, persistence, git, sources)));
        const report = yield* Effect.gen(function* () {
          return yield* (yield* WorkspaceMaintenanceService).run({
            apply: false,
            managedOnly: true,
            measureGenerated: true,
            measureMs: PROPOSED_MEASURE_MS,
            ...(proposed.managedRetention && { retention: proposed.managedRetention }),
            budgetGiB: proposed.managedBudgetGiB,
          });
        }).pipe(Effect.provide(previewWorkspace), Effect.scoped);
        yield* Console.log(flags.json ? encodeJson(report) : formatRemovals(report));
        return;
      }
      const server = yield* resolveServerState(config.serverRuntimeStatePath);

      const sections = yield* Effect.gen(function* () {
        const workspaces = yield* WorkspaceMaintenanceService;
        const nativeHistory = yield* ProviderHistoryMaintenance;
        const workspaceReport = yield* workspaces.run({ apply: flags.apply });
        const historyOutcome = yield* nativeHistory.sweepInactive({
          apply: flags.apply,
          baseDir: config.baseDir,
        });
        const historyReport = {
          ...historyOutcome,
          status:
            historyOutcome.failures.length > 0 || historyOutcome.reportErrors.length > 0
              ? "failed"
              : "completed",
          summary:
            historyOutcome.failures.length > 0 || historyOutcome.reportErrors.length > 0
              ? `${String(historyOutcome.failures.length)} native history operation(s) and ${String(historyOutcome.reportErrors.length)} report operation(s) failed.`
              : "Native provider history maintenance completed.",
        } as const;
        return {
          threads: {
            status: "delegated",
            summary:
              server.mode === "live"
                ? "Delegated to the running server's six-hour retention loop."
                : "Delegated to the server's six-hour retention loop when it next runs.",
          } satisfies MaintenanceSectionReport,
          workspaces: workspaceReport,
          history: historyReport,
        };
      }).pipe(Effect.provide(maintenanceLayer), Effect.scoped);
      const databasePaths = Array.from(new Set([config.dbPath, ...sections.history.databasePaths]));
      const databases = yield* Effect.forEach(databasePaths, (dbPath) =>
        Effect.promise(() =>
          reclaimSqliteSpace({
            dbPath,
            apply: flags.apply,
            server: dbPath === config.dbPath ? server : { mode: "offline" },
          }),
        ).pipe(Effect.map((result) => ({ path: dbPath, ...result }))),
      );
      const sqliteFailures = databases.filter((database) => database.status === "failed");
      const sqliteProtected = databases.filter((database) => database.status === "protected");
      const sqlite = {
        status:
          sqliteFailures.length > 0
            ? "failed"
            : sqliteProtected.length > 0
              ? "protected"
              : "completed",
        summary: `${String(databases.length)} database(s) inspected; ${String(sqliteProtected.length)} protected; ${String(sqliteFailures.length)} failed.`,
        databases,
      } satisfies MaintenanceSectionReport & {
        readonly databases: ReadonlyArray<SqliteMaintenanceReport & { readonly path: string }>;
      };
      const report = {
        mode: server.mode,
        apply: flags.apply,
        ...sections,
        sqlite,
      };

      yield* Console.log(flags.json ? encodeJson(report) : formatReport(report));
      if (
        report.workspaces.status === "failed" ||
        report.history.status === "failed" ||
        report.sqlite.status === "failed"
      ) {
        process.exitCode = 1;
      }
    }),
  ),
);
