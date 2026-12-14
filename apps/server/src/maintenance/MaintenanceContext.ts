import type { ServerDerivedPaths } from "../config.ts";

export type MaintenanceServerState =
  | { readonly mode: "live"; readonly origin: string; readonly pid: number }
  | { readonly mode: "offline" };

export interface MaintenanceExecutionContext {
  readonly apply: boolean;
  readonly baseDir: string;
  readonly paths: ServerDerivedPaths;
  readonly server: MaintenanceServerState;
}

export interface MaintenanceSectionReport {
  readonly status: "completed" | "delegated" | "protected" | "failed";
  readonly summary: string;
}
