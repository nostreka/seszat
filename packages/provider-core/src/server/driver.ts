// Context tags are runtime singletons; drivers need multiple instances.
import type {
  ModelSelection,
  TextGenerationError,
  ProviderConsumeResetCreditOutcome,
  AcpRegistryListSessionsResult,
  AcpRegistryListProvidersResult,
  AcpRegistryOperationError,
  AcpRegistrySetProviderInput,
  ProviderDriverKind,
  ResolvedProviderInstanceEnvironment,
  ProviderInstanceId,
  ProviderRuntimeModeLimit,
  ServerProvider,
  ServerProviderWorkspaceSnapshot,
  UsageTokenTotals,
} from "@seszat/contracts";
import type * as Effect from "effect/Effect";
import type * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import type * as Stream from "effect/Stream";

import type * as ProviderAdapter from "./ProviderAdapter.ts";
import type { ProviderAuthController } from "./auth.ts";
import type { ProviderDriverError } from "./errors.ts";
import type { ManagedServerProvider } from "./snapshot.ts";
import type { ProviderTextGeneration } from "./textGeneration.ts";
import type { ProviderUsageReader } from "./usage.ts";

export interface ProviderDriverMetadata {
  readonly displayName: string;
  /** Unlabeled snapshots leave displayName out instead of reporting this one. */
  readonly snapshotOmitsDisplayName?: boolean;
  /** Defaults to true; false rejects multiple instances of a global resource. */
  readonly supportsMultipleInstances?: boolean;
  readonly hasDefaultInstance?: boolean;
}

export type ProviderWorkspaceSnapshot = ServerProvider &
  Pick<ServerProviderWorkspaceSnapshot, "slashCommandsPending" | "optionDescriptors"> & {
    /** Set only when the directory's catalog differs from the machine snapshot's. */
    readonly workspaceModels?: ServerProviderWorkspaceSnapshot["models"];
    /** The directory's catalog could not be read, so keep the models found before. */
    readonly workspaceModelsPending?: boolean;
  };

/** What the operator may read for a thread, like the thread's agent without prompting. */
export interface ThreadReadScope {
  /** `host` reads any host file; `workspace` only the thread's folders. */
  readonly roots: "host" | "workspace";
  /** The agent's own read rules. The operator refuses an absolute path they refuse. */
  readonly refused?: {
    /** Identifies the rules, so a read refuses when they change during it. */
    readonly rules: ReadonlyArray<string>;
    readonly matches: (absolutePath: string) => boolean;
  };
}

export interface EphemeralAnswer {
  readonly text: string;
  /** Absent when the provider did not report it. */
  readonly usage?: UsageTokenTotals | undefined;
}

export interface ProviderInstance {
  readonly instanceId: ProviderInstanceId;
  readonly driverKind: ProviderDriverKind;
  readonly continuationIdentity: ProviderContinuationIdentity;
  readonly displayName: string | undefined;
  readonly accentColor?: string | undefined;
  readonly enabled: boolean;
  readonly snapshot: ManagedServerProvider;
  /** Reads the operator can perform without prompting, using this instance's effective policy. */
  readonly threadReadScope?: (
    policy: ProviderAdapter.ProviderAdapterRuntimePolicy,
  ) => Effect.Effect<ThreadReadScope | undefined>;
  readonly snapshotForCwd?: (
    cwd: string,
  ) => Effect.Effect<ProviderWorkspaceSnapshot, ProviderDriverError>;
  /**
   * Modes this instance offers that cannot run in `cwd`. Must stay cheap: clients ask whenever a
   * mode picker opens, so read configuration and never start the provider.
   */
  readonly runtimeModeLimitsForCwd?: (
    cwd: string,
  ) => Effect.Effect<ReadonlyArray<ProviderRuntimeModeLimit>>;
  /**
   * Cwds whose workspace skills or models may have changed. The registry rescans only cwds already
   * requested. The stream must end when the instance is torn down.
   */
  readonly workspaceRescans?: Stream.Stream<string>;
  readonly refreshModels?: () => Effect.Effect<void, ProviderDriverError>;
  readonly invalidateCaches?: Effect.Effect<void>;
  /** Stops idle processes Seszat keeps running from the binary an update is about to replace. */
  readonly beforeUpdate?: Effect.Effect<void>;
  /** Moves a long-lived service onto a newly updated binary before its version is read back. */
  readonly afterUpdate?: Effect.Effect<void, ProviderDriverError>;
  readonly consumeResetCredit?: (
    creditId: string | undefined,
  ) => Effect.Effect<ProviderConsumeResetCreditOutcome, ProviderDriverError>;
  readonly orchestrationAdapter: ProviderAdapter.ProviderAdapter["Service"];
  readonly textGeneration: ProviderTextGeneration;
  /** Opt in only with tools, ambient context and session persistence disabled. */
  readonly generateEphemeral?: (
    modelSelection: ModelSelection,
    prompt: string,
    cwd: string,
  ) => Effect.Effect<EphemeralAnswer, TextGenerationError>;
  /** Its text generation can investigate a checkout read-only, which review guides need. */
  readonly investigatesCheckout?: boolean;
  readonly auth?: ProviderAuthController;
  /** When the login's allowance is narrower than the session credential binding. */
  readonly usageLimitKey?: string;
  readonly acpSessionManagement?: {
    readonly listSessions: (input: {
      readonly cwd: string;
      readonly cursor?: string;
    }) => Effect.Effect<AcpRegistryListSessionsResult, AcpRegistryOperationError>;
    readonly logout: (cwd: string) => Effect.Effect<void, AcpRegistryOperationError>;
    readonly deleteSession: (input: {
      readonly cwd: string;
      readonly sessionId: string;
    }) => Effect.Effect<void, AcpRegistryOperationError>;
    readonly listProviders: (
      cwd: string,
    ) => Effect.Effect<AcpRegistryListProvidersResult, AcpRegistryOperationError>;
    readonly setProvider: (
      input: Omit<AcpRegistrySetProviderInput, "instanceId" | "projectId"> & {
        readonly cwd: string;
      },
    ) => Effect.Effect<void, AcpRegistryOperationError>;
    readonly disableProvider: (input: {
      readonly cwd: string;
      readonly providerId: string;
    }) => Effect.Effect<void, AcpRegistryOperationError>;
  };
}

export interface ProviderContinuationIdentity {
  readonly driverKind: ProviderDriverKind;
  readonly continuationKey: string;
}

export function defaultProviderContinuationIdentity(input: {
  readonly driverKind: ProviderDriverKind;
  readonly instanceId: ProviderInstanceId;
}): ProviderContinuationIdentity {
  return {
    driverKind: input.driverKind,
    continuationKey: `${input.driverKind}:instance:${input.instanceId}`,
  };
}

export interface ProviderDriverCreateInput<Config> {
  readonly applicationOnly?: boolean | undefined;
  readonly instanceId: ProviderInstanceId;
  readonly displayName: string | undefined;
  readonly accentColor?: string | undefined;
  readonly environment: ResolvedProviderInstanceEnvironment;
  readonly enabled: boolean;
  /**
   * Whether the user lets Seszat read this provider's usage files and sign-in. Absent means not
   * allowed. Read it on each probe: it changes without recreating the instance.
   */
  readonly usageAccess?: Effect.Effect<boolean>;
  readonly config: Config;
}

/** create calls with different instanceId/config must share no mutable state. */
export interface ProviderDriver<Config, R = never, UsageR = never> {
  readonly driverKind: ProviderDriverKind;
  readonly metadata: ProviderDriverMetadata;
  // Codec keeps DecodingServices = never; Schema would widen it through AnyProviderDriver.
  readonly configSchema: Schema.Codec<Config, unknown>;
  readonly defaultConfig: () => Config;
  /** Failures become unavailable snapshots; never throw defects. */
  readonly create: (
    input: ProviderDriverCreateInput<Config>,
  ) => Effect.Effect<ProviderInstance, ProviderDriverError, R | Scope.Scope>;
  readonly usage?: ProviderUsageReader<Config, UsageR>;
}

export type AnyProviderDriver<R = never, UsageR = unknown> = ProviderDriver<any, R, UsageR>;

export type ProviderUsageReaderEnv<Driver> =
  Driver extends ProviderDriver<any, any, infer UsageR> ? UsageR : never;
