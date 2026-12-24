import {
  isRuntimeModeAbove,
  GuidanceError,
  managedRuntimeModeCeilingMessage,
  ModelSelection,
  OrchestrationV2AppThread,
  ProjectId,
  ProviderInstanceId,
  RuntimeMode,
  ThreadId,
} from "@seszat/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Record from "effect/Record";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";

import { TEMP_DIRECTORY_VARIABLES } from "@seszat/shared/AgentScope";
import * as ServerConfig from "../config.ts";
import { ServerEnvironmentIdentity } from "../environment/ServerEnvironment.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as ProviderAdapter from "@seszat/provider-core/server/ProviderAdapter";
import * as ServerSettings from "../serverSettings.ts";
import * as AgentSourceControlEnvironment from "../sourceControl/AgentSourceControlEnvironment.ts";
import * as ManagedPnpmStore from "../workspace/ManagedPnpmStore.ts";
import { ensureThreadTempDir, threadTempKey } from "../workspace/threadTempDir.ts";
import * as WorkspaceFolders from "../workspace/WorkspaceFolders.ts";
import * as ApplicationAgents from "./ApplicationAgents.ts";
import * as OwnerInstructions from "./OwnerInstructions.ts";
import * as OwnerUsers from "./OwnerUsers.ts";
import * as LocalGuidance from "./LocalGuidance.ts";

export class RuntimePolicyResolveError extends Schema.TaggedError<RuntimePolicyResolveError>()(
  "RuntimePolicyResolveError",
  {
    projectId: Schema.NullOr(ProjectId),
    providerInstanceId: ProviderInstanceId,
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return `This conversation has no recorded working directory. Choose a working location before starting another turn.`;
  }
}

/**
 * A turn would start in a mode above the policy's ceiling. The orchestrator refuses those when
 * they are dispatched; this catches the ones it never saw, such as a run resumed after a restart
 * on a thread whose mode predates the policy.
 */
export class RuntimePolicyAboveCeilingError extends Schema.TaggedError<RuntimePolicyAboveCeilingError>()(
  "RuntimePolicyAboveCeilingError",
  {
    threadId: ThreadId,
    runtimeMode: RuntimeMode,
    maxRuntimeMode: RuntimeMode,
    organization: Schema.String,
  },
) {
  override get message(): string {
    return `${managedRuntimeModeCeilingMessage(this.organization, this.maxRuntimeMode)} Switch this thread's mode to continue.`;
  }
}

export const isRuntimePolicyAboveCeilingError = Schema.is(RuntimePolicyAboveCeilingError);

export const RuntimePolicyV2Error = Schema.Union([
  RuntimePolicyResolveError,
  RuntimePolicyAboveCeilingError,
  OwnerInstructions.OwnerInstructionsReadError,
  GuidanceError,
]);
export type RuntimePolicyV2Error = typeof RuntimePolicyV2Error.Type;

export const RuntimePolicyV2Override = Schema.Struct({
  cwd: Schema.optional(Schema.String),
  approvalPolicy: Schema.optional(Schema.Unknown),
  sandboxPolicy: Schema.optional(Schema.Unknown),
  reasoningEffort: Schema.optional(Schema.String),
});
export type RuntimePolicyV2Override = typeof RuntimePolicyV2Override.Type;

export interface RuntimePolicyV2Shape {
  readonly resolve: (input: {
    readonly thread: OrchestrationV2AppThread;
    readonly modelSelection: ModelSelection;
    readonly ownerGuidance?: boolean | undefined;
    readonly ownerHasLibrary?: boolean;
    readonly suppressOwnerInstructions?: boolean | undefined;
    readonly allowLegacyLocalGuidance?: boolean | undefined;
    readonly includeWorkspace?: boolean;
    /** False for a caller that starts no agent, so reading a thread creates nothing. */
    readonly includeTempDir?: boolean;
  }) => Effect.Effect<ProviderAdapter.ProviderAdapterRuntimePolicy, RuntimePolicyV2Error>;
}

export class RuntimePolicyV2 extends Context.Service<RuntimePolicyV2, RuntimePolicyV2Shape>()(
  "@seszat/server/orchestration-v2/RuntimePolicy/RuntimePolicyV2",
) {}

export function providerRuntimeMode(
  runtimeMode: RuntimeMode,
  supportedRuntimeModes: ReadonlyArray<RuntimeMode> | undefined,
): RuntimeMode {
  return supportedRuntimeModes === undefined ||
    supportedRuntimeModes.length === 0 ||
    supportedRuntimeModes.includes(runtimeMode)
    ? runtimeMode
    : "approval-required";
}

const refuseAboveCeiling = (
  managedPolicy: ServerSettings.ServerSettingsService["Service"]["managedPolicy"],
  thread: OrchestrationV2AppThread,
) => {
  const maxRuntimeMode = managedPolicy?.limits?.maxRuntimeMode;
  return managedPolicy !== undefined &&
    maxRuntimeMode !== undefined &&
    isRuntimeModeAbove(thread.runtimeMode, maxRuntimeMode)
    ? Effect.fail(
        new RuntimePolicyAboveCeilingError({
          threadId: thread.id,
          runtimeMode: thread.runtimeMode,
          maxRuntimeMode,
          organization: managedPolicy.organization,
        }),
      )
    : Effect.void;
};

/** Lays the policy's ceiling over another runtime policy, as `layer` does. */
export const layerEnforcingCeiling: Layer.Layer<
  RuntimePolicyV2,
  never,
  RuntimePolicyV2 | ServerSettings.ServerSettingsService
> = Layer.effect(
  RuntimePolicyV2,
  Effect.gen(function* () {
    const base = yield* RuntimePolicyV2;
    const { managedPolicy } = yield* ServerSettings.ServerSettingsService;
    return RuntimePolicyV2.of({
      resolve: Effect.fn("RuntimePolicyV2.resolveWithinCeiling")(function* (input) {
        yield* refuseAboveCeiling(managedPolicy, input.thread);
        return yield* base.resolve(input);
      }),
    });
  }),
);

export const layer: Layer.Layer<
  RuntimePolicyV2,
  never,
  | ServerEnvironmentIdentity
  | OwnerInstructions.OwnerInstructions
  | SqlClient.SqlClient
  | ProviderInstanceRegistry.ProviderInstanceRegistry
  | ServerSettings.ServerSettingsService
  | WorkspaceFolders.WorkspaceFolders
  | AgentSourceControlEnvironment.AgentSourceControlEnvironment
  | ManagedPnpmStore.ManagedPnpmStore
  | ServerConfig.ServerConfig
  | FileSystem.FileSystem
  | Path.Path
> = Layer.effect(
  RuntimePolicyV2,
  Effect.gen(function* () {
    const environmentId = yield* (yield* ServerEnvironmentIdentity).getEnvironmentId;
    const agentEnvironment = yield* AgentSourceControlEnvironment.AgentSourceControlEnvironment;
    const pnpmStore = yield* ManagedPnpmStore.ManagedPnpmStore;
    const workspaceFolders = yield* WorkspaceFolders.WorkspaceFolders;
    const providerInstances = yield* ProviderInstanceRegistry.ProviderInstanceRegistry;
    const applications = yield* Effect.serviceOption(ApplicationAgents.ApplicationAgents);
    const ownerInstructions = yield* OwnerInstructions.OwnerInstructions;
    const sql = yield* SqlClient.SqlClient;
    // The same ceiling the orchestrator enforces, fixed for the server's life.
    const serverSettings = yield* ServerSettings.ServerSettingsService;
    const { managedPolicy } = serverSettings;
    const { baseDir } = yield* ServerConfig.ServerConfig;
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const ownerUsers = yield* Effect.serviceOption(OwnerUsers.OwnerUsers);
    /** Undefined when it can't be created: the agent then uses its user's own temp folder. */
    const threadTempDir = Effect.fn("RuntimePolicyV2.threadTempDir")(
      function* (thread: OrchestrationV2AppThread) {
        const owner =
          Option.isNone(ownerUsers) || !ownerUsers.value.configured
            ? undefined
            : yield* ownerUsers.value.forOwner(thread.ownerSubject);
        if (Option.isNone(ownerUsers) || owner === undefined) {
          return yield* ensureThreadTempDir(baseDir, thread.id).pipe(
            Effect.provideService(FileSystem.FileSystem, fileSystem),
            Effect.provideService(Path.Path, path),
          );
        }
        const root = OwnerUsers.ownerTempRoot(owner);
        const directory = `${root}/${threadTempKey(thread.id)}`;
        yield* ownerUsers.value.ensurePrivateFolder(owner, root, directory);
        return directory;
      },
      Effect.catch((cause) =>
        Effect.logWarning("Could not create the thread's temporary directory.", { cause }).pipe(
          Effect.as(undefined),
        ),
      ),
    );
    const maxRuntimeMode = managedPolicy?.limits?.maxRuntimeMode;
    return RuntimePolicyV2.of({
      resolve: Effect.fn("RuntimePolicyV2.resolve")(function* (input) {
        yield* refuseAboveCeiling(managedPolicy, input.thread);
        const instance = yield* providerInstances.getInstance(input.modelSelection.instanceId);
        const provider = instance === undefined ? undefined : yield* instance.snapshot.getSnapshot;
        const cwd = input.thread.workspaceRoot;
        if (cwd === null) {
          return yield* new RuntimePolicyResolveError({
            projectId: input.thread.projectId,
            providerInstanceId: input.modelSelection.instanceId,
          });
        }
        if (input.thread.applicationAgent) {
          return ProviderAdapter.ProviderAdapterRuntimePolicy.make({
            runtimeMode: "approval-required",
            interactionMode: "default",
            cwd,
            ...(maxRuntimeMode === undefined ? {} : { maxRuntimeMode }),
          });
        }
        const policy = {
          runtimeMode: providerRuntimeMode(
            input.thread.runtimeMode,
            provider?.supportedRuntimeModes,
          ),
          interactionMode: input.thread.interactionMode,
          cwd,
          ...(maxRuntimeMode === undefined ? {} : { maxRuntimeMode }),
        };
        if (input.includeWorkspace === false)
          return ProviderAdapter.ProviderAdapterRuntimePolicy.make(policy);
        // The turn can still run in its own cwd, as a single-folder thread does.
        const workspace = yield* workspaceFolders
          .forThread({
            projectId: input.thread.projectId,
            worktreePath: input.thread.worktreePath,
            workspaceRoot: cwd,
          })
          .pipe(
            Effect.catch((cause) =>
              Effect.logWarning("Could not resolve the thread's tracked folders.", cause).pipe(
                Effect.as(undefined),
              ),
            ),
          );
        // Registrations can change during the lifetime of the server.
        const ownerHasLibrary =
          input.ownerHasLibrary ??
          (Option.isSome(applications) &&
            applications.value.hasOwnerLibrary(input.thread.ownerSubject ?? null));
        const owner =
          ownerHasLibrary || input.suppressOwnerInstructions
            ? undefined
            : yield* ownerInstructions.forOwner(input.thread.ownerSubject);
        const localGuidance =
          !ownerHasLibrary &&
          input.allowLegacyLocalGuidance !== false &&
          input.ownerGuidance &&
          LocalGuidance.privateThread(input.thread, environmentId) &&
          provider !== undefined &&
          LocalGuidance.supported(provider)
            ? yield* LocalGuidance.forTurn(
                sql,
                input.thread.ownerSubject ?? null,
                input.modelSelection.instanceId,
                provider.driver,
              )
            : undefined;
        const instanceVariables = yield* serverSettings.getSettings.pipe(
          Effect.map((settings) =>
            (settings.providerInstances[input.modelSelection.instanceId]?.environment ?? []).map(
              (variable) => variable.name,
            ),
          ),
          Effect.orElseSucceed((): ReadonlyArray<string> => []),
        );
        // A GitHub token set on the provider instance itself names who that agent is.
        const instanceSetsToken = instanceVariables.some(
          (name) => name === "GH_TOKEN" || name === "GITHUB_TOKEN",
        );
        const store = instanceVariables.some(ManagedPnpmStore.isPnpmStoreVariable)
          ? {}
          : yield* pnpmStore.forThread({ thread: input.thread, cwd });
        const environment = {
          ...Record.map(store, (value) => Redacted.make(value)),
          ...(instanceSetsToken ? {} : yield* agentEnvironment.forCheckout(cwd)),
        };
        // A temp folder set on the instance itself is the person's own choice.
        const tempDir =
          input.includeTempDir === false ||
          TEMP_DIRECTORY_VARIABLES.some((name) => instanceVariables.includes(name))
            ? undefined
            : yield* threadTempDir(input.thread);
        return ProviderAdapter.ProviderAdapterRuntimePolicy.make({
          ...policy,
          ...(workspace === undefined || workspace.folders.length === 0 ? {} : { workspace }),
          ...(owner === undefined ? {} : { ownerInstructions: owner }),
          ...(localGuidance === undefined ? {} : { localGuidance }),
          ...(Object.keys(environment).length === 0 ? {} : { environment }),
          ...(tempDir === undefined ? {} : { tempDir }),
        });
      }),
    });
  }),
);

export function layerWithOverride(
  override: RuntimePolicyV2Override,
): Layer.Layer<RuntimePolicyV2, never, RuntimePolicyV2> {
  return Layer.effect(
    RuntimePolicyV2,
    Effect.gen(function* () {
      const base = yield* RuntimePolicyV2;
      return {
        resolve: (input) =>
          base
            .resolve({
              ...input,
              thread: {
                ...input.thread,
                workspaceRoot: override.cwd ?? input.thread.workspaceRoot,
              },
            })
            .pipe(
              Effect.map((policy) =>
                ProviderAdapter.ProviderAdapterRuntimePolicy.make({
                  ...policy,
                  ...(override.cwd === undefined ? {} : { cwd: override.cwd }),
                  ...(override.approvalPolicy === undefined
                    ? {}
                    : { approvalPolicy: override.approvalPolicy }),
                  ...(override.sandboxPolicy === undefined
                    ? {}
                    : { sandboxPolicy: override.sandboxPolicy }),
                  ...(override.reasoningEffort === undefined
                    ? {}
                    : { reasoningEffort: override.reasoningEffort }),
                }),
              ),
            ),
      } satisfies RuntimePolicyV2Shape;
    }),
  );
}
