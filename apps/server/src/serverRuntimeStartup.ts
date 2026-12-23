import { SourceRecordingService } from "./sourceRecording/SourceRecordingService.ts";
import { ModelRoutingService } from "./orchestration-v2/ModelRoutingService.ts";
import {
  CommandId,
  DEFAULT_AUTOMATIC_GIT_FETCH_INTERVAL,
  DEFAULT_MODEL,
  DEFAULT_PROVIDER_INTERACTION_MODE,
  DEFAULT_SERVER_SETTINGS,
  type ModelSelection,
  type Project,
  ProjectId,
  ProviderInstanceId,
  ThreadId,
} from "@seszat/contracts";
import { resolveProjectSettings } from "@seszat/shared/projectSettings";
import * as Cause from "effect/Cause";
import * as Console from "effect/Console";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import * as BackgroundPolicy from "./background/BackgroundPolicy.ts";
import * as ServerConfig from "./config.ts";
import * as DeviceService from "./device/DeviceService.ts";
import { flushCompileCache } from "./compileCache.ts";
import * as Keybindings from "./keybindings.ts";
import * as EffectWorker from "./orchestration-v2/EffectWorker.ts";
import * as Orchestrator from "./orchestration-v2/Orchestrator.ts";
import * as ProviderRuntimeRecovery from "./orchestration-v2/ProviderRuntimeRecoveryService.ts";
import * as ProviderSessionManager from "./orchestration-v2/ProviderSessionManager.ts";
import * as ThreadLaunch from "./orchestration-v2/ThreadLaunchService.ts";
import * as ThreadRetention from "./orchestration-v2/ThreadRetentionService.ts";
import * as ProjectService from "./project/ProjectService.ts";
import * as GitVcsDriver from "./vcs/GitVcsDriver.ts";
import * as GitWorkflowService from "./git/GitWorkflowService.ts";
import { VcsAutomaticFetchInterval } from "./vcs/VcsAutomaticFetchInterval.ts";
import { remoteRefreshFailureDelay } from "./vcs/VcsStatusBroadcaster.ts";
import * as ProjectionStore from "./orchestration-v2/ProjectionStore.ts";
import * as ProjectStore from "./orchestration-v2/ProjectStore.ts";
import * as ServerLifecycleEvents from "./serverLifecycleEvents.ts";
import * as ServerSettings from "./serverSettings.ts";
import { forkParked, forkParkedFiber } from "./serverActivation.ts";
import * as ServerEnvironment from "./environment/ServerEnvironment.ts";
import { headlessServeOutput } from "./startupAccess.ts";

export class ServerRuntimeStartupError extends Schema.TaggedError<ServerRuntimeStartupError>()(
  "ServerRuntimeStartupError",
  {
    mode: ServerConfig.RuntimeMode,
    host: Schema.NullOr(Schema.String),
    port: Schema.Number,
    cause: Schema.Defect(),
  },
) {
  override get message(): string {
    return "Server runtime startup failed before command readiness.";
  }
}

export class ServerRuntimeStartup extends Context.Service<
  ServerRuntimeStartup,
  {
    readonly awaitCommandReady: Effect.Effect<void, ServerRuntimeStartupError>;
    readonly markHttpListening: Effect.Effect<void>;
    readonly enqueueCommand: <A, E>(
      effect: Effect.Effect<A, E>,
    ) => Effect.Effect<A, E | ServerRuntimeStartupError>;
  }
>()("@seszat/server/serverRuntimeStartup") {}

interface QueuedCommand {
  readonly run: Effect.Effect<void, never>;
}

type CommandReadinessState = "pending" | "ready" | ServerRuntimeStartupError;

interface CommandGate {
  readonly awaitCommandReady: Effect.Effect<void, ServerRuntimeStartupError>;
  readonly signalCommandReady: Effect.Effect<void>;
  readonly failCommandReady: (error: ServerRuntimeStartupError) => Effect.Effect<void>;
  readonly enqueueCommand: <A, E>(
    effect: Effect.Effect<A, E>,
  ) => Effect.Effect<A, E | ServerRuntimeStartupError>;
}

const settleQueuedCommand = <A, E>(deferred: Deferred.Deferred<A, E>, exit: Exit.Exit<A, E>) =>
  Exit.isSuccess(exit)
    ? Deferred.succeed(deferred, exit.value)
    : Deferred.failCause(deferred, exit.cause);

export const makeCommandGate = Effect.gen(function* () {
  const commandReady = yield* Deferred.make<void, ServerRuntimeStartupError>();
  const commandQueue = yield* Queue.unbounded<QueuedCommand>();
  const commandReadinessState = yield* Ref.make<CommandReadinessState>("pending");

  const commandWorker = Effect.forever(
    Queue.take(commandQueue).pipe(Effect.flatMap((command) => command.run)),
  );
  yield* Effect.forkScoped(commandWorker);

  const enqueueCommand = Effect.fn("serverRuntimeStartup.enqueueCommand")(function* <A, E>(
    effect: Effect.Effect<A, E>,
  ): Effect.fn.Return<A, E | ServerRuntimeStartupError> {
    const readinessState = yield* Ref.get(commandReadinessState);
    if (readinessState === "ready") {
      return yield* effect;
    }
    if (readinessState !== "pending") {
      return yield* readinessState;
    }

    const result = yield* Deferred.make<A, E | ServerRuntimeStartupError>();
    yield* Queue.offer(commandQueue, {
      run: Deferred.await(commandReady).pipe(
        Effect.flatMap(() => effect),
        Effect.exit,
        Effect.flatMap((exit) => settleQueuedCommand(result, exit)),
      ),
    });
    return yield* Deferred.await(result);
  });

  return {
    awaitCommandReady: Deferred.await(commandReady),
    signalCommandReady: Effect.gen(function* () {
      yield* Ref.set(commandReadinessState, "ready");
      yield* Deferred.succeed(commandReady, undefined).pipe(Effect.orDie);
    }),
    failCommandReady: Effect.fn("serverRuntimeStartup.failCommandReady")(function* (error) {
      yield* Ref.set(commandReadinessState, error);
      yield* Deferred.fail(commandReady, error).pipe(Effect.orDie);
    }),
    enqueueCommand,
  } satisfies CommandGate;
});

const getAutoBootstrapThreadModelSelection = (): ModelSelection => ({
  instanceId: ProviderInstanceId.make("codex"),
  model: DEFAULT_MODEL,
});

interface AutoBootstrapWelcomeTargets {
  readonly bootstrapProjectId?: ProjectId;
  readonly bootstrapThreadId?: ThreadId;
  // True when this start made the project or thread. The web first-run gate opens the Welcome
  // page only for a workspace whose one project and thread it can prove are that new.
  readonly bootstrapProjectCreated?: boolean;
  readonly bootstrapThreadCreated?: boolean;
}

// A slow scan that succeeds (e.g. a dirty checkout that stays behind) waits this many times its own
// duration, so a huge checkout cannot keep Git busy around the clock.
const AUTO_PULL_DURATION_PACING_FACTOR = 4;
const AUTO_PULL_MAX_PACING_DELAY = Duration.minutes(15);

export interface AutoPullPacing {
  readonly interval: Duration.Duration;
  readonly roots: Map<string, { readonly consecutiveFailures: number; readonly retryAtMs: number }>;
}

export const autoPullProjects = Effect.fn("autoPullProjects")(function* (
  projects: ReadonlyArray<Pick<Project, "id" | "workspaceRoot" | "autoPull">>,
  settings = DEFAULT_SERVER_SETTINGS,
  pacing?: AutoPullPacing,
) {
  const git = yield* GitVcsDriver.GitVcsDriver;
  const workflow = yield* GitWorkflowService.GitWorkflowService;
  const workspaceRoots = [
    ...new Set(
      projects
        .filter((project) => resolveProjectSettings(settings, project.id).settings.defaultAutoPull)
        .map((project) => project.workspaceRoot),
    ),
  ];
  const passStartedAtMs = yield* Clock.currentTimeMillis;
  const dueRoots = pacing
    ? workspaceRoots.filter((cwd) => (pacing.roots.get(cwd)?.retryAtMs ?? 0) <= passStartedAtMs)
    : workspaceRoots;

  yield* Effect.forEach(
    dueRoots,
    (cwd) =>
      Effect.gen(function* () {
        const startedAtMs = yield* Clock.currentTimeMillis;
        const failure = yield* Effect.gen(function* () {
          // Startup checks once, so it waits for the fetch rather than reading the old references.
          // The remote status is cheap; the working-tree scan runs only for a checkout that is behind.
          const remote = yield* git
            .statusDetailsRemote(cwd, { includeAheadOfDefault: false })
            .pipe(Effect.provideService(GitVcsDriver.AwaitStatusFetch, true));
          const skip = (reason: string) =>
            Effect.logDebug("Skipped automatic project pull", { cwd, reason });
          if (!remote.isRepo) return yield* skip("not-a-repository");
          if (!remote.isDefaultBranch || remote.branch === null)
            return yield* skip("not-on-default-branch");
          if (!remote.hasUpstream) return yield* skip("no-upstream");
          if (remote.aheadCount > 0) return yield* skip("local-commits");
          if (remote.behindCount <= 0) return;

          const result = yield* workflow.autoPullDefaultBranch(cwd, remote.branch);
          if (typeof result === "string") return yield* skip(result);
          yield* Effect.logDebug("Automatic project pull completed", {
            cwd,
            status: result.status,
            refName: result.refName,
          });
        }).pipe(
          Effect.as(undefined),
          Effect.catch((cause) => Effect.succeed({ cause })),
        );
        if (!pacing) {
          if (failure)
            yield* Effect.logWarning("Automatic project pull failed", { cwd, ...failure });
          return;
        }
        const finishedAtMs = yield* Clock.currentTimeMillis;
        const consecutiveFailures = failure
          ? (pacing.roots.get(cwd)?.consecutiveFailures ?? 0) + 1
          : 0;
        const nextDelayMs = Math.max(
          Math.min(
            (finishedAtMs - startedAtMs) * AUTO_PULL_DURATION_PACING_FACTOR,
            Duration.toMillis(AUTO_PULL_MAX_PACING_DELAY),
          ),
          failure
            ? Duration.toMillis(remoteRefreshFailureDelay(consecutiveFailures, pacing.interval))
            : 0,
        );
        pacing.roots.set(cwd, { consecutiveFailures, retryAtMs: finishedAtMs + nextDelayMs });
        if (failure) {
          yield* Effect.logWarning("Automatic project pull failed", {
            cwd,
            ...failure,
            consecutiveFailures,
            nextDelayMs,
          });
        }
      }),
    { concurrency: 4, discard: true },
  );
});

const resolveWelcomeBase = Effect.gen(function* () {
  const serverConfig = yield* ServerConfig.ServerConfig;
  const segments = serverConfig.cwd.split(/[/\\]/).filter(Boolean);
  const projectName = segments.at(-1)?.trim() || "project";

  return {
    cwd: serverConfig.cwd,
    projectName,
  } as const;
});

const resolveAutoBootstrapWelcomeTargets = Effect.gen(function* () {
  const random = yield* SecureRandom.SecureRandom;
  const randomUUID = random.uuidV4();
  const serverConfig = yield* ServerConfig.ServerConfig;
  const projects = yield* ProjectService.ProjectService;
  const threads = yield* ProjectionStore.ProjectionStoreV2;
  const threadLaunch = yield* ThreadLaunch.ThreadLaunchService;
  const path = yield* Path.Path;

  let bootstrapProjectId: ProjectId | undefined;
  let bootstrapThreadId: ThreadId | undefined;
  let bootstrapProjectCreated = false;
  let bootstrapThreadCreated = false;

  if (serverConfig.autoBootstrapProjectFromCwd) {
    const threadModelSelection = getAutoBootstrapThreadModelSelection();
    const bootstrapped = yield* projects
      .bootstrap({
        commandId: CommandId.make(yield* randomUUID),
        projectId: ProjectId.make(yield* randomUUID),
        title: path.basename(serverConfig.cwd) || "project",
        workspaceRoot: serverConfig.cwd,
      })
      .pipe(
        // A folder the project rules refuse must not stop the server from starting there.
        Effect.catchTags({
          ProjectInvalidError: (error) =>
            Effect.logWarning("Skipped bootstrap project", { detail: error.detail }).pipe(
              Effect.as(undefined),
            ),
        }),
      );
    if (bootstrapped === undefined) return {} satisfies AutoBootstrapWelcomeTargets;
    const { project } = bootstrapped;
    bootstrapProjectCreated = bootstrapped.created;
    const existingThreadId = yield* threads.findWelcomeThreadId(project.id);
    if (existingThreadId === null) {
      const serverSettings = yield* ServerSettings.ServerSettingsService;
      const settings = yield* serverSettings.getSettings;
      const launched = yield* threadLaunch
        .launch({
          commandId: CommandId.make(yield* randomUUID),
          projectId: project.id,
          title: "New thread",
          modelSelection:
            resolveProjectSettings(settings, project.id, project).settings.defaultModelSelection ??
            threadModelSelection,
          interactionMode: DEFAULT_PROVIDER_INTERACTION_MODE,
          runtimeMode: resolveProjectSettings(settings, project.id, project).settings
            .defaultRuntimeMode,
          workspaceStrategy: { type: "root" },
          createdBy: "system",
          creationSource: "server",
        })
        .pipe(
          // The bootstrap thread is optional; its launch must not prevent opening the app.
          Effect.catchTags({
            ThreadManagementProviderInstanceDisabledError: (error) =>
              Effect.logInfo("Skipped bootstrap thread because its provider instance is disabled", {
                projectId: project.id,
                instanceId: error.instanceId,
              }).pipe(Effect.as(undefined)),
            ThreadLaunchError: (error) =>
              Effect.logWarning("Failed to launch bootstrap thread", {
                projectId: project.id,
                operation: error.operation,
              }).pipe(Effect.as(undefined)),
          }),
        );
      bootstrapProjectId = project.id;
      bootstrapThreadId = launched?.threadId;
      bootstrapThreadCreated = launched !== undefined;
    } else {
      bootstrapProjectId = project.id;
      bootstrapThreadId = existingThreadId;
    }
  }

  return {
    ...(bootstrapProjectId ? { bootstrapProjectId, bootstrapProjectCreated } : {}),
    ...(bootstrapThreadId ? { bootstrapThreadId, bootstrapThreadCreated } : {}),
  } satisfies AutoBootstrapWelcomeTargets;
});

const runStartupPhase = <A, E, R>(phase: string, effect: Effect.Effect<A, E, R>) =>
  effect.pipe(
    // Use span attributes; annotations would follow long-lived forked fibers for the server's lifetime.
    Effect.withSpan(`server.startup.${phase}`, { attributes: { "startup.phase": phase } }),
  );

interface StartupOptions {
  readonly activate?: Effect.Effect<void>;
  readonly awaitAuxiliaryParked?: Effect.Effect<void>;
  readonly awaitTailscaleServePublished?: Effect.Effect<boolean>;
  readonly abort?: (error: ServerRuntimeStartupError) => Effect.Effect<void>;
}

export const runOrderedV2StartupPhases = Effect.fn(
  "serverRuntimeStartup.runOrderedV2StartupPhases",
)(function* <
  Recovery,
  Bootstrap,
  SourceError,
  RecoveryError,
  OrchestrationRecoveryError,
  DelegationError,
  QueueError,
  WorkerError,
  BootstrapError,
  SourceContext,
  RecoveryContext,
  OrchestrationRecoveryContext,
  DelegationContext,
  QueueContext,
  WorkerContext,
  BootstrapContext,
>(input: {
  readonly reconcileSources: Effect.Effect<void, SourceError, SourceContext>;
  readonly recover: Effect.Effect<Recovery, RecoveryError, RecoveryContext>;
  readonly recoverOrchestration: Effect.Effect<
    void,
    OrchestrationRecoveryError,
    OrchestrationRecoveryContext
  >;
  readonly recoverDelegatedTasks: Effect.Effect<void, DelegationError, DelegationContext>;
  readonly resumeQueuedRuns: Effect.Effect<number, QueueError, QueueContext>;
  readonly startEffectWorker: Effect.Effect<void, WorkerError, WorkerContext>;
  readonly autoBootstrap: Effect.Effect<Bootstrap, BootstrapError, BootstrapContext>;
}) {
  yield* input.reconcileSources;
  const recovery = yield* input.recover;
  yield* input.recoverOrchestration;
  yield* input.recoverDelegatedTasks;
  yield* input.resumeQueuedRuns;
  yield* input.startEffectWorker;
  const bootstrap = yield* input.autoBootstrap;
  return { recovery, bootstrap } as const;
});

export const make = Effect.fn("serverRuntimeStartup.make")(function* (options?: StartupOptions) {
  const serverConfig = yield* ServerConfig.ServerConfig;
  const keybindings = yield* Keybindings.Keybindings;
  const modelRouting = yield* ModelRoutingService;
  const sources = yield* SourceRecordingService;
  const threadRetention = yield* ThreadRetention.ThreadRetentionService;
  const providerRuntimeRecovery = yield* ProviderRuntimeRecovery.ProviderRuntimeRecoveryService;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const providerSessions = yield* ProviderSessionManager.ProviderSessionManagerV2;
  const devices = yield* DeviceService.DeviceService;
  const lifecycleEvents = yield* ServerLifecycleEvents.ServerLifecycleEvents;
  const serverSettings = yield* ServerSettings.ServerSettingsService;
  const serverEnvironment = yield* ServerEnvironment.ServerEnvironment;
  const random = yield* SecureRandom.SecureRandom;

  const commandGate = yield* makeCommandGate;
  const httpListening = yield* Deferred.make<void>();
  const effectWorkerFiber = yield* Ref.make<Fiber.Fiber<void, never> | null>(null);

  yield* Effect.addFinalizer(() =>
    Effect.gen(function* () {
      yield* commandGate.failCommandReady(
        new ServerRuntimeStartupError({
          mode: serverConfig.mode,
          host: serverConfig.host ?? null,
          port: serverConfig.port,
          cause: "Server runtime is shutting down.",
        }),
      );
      const workerFiber = yield* Ref.getAndSet(effectWorkerFiber, null);
      if (workerFiber !== null) {
        yield* Fiber.interrupt(workerFiber).pipe(Effect.ignore);
      }
      yield* providerRuntimeRecovery.prepareForShutdown.pipe(
        Effect.ensuring(providerSessions.shutdown),
      );
      // Provider sessions no longer need the device helpers. Keep the database alive for reconciliation.
      const [reconciliation] = yield* Effect.all(
        [
          providerRuntimeRecovery.reconcile("shutdown"),
          devices.stopLocalHelpers.pipe(
            Effect.withSpan("server.shutdown.deviceHelpers"),
            Effect.ignoreCause({ log: true }),
          ),
        ],
        { concurrency: 2 },
      );
      yield* Effect.logInfo("V2 orchestration shutdown reconciliation completed", reconciliation);
    }).pipe(
      Effect.withSpan("server.shutdown"),
      Effect.catchCause((cause) =>
        Effect.logWarning("V2 orchestration shutdown reconciliation failed", {
          cause: Cause.pretty(cause),
        }),
      ),
    ),
  );

  const startup = Effect.gen(function* () {
    yield* Effect.logDebug("startup phase: starting keybindings runtime");
    yield* runStartupPhase(
      "keybindings.start",
      keybindings.start.pipe(
        Effect.catch((error) =>
          Effect.logWarning("failed to start keybindings runtime", {
            path: error.configPath,
            detail: error.detail,
            cause: error.cause,
          }),
        ),
      ),
    );

    yield* Effect.logDebug("startup phase: starting server settings runtime");
    yield* runStartupPhase(
      "settings.start",
      serverSettings.start.pipe(
        Effect.catch((error) =>
          Effect.logWarning("failed to start server settings runtime", {
            path: error.settingsPath,
            operation: error.operation,
            providerInstanceId: error.providerInstanceId,
            environmentVariable: error.environmentVariable,
            cause: error.cause,
          }),
        ),
      ),
    );

    const welcomeBase = yield* resolveWelcomeBase;
    const environment = yield* serverEnvironment.getDescriptor;
    const { recovery, bootstrap: bootstrapTargets } = yield* runOrderedV2StartupPhases({
      // Every use validates and repairs its own source location first, so walking the
      // whole registry is background recovery: recovered runs must not wait for it.
      reconcileSources: runStartupPhase(
        "source-recording.reconcile",
        forkParked(
          sources
            .reconcile()
            .pipe(
              Effect.catch((error) =>
                Effect.logWarning("Source recording recovery failed", { error }),
              ),
            ),
        ),
      ),
      recoverOrchestration: runStartupPhase(
        "orchestration-v2.lifecycle.recover",
        orchestrator.recover,
      ),
      recover: runStartupPhase("orchestration-v2.recovery", providerRuntimeRecovery.recover),
      recoverDelegatedTasks: runStartupPhase(
        "orchestration-v2.delegated-tasks.recover",
        orchestrator.recoverDelegatedTasks,
      ),
      // Nothing reacts to the turns recovery ended, so the queues it left free start here.
      resumeQueuedRuns: runStartupPhase(
        "orchestration-v2.queued-runs.resume",
        orchestrator.resumeQueuedRuns,
      ),
      startEffectWorker: runStartupPhase(
        "orchestration-v2.effect-worker.start",
        forkParkedFiber(EffectWorker.runDaemon).pipe(
          Effect.flatMap((fiber) => Ref.set(effectWorkerFiber, fiber)),
        ),
      ),
      autoBootstrap: (serverConfig.autoBootstrapProjectFromCwd
        ? runStartupPhase(
            "welcome.autobootstrap",
            resolveAutoBootstrapWelcomeTargets.pipe(
              Effect.provideService(SecureRandom.SecureRandom, random),
            ),
          )
        : Effect.succeed({})
      ).pipe(Effect.map((targets): AutoBootstrapWelcomeTargets => targets)),
    });
    yield* orchestrator.streamDomainEvents.pipe(
      Stream.filter(
        (event) =>
          (event.type === "run.updated" &&
            ["completed", "failed", "interrupted", "cancelled", "rolled_back"].includes(
              event.payload.status,
            )) ||
          (event.type === "subagent.updated" && event.payload.closedAt !== undefined),
      ),
      Stream.runForEach((event) =>
        (event.type === "run.updated"
          ? modelRouting.reconcileRun(event.payload.id)
          : event.type === "subagent.updated" && event.payload.routing?.allocationId !== undefined
            ? modelRouting.release(
                event.payload.routing.allocationId,
                event.payload.status === "completed"
                  ? "completed"
                  : event.payload.status === "failed"
                    ? "failed"
                    : "cancelled",
              )
            : Effect.void
        ).pipe(
          Effect.catch((error) =>
            Effect.logDebug("Model routing settlement deferred", { message: error.message }),
          ),
        ),
      ),
      Effect.ignoreCause({ log: true }),
      Effect.forkScoped,
    );
    yield* Effect.forever(
      modelRouting.reconcile.pipe(
        Effect.catch((error) =>
          Effect.logDebug("Model routing reconciliation deferred", { message: error.message }),
        ),
        Effect.andThen(Effect.sleep("30 seconds")),
      ),
    ).pipe(Effect.forkScoped);
    yield* Effect.logInfo("V2 orchestration recovery completed", recovery);
    // Runs after activation: the status check fetches every enabled project's
    // remote, and awaiting it here held command readiness for that long.
    const projectStore = yield* ProjectStore.ProjectStoreV2;
    const automaticFetchInterval = yield* VcsAutomaticFetchInterval;
    const backgroundPolicy = yield* BackgroundPolicy.BackgroundPolicy;
    const autoPullRoots: AutoPullPacing["roots"] = new Map();
    const autoPullEnabledProjects = Effect.gen(function* () {
      const projects = yield* projectStore.listShells();
      const settings = yield* serverSettings.getSettings;
      const interval = yield* automaticFetchInterval;
      yield* autoPullProjects(projects, settings, {
        interval: Duration.isZero(interval) ? DEFAULT_AUTOMATIC_GIT_FETCH_INTERVAL : interval,
        roots: autoPullRoots,
      });
    }).pipe(
      Effect.catch((cause) =>
        Effect.logWarning("Failed to load projects for automatic pull", { cause }),
      ),
    );
    // Status subscriptions only poll roots someone views, so unviewed roots are pulled here.
    const autoPullOnFetchInterval = Effect.gen(function* () {
      const interval = yield* automaticFetchInterval;
      yield* Effect.sleep(
        Duration.isZero(interval) ? DEFAULT_AUTOMATIC_GIT_FETCH_INTERVAL : interval,
      );
      if (!Duration.isZero(interval) && (yield* backgroundPolicy.shouldRunHostWork)) {
        yield* autoPullEnabledProjects;
      }
    }).pipe(Effect.forever);
    yield* runStartupPhase("projects.auto-pull", autoPullEnabledProjects).pipe(
      Effect.andThen(autoPullOnFetchInterval),
      forkParked,
    );

    yield* forkParked(
      Effect.gen(function* () {
        if (serverConfig.mode === "desktop") return;
        const output = yield* headlessServeOutput({
          serviceManaged: !process.stdout.isTTY,
          ...(options?.awaitTailscaleServePublished
            ? { awaitTailscaleServePublished: options.awaitTailscaleServePublished }
            : {}),
        });
        yield* runStartupPhase("headless.output", Console.log(output));
      }),
    );

    yield* Effect.logDebug("startup phase: waiting for http listener");
    yield* runStartupPhase("http.wait", Deferred.await(httpListening));
    yield* runStartupPhase("auxiliary-roots.parked", options?.awaitAuxiliaryParked ?? Effect.void);

    yield* Effect.logDebug("startup phase: publishing welcome event", {
      environmentId: environment.environmentId,
      cwd: welcomeBase.cwd,
      projectName: welcomeBase.projectName,
      bootstrapProjectId: bootstrapTargets.bootstrapProjectId,
      bootstrapThreadId: bootstrapTargets.bootstrapThreadId,
    });
    yield* runStartupPhase(
      "welcome.publish",
      lifecycleEvents.publish({
        version: 1,
        type: "welcome",
        payload: {
          environment,
          ...welcomeBase,
          ...bootstrapTargets,
        },
      }),
    );

    yield* options?.activate ?? Effect.void;
    yield* Effect.logDebug("Accepting commands");
    yield* commandGate.signalCommandReady;
    yield* Effect.logDebug("startup phase: publishing ready event");
    yield* runStartupPhase(
      "ready.publish",
      lifecycleEvents.publish({
        version: 1,
        type: "ready",
        payload: {
          at: DateTime.formatIso(yield* DateTime.now),
          environment,
        },
      }),
    );
    yield* threadRetention.runDaemon.pipe(forkParked);
    yield* Effect.logDebug("startup phase: complete");
    yield* flushCompileCache;
  }).pipe(
    Effect.withSpan("server.startup", {
      kind: "server",
      root: true,
      attributes: {
        "server.mode": serverConfig.mode,
        "server.port": serverConfig.port,
        "server.host": serverConfig.host ?? "default",
      },
    }),
  );

  yield* Effect.forkScoped(
    Effect.exit(startup).pipe(
      Effect.flatMap((startupExit) => {
        if (Exit.isSuccess(startupExit)) return Effect.void;
        const error = new ServerRuntimeStartupError({
          mode: serverConfig.mode,
          host: serverConfig.host ?? null,
          port: serverConfig.port,
          cause: startupExit.cause,
        });
        return Effect.logError("server runtime startup failed", {
          cause: Cause.pretty(startupExit.cause),
        }).pipe(
          Effect.andThen(commandGate.failCommandReady(error)),
          Effect.andThen(options?.abort?.(error) ?? Effect.void),
        );
      }),
    ),
  );

  return {
    awaitCommandReady: commandGate.awaitCommandReady,
    markHttpListening: Deferred.succeed(httpListening, undefined),
    enqueueCommand: commandGate.enqueueCommand,
  } satisfies ServerRuntimeStartup["Service"];
});

export const layerWithOptions = (options?: StartupOptions) =>
  Layer.effect(ServerRuntimeStartup, make(options));
