import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it, vi } from "@effect/vitest";
import {
  CommandId,
  type ConversationContextSnapshot,
  ConversationLocationError,
  ConversationLocationChange,
  EnvironmentId,
  EventId,
  LocationId,
  MessageId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderTurnId,
  RunId,
  ThreadId,
  type SourceLocation,
} from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import * as Duration from "effect/Duration";
import * as TestClock from "effect/testing/TestClock";
import * as DateTime from "effect/DateTime";
import * as FileSystem from "effect/FileSystem";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import { ServerConfig, layerTest as configLayer } from "../config.ts";
import { CodexProviderCapabilities } from "../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import { EffectOutboxV2, layer as outboxLayer } from "../orchestration-v2/EffectOutbox.ts";
import type * as ProviderAdapter from "@seszat/provider-core/server/ProviderAdapter";
import { layerFromAdapters as adapterLayer } from "../orchestration-v2/ProviderAdapterRegistry.ts";
import { EventSinkV2 } from "../orchestration-v2/EventSink.ts";
import {
  ThreadManagementService,
  layer as threadLayer,
} from "../orchestration-v2/ThreadManagementService.ts";
import { ModelRoutingService } from "../orchestration-v2/ModelRoutingService.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import { formatConversationContext } from "@seszat/shared/conversationContext";
import * as HostProcess from "@seszat/shared/HostProcess";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as CommandReceiptStore from "../orchestration-v2/CommandReceiptStore.ts";
import {
  SourceLocationRegistry,
  SourceLocationRegistryError,
} from "../sourceRecording/SourceLocationRegistry.ts";
import {
  SourceLocationStore,
  layer as sourceStoreLayer,
} from "../sourceRecording/SourceLocationStore.ts";
import { SourceRecordingLive } from "../sourceRecording/runtimeLayer.ts";
import { ServerEnvironmentIdentity } from "../environment/ServerEnvironment.ts";
import { SourceRecordingService } from "../sourceRecording/SourceRecordingService.ts";
import { sourceRecordingTestService } from "../testkit/SourceRecording.ts";
import { GitVcsDriver, layer as gitLayer } from "../vcs/GitVcsDriver.ts";
import {
  RepositoryIdentityResolver,
  layer as repositoryIdentityLayer,
} from "../project/RepositoryIdentityResolver.ts";
import { ManagedProjectFolders } from "../project/ManagedProjectFolders.ts";
import {
  WorkingLocationPreparation,
  WorkingLocationPreparationError,
  type WorkingLocationPreparationInput,
} from "../workspace/WorkingLocationPreparation.ts";
import { ConversationLocationStore, layer as storeLayer } from "./ConversationLocationStore.ts";
import { ConversationLocationService, layer } from "./ConversationLocationService.ts";
import { LocationInstructions, layer as realInstructions } from "./LocationInstructions.ts";
import { inheritConversationLocations } from "./InheritConversationLocations.ts";
import { makeFixture, git as fixtureGit, REMOTE_URL } from "./managedRepositoryFixture.ts";
import { RepositoryCheckouts, namedReferenceSource } from "./RepositoryCheckouts.ts";
import { McpInvocationContext } from "../mcp/McpInvocationContext.ts";
import { ConversationLocationsHandlersLive } from "../mcp/toolkits/conversationLocations/handlers.ts";
import { ConversationLocationsToolkit } from "../mcp/toolkits/conversationLocations/tools.ts";
import { ConversationContextService, layer as contextLayer } from "./ConversationContextService.ts";

const decodeJson = Schema.decodeUnknownSync(Schema.Json);

const threadId = ThreadId.make("thread:locations-service");
const modelSelection = { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.1-codex" };
const antigravitySelection = {
  instanceId: ProviderInstanceId.make("antigravity"),
  model: "gemini-test",
};
const adapter = {
  instanceId: modelSelection.instanceId,
  driver: ProviderDriverKind.make("codex"),
  getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("Provider execution is outside this persistence fixture"),
} as ProviderAdapter.ProviderAdapter["Service"];

function makeHarness(
  options: {
    readonly preparedPaths?: ReadonlyMap<string, string>;
    readonly recordSources?: boolean;
    readonly managedCheckout?: string;
    readonly gitCommonDirectoryIdentities?: ReadonlyMap<string, string>;
  } = {},
) {
  const preparations: WorkingLocationPreparationInput[] = [];
  const baselinePaths: string[] = [];
  const instructionPaths: string[] = [];
  const unreadableInstructions = new Set<string>();
  const canonicalPaths = new Map<string, string>();
  let failSetup = options.preparedPaths === undefined;
  let instructionText = "First instruction";
  let whileReading: Effect.Effect<void> = Effect.void;
  const missingLocations = new Set<LocationId>();
  const invalidRepositories = new Set<LocationId>();
  const commonRepositoryRoots = new Map<string, string>();
  // Folders whose Git repository was initialized after their attachment.
  const repositoryFolders = new Set<string>();
  const locationIdFor = (cwd: string) =>
    LocationId.make(repositoryFolders.has(cwd) ? `${cwd}:repository` : cwd);
  const providers = adapterLayer([
    adapter,
    {
      ...adapter,
      instanceId: antigravitySelection.instanceId,
      driver: ProviderDriverKind.make("antigravity"),
    },
  ]);
  const persistence = Layer.mergeAll(storeLayer, sourceStoreLayer, outboxLayer).pipe(
    Layer.provideMerge(SqlitePersistence.layerMemory),
  );
  const orchestrator = ProviderReplayHarness.layerWithRegistry(
    { name: "conversation-locations" },
    providers,
    { databaseLayer: SqlitePersistence.layerMemory, runEffectWorker: false },
  );
  const threadsLayer = threadLayer.pipe(
    Layer.provide(Layer.mock(ModelRoutingService)({})),
    Layer.provide(
      Layer.mergeAll(
        ServerSettings.layerTest({
          providerInstances: {
            [antigravitySelection.instanceId]: { driver: "antigravity", enabled: true },
          },
        }),
        CommandReceiptStore.layer.pipe(Layer.provide(SqlitePersistence.layerMemory)),
      ),
    ),
    Layer.provideMerge(orchestrator),
  );
  const registry = Layer.effect(
    SourceLocationRegistry,
    Effect.gen(function* () {
      const sources = yield* SourceLocationStore;
      const registry: SourceLocationRegistry["Service"] = SourceLocationRegistry.of({
        isForgeMirror: () => Effect.succeed(false),
        recordingRoot: (cwd) => Effect.succeed(cwd),
        isRetainedMissing: (location) =>
          Effect.gen(function* () {
            const stored = yield* sources.get(location.id);
            return stored?.health.state === "retained" && missingLocations.has(location.id);
          }).pipe(Effect.orDie),
        isRepositoryGone: () => Effect.succeed(false),
        validate: (location) =>
          missingLocations.has(location.id)
            ? Effect.fail(
                new SourceLocationRegistryError({
                  operation: "validate",
                  cwd: location.cwd,
                  message: "Directory unavailable",
                  cause: "Fixture directory removed",
                }),
              )
            : Effect.void,
        validateRepository: (location) =>
          invalidRepositories.has(location.id)
            ? Effect.fail(
                new SourceLocationRegistryError({
                  operation: "validateRepository",
                  cwd: location.cwd,
                  message: "Retained Git repository identity is unavailable or changed.",
                  cause: "Fixture repository replaced",
                }),
              )
            : Effect.void,
        resolveCurrent: (location, mode) =>
          location.id === locationIdFor(location.cwd)
            ? registry.validate(location).pipe(Effect.as(location))
            : registry.adopt({ cwd: location.cwd, mode }),
        adopt: (input) =>
          Effect.gen(function* () {
            const cwd = canonicalPaths.get(input.cwd) ?? input.cwd;
            const commonRoot = commonRepositoryRoots.get(cwd) ?? cwd;
            const location: SourceLocation = {
              id: locationIdFor(cwd),
              cwd,
              environmentId: EnvironmentId.make("test"),
              directoryIdentity: cwd,
              kind: "git-worktree",
              gitDirectory: `${cwd}/.git`,
              gitCommonDirectory: `${commonRoot}/.git`,
              gitCommonDirectoryIdentity:
                options.gitCommonDirectoryIdentities?.get(cwd) ?? commonRoot,
              registeredAt: "2026-09-21T00:00:00.000Z",
            };
            yield* sources
              .register({
                location,
                health: {
                  locationId: location.id,
                  state: "ready",
                  checkedAt: location.registeredAt,
                  error: null,
                  hasCoverageGaps: false,
                },
              })
              .pipe(Effect.orDie);
            return location;
          }),
      });
      return registry;
    }),
  );
  const recording = Layer.succeed(SourceRecordingService, {
    ...sourceRecordingTestService,
    prepare: (input) =>
      sourceRecordingTestService.prepare(input).pipe(
        Effect.map((baseline) => {
          baselinePaths.push(input.cwd);
          return { ...baseline, locationId: locationIdFor(input.cwd) };
        }),
      ),
  });
  const prepare = Layer.succeed(WorkingLocationPreparation, {
    prepare: (input) =>
      Effect.gen(function* () {
        preparations.push(input);
        const worktree = input.source.type === "worktree";
        const cwd = worktree
          ? (input.source.knownPath ??
            options.preparedPaths?.get(input.source.branch ?? "") ??
            "/prepared")
          : input.source.path;
        const resolved = {
          cwd,
          worktreePath: worktree ? cwd : null,
          branch: worktree ? "topic" : null,
          baseCommit: worktree ? "pinned-base" : null,
        };
        if (input.onResolved)
          yield* input
            .onResolved(resolved)
            .pipe(
              Effect.mapError(
                (cause) =>
                  new WorkingLocationPreparationError({ message: "Resolve failed", cause }),
              ),
            );
        if (worktree && failSetup) {
          failSetup = false;
          return yield* new WorkingLocationPreparationError({ message: "Required setup failed" });
        }
        return {
          ...resolved,
          baseline: null,
          created: worktree,
          setupScript: input.source.type === "reference" ? null : { status: "no-script" as const },
        };
      }),
  });
  const dependencies = Layer.mergeAll(
    providers,
    threadsLayer,
    options.recordSources
      ? SourceRecordingLive.pipe(
          Layer.provide(
            Layer.succeed(ServerEnvironmentIdentity, {
              getEnvironmentId: Effect.succeed(EnvironmentId.make("locations-test")),
            }),
          ),
          Layer.provide(NodeCrypto.layer),
        )
      : Layer.merge(registry, recording),
    prepare,
    Layer.effect(
      ManagedProjectFolders,
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const root = yield* fs.makeTempDirectoryScoped({ prefix: "locations-scratch-" });
        return ManagedProjectFolders.of({
          scratchRoot: Effect.succeedSome(root),
          settledScratchRoot: Effect.succeedSome(root),
          ensureScratchProject: Effect.succeed({ projectId: ProjectId.make("project:scratch") }),
          isScratchProject: (projectId) => Effect.succeed(projectId === "project:scratch"),
          isThreadScratchFolder: (folder) => Effect.succeed(path.dirname(folder) === root),
          folderForThread: ({ threadId }) =>
            Effect.succeedSome(path.join(root, encodeURIComponent(threadId))),
          namedProjectsRoot: path.join(root, "projects"),
          createNamedProject: () => Effect.die("unused"),
        });
      }),
    ),
    options.managedCheckout
      ? realInstructions.pipe(Layer.provide(gitLayer))
      : Layer.mock(LocationInstructions)({
          read: (location) => {
            instructionPaths.push(location.cwd);
            if (unreadableInstructions.has(location.cwd))
              return Effect.fail(
                new ConversationLocationError({
                  message: `Instruction discovery in ${location.cwd} exceeded the folder limit (25000 entries, depth 64). Attach a narrower directory.`,
                }),
              );
            return Effect.as(whileReading, [
              {
                sourcePath: `${location.cwd}/AGENTS.md`,
                scopePath: location.cwd,
                content: instructionText,
                kind: "agents" as const,
                paths: [],
                importedFrom: null,
              },
              ...(options.recordSources
                ? [
                    {
                      sourcePath: `${location.cwd}/subtree/AGENTS.md`,
                      scopePath: `${location.cwd}/subtree`,
                      content: "Subtree instructions",
                      kind: "agents" as const,
                      paths: [],
                      importedFrom: null,
                    },
                  ]
                : []),
            ]);
          },
        }),
    options.managedCheckout
      ? repositoryIdentityLayer.pipe(Layer.provide(gitLayer))
      : Layer.succeed(RepositoryIdentityResolver, {
          resolve: () =>
            Effect.succeed({
              canonicalKey: "forge.example/team/project",
              displayName: "team/project",
              locator: {
                source: "git-remote",
                remoteName: "origin",
                remoteUrl: "https://forge.example/team/project.git",
              },
            }),
        }),
    Layer.effect(
      RepositoryCheckouts,
      Effect.gen(function* () {
        const config = yield* ServerConfig;
        return RepositoryCheckouts.of({
          referenceSource: (name) => Effect.succeed(namedReferenceSource(config.baseDir, name)!),
          locate: () => Effect.succeed(options.managedCheckout ?? "/prepared"),
          refresh: () => Effect.void,
          notice: () => Effect.succeed(null),
        });
      }),
    ),
    options.managedCheckout
      ? gitLayer
      : Layer.mock(GitVcsDriver)({
          execute: () =>
            Effect.succeed({
              exitCode: ChildProcessSpawner.ExitCode(128),
              stdout: "",
              stderr: "fatal: not a git repository",
              stdoutTruncated: false,
              stderrTruncated: false,
            }),
          resolvePrimaryRemoteName: () => Effect.succeed("upstream"),
          resolveDefaultBranchName: () => Effect.succeed("main"),
        }),
  ).pipe(Layer.provideMerge(persistence));
  return {
    preparations,
    baselinePaths,
    instructionPaths,
    setCanonicalPath: (alias: string, cwd: string) => {
      canonicalPaths.set(alias, cwd);
    },
    setUnreadableInstructions: (cwd: string) => {
      unreadableInstructions.add(cwd);
    },
    setReadableInstructions: (cwd: string) => {
      unreadableInstructions.delete(cwd);
    },
    setMissingLocation: (id: LocationId) => {
      missingLocations.add(id);
    },
    setInvalidRepository: (id: LocationId, invalid = true) => {
      if (invalid) invalidRepositories.add(id);
      else invalidRepositories.delete(id);
    },
    setCommonRepositoryRoot: (cwd: string, root: string) => {
      commonRepositoryRoots.set(cwd, root);
    },
    setWhileReading: (effect: Effect.Effect<void>) => {
      whileReading = effect;
    },
    setInstruction: (text: string) => {
      instructionText = text;
    },
    initializeRepository: (cwd: string) => {
      repositoryFolders.add(cwd);
    },
    layer: Layer.merge(layer, contextLayer).pipe(
      Layer.provideMerge(dependencies),
      Layer.provideMerge(configLayer(process.cwd(), { prefix: "location-service-" })),
      Layer.provide(NodeCrypto.layer),
      Layer.provideMerge(NodeServices.layer),
    ),
  };
}

// A task folder must not publish the prefix of a failed batch or rescan earlier checkouts.
it.effect("publishes prepared checkouts together and refreshes the subscribed thread", () => {
  const harness = makeHarness();
  return Effect.gen(function* () {
    const threads = yield* ThreadManagementService;
    const service = yield* ConversationLocationService;
    const root = yield* (yield* FileSystem.FileSystem).makeTempDirectoryScoped();
    yield* threads.dispatch({
      type: "thread.create",
      commandId: CommandId.make("create-batch"),
      threadId,
      projectId: null,
      workspaceRoot: root,
      title: "Task",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
    const commandId = CommandId.make("batch");
    const changes = yield* service.changes(threadId).pipe(Stream.toPull);
    yield* changes;
    const checkouts = ["/first", "/second", "/third"];
    harness.setUnreadableInstructions("/third");
    yield* service.request({
      commandId,
      threadId,
      change: {
        type: "attach",
        source: { type: "path", cwd: "/first" },
        role: "working",
        preparedWorktree: true,
        additionalCheckouts: checkouts.slice(1),
      },
    });
    yield* changes;
    yield* service.execute(commandId).pipe(Effect.flip);
    assert.isNull((yield* service.read(threadId)).desiredRevision);
    harness.setReadableInstructions("/third");
    harness.instructionPaths.length = 0;
    yield* service.retry({ threadId, commandId });
    yield* service.execute(commandId);
    const current = yield* service.read(threadId);
    assert.equal(current.desiredRevision, 1);
    assert.deepEqual(
      current.attachments.map(({ location }) => location.cwd),
      checkouts,
    );
    assert.sameMembers(harness.instructionPaths, checkouts);
    assert.equal(yield* service.attachedCwd(threadId, LocationId.make("/second")), "/second");
    assert.isNull(yield* service.attachedCwd(threadId, LocationId.make("/elsewhere")));
  }).pipe(Effect.scoped, Effect.provide(harness.layer));
});

// Catches: a worktree whose preparation began before the thread gave its files up passing for one
// the thread had then, so that storage cleanup deletes it at once.
it.effect("dates an attachment from its publication, not from the start of its preparation", () => {
  const harness = makeHarness();
  return Effect.gen(function* () {
    const threads = yield* ThreadManagementService;
    const service = yield* ConversationLocationService;
    const store = yield* ConversationLocationStore;
    const sink = yield* EventSinkV2;
    const root = yield* (yield* FileSystem.FileSystem).makeTempDirectoryScoped();
    yield* threads.dispatch({
      type: "thread.create",
      commandId: CommandId.make("create-late-attachment"),
      threadId,
      projectId: null,
      workspaceRoot: root,
      title: "Task",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
    const commandId = CommandId.make("late-attachment");
    const context = yield* Effect.context<never>();
    harness.setWhileReading(
      Effect.gen(function* () {
        yield* TestClock.adjust("1 minute");
        yield* threads.dispatch({
          type: "thread.settle",
          commandId: CommandId.make("settle-late-attachment"),
          threadId,
          onlyIfIdle: true,
          discardFiles: { snapshotSequence: yield* sink.latestSequence({ threadId }) },
        });
        yield* TestClock.adjust("1 minute");
      }).pipe(Effect.orDie, Effect.provideContext(context)),
    );
    yield* service.request({
      commandId,
      threadId,
      change: { type: "attach", role: "working", source: { type: "path", cwd: "/late" } },
    });
    yield* service.execute(commandId);
    const { thread } = yield* threads.getThreadProjection(threadId);
    // The change leaves the thread itself alone, so only this date keeps the folder.
    assert.deepEqual(
      [thread.discardFilesAt, thread.updatedAt],
      [thread.settledAt, thread.settledAt],
    );
    const [attachment] = yield* store.attachments(threadId);
    assert.isAbove(Date.parse(attachment!.attachedAt), DateTime.toEpochMillis(thread.settledAt!));
  }).pipe(Effect.scoped, Effect.provide(harness.layer));
});

// Catches: the first attachment moving a historical or Scratch conversation away
// from its files, or adopting its neutral folder as a working location.
it.effect("keeps recorded neutral directories when their first location is attached", () => {
  const harness = makeHarness();
  return Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const scratch = yield* ManagedProjectFolders;
    const scratchRoot = Option.getOrThrow(yield* scratch.scratchRoot);
    const threads = yield* ThreadManagementService;
    const service = yield* ConversationLocationService;
    const store = yield* ConversationLocationStore;
    for (const kind of ["historical", "scratch"] as const) {
      const threadId = ThreadId.make(`recorded-${kind}`);
      const cwd =
        kind === "historical"
          ? yield* fs.makeTempDirectoryScoped({ prefix: "historical-neutral-" })
          : path.join(scratchRoot, "2026-10-01-recorded-scratch-leaf");
      yield* fs.makeDirectory(cwd, { recursive: true });
      const output = path.join(cwd, "result.txt");
      yield* fs.writeFileString(output, "Existing conversation output");
      yield* threads.dispatch({
        type: "thread.create",
        commandId: CommandId.make(`create-${kind}-neutral`),
        threadId,
        projectId: kind === "historical" ? null : ProjectId.make("project:scratch"),
        workspaceRoot: cwd,
        title: "Recorded neutral conversation",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      const commandId = CommandId.make(`attach-${kind}-reference`);
      yield* service.request({
        commandId,
        threadId,
        change: { type: "attach", role: "reference", source: { type: "path", cwd: "/reference" } },
      });
      yield* service.execute(commandId);
      assert.equal((yield* store.current(threadId))?.executionCwd, cwd);
      assert.equal((yield* threads.getThreadProjection(threadId)).thread.workspaceRoot, cwd);
      assert.equal(yield* fs.readFileString(output), "Existing conversation output");
      assert.lengthOf((yield* store.current(threadId))!.locations, 1);
    }
    assert.deepEqual(harness.baselinePaths, []);
  }).pipe(Effect.provide(harness.layer));
});

// Catches: detaching an unavailable location failing after a turn stops before native startup.
it.effect("detaches context after a turn fails before creating a native thread", () => {
  const harness = makeHarness();
  return Effect.gen(function* () {
    const threads = yield* ThreadManagementService;
    const sink = yield* EventSinkV2;
    const service = yield* ConversationLocationService;
    const store = yield* ConversationLocationStore;
    const context = yield* ConversationContextService;
    const folder = yield* (yield* FileSystem.FileSystem).makeTempDirectoryScoped();
    yield* threads.dispatch({
      type: "thread.create",
      commandId: CommandId.make("create-before-native-start"),
      threadId,
      projectId: null,
      workspaceRoot: folder,
      title: "Context recovery",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
    const attachId = CommandId.make("attach-before-native-start");
    yield* service.request({
      commandId: attachId,
      threadId,
      change: { type: "attach", role: "reference", source: { type: "path", cwd: "/reference" } },
    });
    yield* service.execute(attachId);
    const attachment = (yield* store.attachments(threadId))[0]!;
    yield* threads.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make("start-unreadable-context"),
      threadId,
      messageId: MessageId.make("start-unreadable-context"),
      text: "Continue",
      attachments: [],
      createdBy: "user",
      creationSource: "web",
      dispatchMode: { type: "start_immediately" },
    });
    const projection = yield* threads.getThreadProjection(threadId);
    const run = projection.runs[0]!;
    const now = yield* DateTime.now;
    harness.setMissingLocation(attachment.locationId);
    assert.isTrue(
      Result.isFailure(yield* Effect.result(context.captureForRun({ threadId, runId: run.id }))),
    );
    yield* sink.write({
      events: [
        {
          id: EventId.make("fail-before-native-start"),
          threadId,
          occurredAt: now,
          type: "run.updated",
          payload: { ...run, status: "failed", completedAt: now },
        },
      ],
    });
    const detachId = CommandId.make("detach-after-failed-start");
    yield* service.request({
      commandId: detachId,
      threadId,
      change: { type: "detach", attachmentId: attachment.id },
    });
    yield* service.execute(detachId);
    assert.equal((yield* store.operation(detachId))?.status, "ready");
    assert.deepEqual((yield* store.current(threadId))?.locations, []);
    assert.lengthOf((yield* threads.getThreadProjection(threadId)).runs, 1);
    assert.isNotNull(
      yield* context.captureForRun({ threadId, runId: RunId.make("recovered-context") }),
    );
  }).pipe(Effect.provide(harness.layer));
});

// Catches: an oversized legacy binding disappearing after failed conversion, making exact
// detach impossible, or a subdirectory binding replacing its canonical identity/baseline on retry.
it.effect("exposes the existing binding after failed discovery so it can be detached", () => {
  const harness = makeHarness();
  return Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const cwd = yield* fs.makeTempDirectoryScoped();
    const subdirectory = path.join(cwd, "nested");
    yield* fs.makeDirectory(subdirectory);
    harness.setCanonicalPath(subdirectory, cwd);
    const output = path.join(cwd, "extracted-source.txt");
    yield* fs.writeFileString(output, "Preserve existing source");
    const threads = yield* ThreadManagementService;
    const service = yield* ConversationLocationService;
    const store = yield* ConversationLocationStore;
    const context = yield* ConversationContextService;
    yield* threads.dispatch({
      type: "thread.create",
      commandId: CommandId.make("create-oversized-legacy"),
      threadId,
      projectId: ProjectId.make("project:existing-folder"),
      workspaceRoot: subdirectory,
      title: "Oversized legacy folder",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
    harness.setUnreadableInstructions(cwd);
    const commandId = CommandId.make("convert-oversized-legacy");
    yield* service.request({
      commandId,
      threadId,
      change: { type: "refresh" },
    });
    const failure = yield* Effect.flip(service.execute(commandId));
    assert.include(failure.message, "exceeded the folder limit");
    const failed = yield* service.read(threadId);
    assert.isNull(failed.desiredRevision);
    assert.isNull(failed.appliedRevision);
    assert.equal(failed.operations[0]?.status, "failed");
    assert.isNull(failed.operations[0]?.revision);
    assert.lengthOf(failed.attachments, 1);
    const existing = failed.attachments[0]!;
    assert.equal(existing.location.cwd, cwd);
    assert.equal(existing.attachment.role, "working");
    assert.equal(existing.attachment.projectId, "project:existing-folder");
    assert.isNotNull(existing.attachment.baselineId);
    assert.equal((yield* threads.getThreadProjection(threadId)).thread.workspaceRoot, subdirectory);
    assert.isNull(yield* store.current(threadId));
    yield* TestClock.adjust(Duration.seconds(1));
    yield* service.retry({ threadId, commandId });
    const retryFailure = yield* Effect.flip(service.execute(commandId));
    assert.include(retryFailure.message, "exceeded the folder limit");
    assert.deepEqual((yield* service.read(threadId)).attachments, failed.attachments);
    const refresh = CommandId.make("refresh-canonical-legacy");
    yield* service.request({ commandId: refresh, threadId, change: { type: "refresh" } });
    const refreshFailure = yield* Effect.flip(service.execute(refresh));
    assert.include(refreshFailure.message, "exceeded the folder limit");
    assert.deepEqual((yield* service.read(threadId)).attachments, failed.attachments);
    assert.deepEqual(harness.baselinePaths, [cwd]);
    const readsBeforeDetach = [...harness.instructionPaths];
    yield* fs.remove(subdirectory, { recursive: true });
    harness.setMissingLocation(existing.location.id);
    const detach = CommandId.make("detach-oversized-legacy");
    yield* service.request({
      commandId: detach,
      threadId,
      change: { type: "detach", attachmentId: existing.attachment.id },
    });
    yield* service.execute(detach);
    assert.deepEqual(harness.instructionPaths, readsBeforeDetach);
    assert.lengthOf((yield* service.read(threadId)).attachments, 0);
    assert.deepEqual((yield* store.current(threadId))?.locations, []);
    assert.notEqual((yield* store.current(threadId))?.executionCwd, cwd);
    const history = yield* store.attachments(threadId, true);
    assert.lengthOf(history, 1);
    assert.isNotNull(history[0]?.detachedAt);
    assert.deepEqual({ ...history[0]!, detachedAt: null }, existing.attachment);
    const attach = CommandId.make("attach-narrow-reference");
    yield* service.request({
      commandId: attach,
      threadId,
      change: { type: "attach", role: "reference", source: { type: "path", cwd: "/reference" } },
    });
    yield* service.execute(attach);
    const next = yield* context.captureForRun({ threadId, runId: RunId.make("after-narrowing") });
    assert.deepEqual(
      next?.locations.map((entry) => entry.location.cwd),
      ["/reference"],
    );
    assert.equal(next?.locations[0]?.instructions[0]?.content, "First instruction");
    assert.deepEqual(harness.baselinePaths, [cwd]);
    assert.equal(yield* fs.readFileString(output), "Preserve existing source");
  }).pipe(Effect.provide(harness.layer));
});

// Catches: retrying a failed conversion after legacy handoff loses the new bound worktree,
// reuses the old attachment/baseline identity, or publishes its instructions as empty on detach.
it.effect("preserves a legacy handoff made after failed location conversion", () => {
  const harness = makeHarness();
  return Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const oldCwd = yield* fs.makeTempDirectoryScoped();
    const worktree = yield* fs.makeTempDirectoryScoped();
    for (const cwd of [oldCwd, worktree])
      yield* fs.writeFileString(path.join(cwd, "source.txt"), cwd);
    const threads = yield* ThreadManagementService;
    const service = yield* ConversationLocationService;
    const store = yield* ConversationLocationStore;
    const context = yield* ConversationContextService;
    yield* threads.dispatch({
      type: "thread.create",
      commandId: CommandId.make("create-before-handoff"),
      threadId,
      projectId: ProjectId.make("project:existing-folder"),
      workspaceRoot: oldCwd,
      title: "Legacy handoff",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
    harness.setUnreadableInstructions(oldCwd);
    const commandId = CommandId.make("convert-before-handoff");
    yield* service.request({
      commandId,
      threadId,
      change: { type: "refresh" },
    });
    yield* Effect.flip(service.execute(commandId));
    const original = (yield* service.read(threadId)).attachments[0]!;
    // The supported legacy handoff uses this metadata command while current() is null.
    yield* threads.dispatch({
      type: "thread.metadata.update",
      commandId: CommandId.make("legacy-handoff-after-failure"),
      threadId,
      branch: "topic",
      worktreePath: worktree,
      workspaceRoot: worktree,
      expectedWorktreePath: null,
    });
    yield* service.retry({ threadId, commandId });
    yield* Effect.flip(service.execute(commandId));
    const preserved = yield* service.read(threadId);
    assert.lengthOf(preserved.attachments, 2);
    const moved = preserved.attachments.find((entry) => entry.location.cwd === worktree)!;
    assert.equal(moved.attachment.worktreePath, worktree);
    assert.notEqual(moved.attachment.id, original.attachment.id);
    assert.isNotNull(moved.attachment.baselineId);
    assert.notEqual(moved.attachment.baselineId, original.attachment.baselineId);
    assert.isNull(preserved.desiredRevision);
    assert.isNull(preserved.appliedRevision);
    assert.equal((yield* threads.getThreadProjection(threadId)).thread.workspaceRoot, worktree);
    yield* service.retry({ threadId, commandId });
    yield* Effect.flip(service.execute(commandId));
    assert.deepEqual((yield* service.read(threadId)).attachments, preserved.attachments);
    assert.deepEqual(harness.baselinePaths, [oldCwd, worktree]);
    const oldReads = harness.instructionPaths.filter((cwd) => cwd === oldCwd).length;
    const detach = CommandId.make("detach-old-root-after-handoff");
    harness.setUnreadableInstructions(worktree);
    yield* service.request({
      commandId: detach,
      threadId,
      change: { type: "detach", attachmentId: original.attachment.id },
    });
    const failure = yield* Effect.flip(service.execute(detach));
    assert.include(failure.message, "exceeded the folder limit");
    assert.isNull(yield* store.current(threadId));
    assert.deepEqual((yield* service.read(threadId)).attachments, preserved.attachments);
    assert.equal((yield* store.operation(detach))?.status, "failed");
    assert.isNull((yield* store.operation(detach))?.revision);
    assert.equal(harness.instructionPaths.filter((cwd) => cwd === oldCwd).length, oldReads);
    harness.setReadableInstructions(worktree);
    yield* service.retry({ threadId, commandId: detach });
    yield* service.execute(detach);
    assert.equal(harness.instructionPaths.filter((cwd) => cwd === oldCwd).length, oldReads);
    const current = (yield* store.current(threadId))!;
    assert.deepEqual(
      current.locations.map((entry) => entry.location.cwd),
      [worktree],
    );
    assert.equal(current.locations[0]?.baselineId, moved.attachment.baselineId);
    assert.equal(current.locations[0]?.instructions[0]?.content, "First instruction");
    const history = yield* store.attachments(threadId, true);
    const previous = history.find((entry) => entry.id === original.attachment.id)!;
    assert.isNotNull(previous.detachedAt);
    assert.deepEqual({ ...previous, detachedAt: null }, original.attachment);
    assert.deepEqual(
      history.find((entry) => entry.id === moved.attachment.id),
      moved.attachment,
    );
    assert.deepEqual(harness.baselinePaths, [oldCwd, worktree]);
    const next = yield* context.captureForRun({ threadId, runId: RunId.make("after-handoff") });
    assert.deepEqual(
      next?.locations.map((entry) => entry.location.cwd),
      [worktree],
    );
    for (const cwd of [oldCwd, worktree])
      assert.equal(yield* fs.readFileString(path.join(cwd, "source.txt")), cwd);
  }).pipe(Effect.provide(harness.layer));
});

// Catches: a folder attached earlier, whose instructions cannot be read, blocking a narrow attach
// or prepare, being passed off as a folder without rules, or failing the thread's next turn.
it.effect("attaches and prepares beside a location whose instructions cannot be read", () => {
  const harness = makeHarness({ preparedPaths: new Map([["topic", "/prepared"]]) });
  return Effect.gen(function* () {
    const oversized = yield* (yield* FileSystem.FileSystem).makeTempDirectoryScoped();
    const threads = yield* ThreadManagementService;
    const service = yield* ConversationLocationService;
    const store = yield* ConversationLocationStore;
    const context = yield* ConversationContextService;
    yield* threads.dispatch({
      type: "thread.create",
      commandId: CommandId.make("create-beside-oversized"),
      threadId,
      projectId: ProjectId.make("project:existing-folder"),
      workspaceRoot: oversized,
      title: "Oversized folder",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      createdBy: "user",
      creationSource: "web",
    });
    const apply = Effect.fnUntraced(function* (id: string, change: ConversationLocationChange) {
      const commandId = CommandId.make(id);
      yield* service.request({ commandId, threadId, change });
      yield* service.execute(commandId);
      return (yield* store.current(threadId))!;
    });
    const summary = (snapshot: ConversationContextSnapshot | null) =>
      snapshot?.locations.map((entry) => [
        entry.location.cwd,
        entry.instructions.map(({ content }) => content),
        entry.instructionsError !== undefined,
      ]);

    harness.setUnreadableInstructions(oversized);
    const attached = yield* apply("attach-narrow", {
      type: "attach",
      role: "reference",
      source: { type: "path", cwd: "/reference" },
    });
    assert.deepEqual(summary(attached), [
      [oversized, [], true],
      ["/reference", ["First instruction"], false],
    ]);
    assert.include(formatConversationContext(attached), "exceeded the folder limit");
    const prepared = yield* apply("prepare-narrow", {
      type: "prepare",
      sourceLocationId: LocationId.make("/reference"),
      branch: "topic",
    });
    assert.deepEqual(summary(prepared)?.at(-1), ["/prepared", ["First instruction"], false]);
    assert.deepEqual(
      summary(yield* context.captureForRun({ threadId, runId: RunId.make("still-oversized") })),
      summary(prepared),
    );

    harness.setReadableInstructions(oversized);
    const recovered = yield* context.captureForRun({ threadId, runId: RunId.make("recovered") });
    assert.deepEqual(summary(recovered)?.[0], [oversized, ["First instruction"], false]);

    // A folder that outgrew the limits later keeps the instructions already recorded for it,
    // however many turns start before it can be read again.
    harness.setUnreadableInstructions(oversized);
    for (const run of ["outgrown", "still-outgrown"]) {
      const stale = yield* context.captureForRun({ threadId, runId: RunId.make(run) });
      assert.deepEqual(summary(stale)?.[0], [oversized, ["First instruction"], true]);
      assert.include(formatConversationContext(stale!), "may be out of date");
    }
    const second = yield* apply("attach-second", {
      type: "attach",
      role: "reference",
      source: { type: "path", cwd: "/second" },
    });
    assert.deepEqual(summary(second)?.[0], [oversized, ["First instruction"], true]);

    // The requested location itself must still be readable.
    harness.setUnreadableInstructions("/third");
    const failure = yield* apply("attach-unreadable", {
      type: "attach",
      role: "reference",
      source: { type: "path", cwd: "/third" },
    }).pipe(Effect.flip);
    assert.include(failure.message, "exceeded the folder limit");
    assert.equal((yield* store.current(threadId))?.revision, second.revision);
  }).pipe(Effect.provide(harness.layer));
});

// Catches: failed setup losing its pinned retry identity, rerunning the active directory's setup,
// or detaching a location erasing the conversation's retained attachment history.
it.effect(
  "preserves the old binding and retries preparation before publishing a new context",
  () => {
    const harness = makeHarness();
    return Effect.gen(function* () {
      const existingCwd = yield* (yield* FileSystem.FileSystem).makeTempDirectoryScoped();
      const threads = yield* ThreadManagementService;
      const service = yield* ConversationLocationService;
      const store = yield* ConversationLocationStore;
      yield* threads.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create-locations"),
        threadId,
        createdBy: "user",
        creationSource: "web",
        projectId: ProjectId.make("project:existing-repository"),
        workspaceRoot: existingCwd,
        title: "Locations",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
      });
      const reference = CommandId.make("reference");
      yield* service.request({
        commandId: reference,
        threadId,
        change: { type: "attach", role: "reference", source: { type: "path", cwd: "/reference" } },
      });
      yield* service.execute(reference);
      assert.deepEqual(harness.baselinePaths, [existingCwd]);
      assert.deepEqual(
        harness.preparations.map((entry) => entry.source),
        [{ type: "reference", path: "/reference" }],
      );
      assert.equal((yield* store.current(threadId))?.locations.length, 2);
      // Reference attachments have no source baseline, but still need repository identity in Workspace.
      const attachedReference = (yield* service.read(threadId)).attachments.find(
        ({ attachment }) => attachment.id === reference,
      );
      assert.equal(attachedReference?.repository?.canonicalKey, "forge.example/team/project");

      const commandId = CommandId.make("prepare");
      yield* service.request({
        commandId,
        threadId,
        change: { type: "prepare", sourceLocationId: LocationId.make("/reference") },
      });
      assert.isTrue(Result.isFailure(yield* Effect.result(service.execute(commandId))));
      assert.equal((yield* store.operation(commandId))?.preparation?.baseCommit, "pinned-base");
      assert.equal((yield* store.current(threadId))?.revision, 1);
      yield* service.retry({ commandId, threadId });
      yield* service.execute(commandId);
      assert.deepInclude(harness.preparations.at(-1)?.source, {
        knownPath: "/prepared",
        pinnedCommit: "pinned-base",
        remoteName: "upstream",
      });
      assert.equal((yield* store.current(threadId))?.locations.length, 3);
      yield* service.execute(commandId);
      assert.equal(harness.preparations.length, 3);

      harness.setMissingLocation(LocationId.make("/reference"));
      harness.setMissingLocation(LocationId.make(existingCwd));
      const detach = CommandId.make("detach-reference");
      yield* service.request({
        commandId: detach,
        threadId,
        change: { type: "detach", attachmentId: reference },
      });
      yield* service.execute(detach);
      assert.equal((yield* store.attachments(threadId)).length, 2);
      assert.equal((yield* store.attachments(threadId, true)).length, 3);
      assert.equal((yield* store.snapshot(threadId, 1))?.locations.length, 2);
      const retainedId = ThreadId.make("expired-worktree-thread");
      yield* threads.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create-expired"),
        threadId: retainedId,
        projectId: null,
        workspaceRoot: `${existingCwd}/removed`,
        title: "Expired location",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      const refresh = CommandId.make("refresh-expired");
      yield* service.request({
        commandId: refresh,
        threadId: retainedId,
        change: { type: "refresh" },
      });
      yield* service.execute(refresh);
      assert.deepEqual((yield* store.current(retainedId))?.locations, []);
    }).pipe(Effect.provide(harness.layer));
  },
);

// Catches: resuming a run with today's instructions instead of its captured context.
it.effect("binds exact instructions per run", () => {
  const harness = makeHarness();
  return Effect.gen(function* () {
    const existingCwd = yield* (yield* FileSystem.FileSystem).makeTempDirectoryScoped();
    const threads = yield* ThreadManagementService;
    const service = yield* ConversationLocationService;
    const store = yield* ConversationLocationStore;
    const context = yield* ConversationContextService;
    yield* threads.dispatch({
      type: "thread.create",
      commandId: CommandId.make("create-context"),
      threadId,
      createdBy: "user",
      creationSource: "web",
      projectId: ProjectId.make("project:existing-repository"),
      workspaceRoot: existingCwd,
      title: "Context",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
    });
    const commandId = CommandId.make("capture-context");
    yield* service.request({ commandId, threadId, change: { type: "refresh" } });
    yield* service.execute(commandId);
    const runId = RunId.make("first-run");
    const first = yield* context.captureForRun({ threadId, runId });
    harness.setInstruction("Changed instruction");
    assert.deepEqual(yield* context.captureForRun({ threadId, runId }), first);
    const next = yield* context.captureForRun({ threadId, runId: RunId.make("next-run") });
    assert.equal(next?.revision, 2);
    assert.equal(next?.locations[0]?.instructions[0]?.content, "Changed instruction");
    assert.equal(
      (yield* store.forRun(threadId, runId))?.locations[0]?.instructions[0]?.content,
      "First instruction",
    );
  }).pipe(Effect.provide(harness.layer));
});

// Records the deferred source run as a running provider turn, as a live turn calling the location tool.
const runSourceTurn = Effect.gen(function* () {
  const threads = yield* ThreadManagementService;
  const sink = yield* EventSinkV2;
  const projection = yield* threads.getThreadProjection(threadId);
  const source = projection.runs.at(-1)!;
  const providerThread = projection.providerThreads.find(
    (entry) => entry.id === source.providerThreadId,
  )!;
  const attempt = projection.attempts.find((entry) => entry.id === source.activeAttemptId)!;
  const now = yield* DateTime.now;
  const providerTurnId = ProviderTurnId.make(`active-turn:${source.id}`);
  const events = [
    {
      type: "thread.metadata-updated",
      payload: { ...projection.thread, activeProviderThreadId: providerThread.id },
    },
    { type: "run.updated", payload: { ...source, status: "running", startedAt: now } },
    {
      type: "provider-session.attached",
      driver: providerThread.driver,
      providerInstanceId: providerThread.providerInstanceId,
      payload: {
        id: ProviderSessionId.make("active-session"),
        driver: providerThread.driver,
        providerInstanceId: providerThread.providerInstanceId,
        status: "running",
        cwd: projection.thread.workspaceRoot ?? "/workspace",
        model: projection.thread.modelSelection.model,
        capabilities: CodexProviderCapabilities,
        createdAt: now,
        updatedAt: now,
        lastError: null,
      },
    },
    {
      type: "provider-thread.updated",
      payload: {
        ...providerThread,
        status: "active",
        providerSessionId: ProviderSessionId.make("active-session"),
        nativeThreadRef: {
          driver: providerThread.driver,
          nativeId: "native-conversation",
          strength: "strong",
        },
      },
    },
    {
      type: "run-attempt.updated",
      payload: { ...attempt, status: "running", providerTurnId },
    },
    {
      type: "provider-turn.updated",
      payload: {
        id: providerTurnId,
        providerThreadId: providerThread.id,
        nodeId: source.rootNodeId!,
        runAttemptId: attempt.id,
        nativeTurnRef: null,
        ordinal: projection.providerTurns.length + 1,
        status: "running",
        startedAt: now,
        completedAt: null,
      },
    },
  ] as const;
  yield* sink.write({
    events: events.map((event, index) => ({
      ...event,
      id: EventId.make(`start-active:${source.id}:${index}`),
      threadId,
      occurredAt: now,
    })),
  });
  return source.id;
});

// Catches location tool calls interrupting one another, or same-turn edits and instructions lacking a run binding.
it.effect("attaches and prepares locations through MCP while the original run stays active", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const root = yield* fs.realPath(yield* fs.makeTempDirectoryScoped());
    const repo = path.join(root, "repo");
    const existing = path.join(root, "existing");
    const reference = path.join(root, "reference");
    const preparedPaths = new Map([
      ["one", path.join(root, "one")],
      ["two", path.join(root, "two")],
    ]);
    const git = Effect.fn("ConversationLocationService.test.git")(
      function* (cwd: string, args: ReadonlyArray<string>) {
        const driver = yield* GitVcsDriver;
        return (yield* driver.execute({
          operation: "locations test",
          cwd,
          args: [
            "-c",
            "user.name=Locations Test",
            "-c",
            "user.email=locations@example.test",
            "-c",
            "commit.gpgsign=false",
            ...args,
          ],
        })).stdout.trim();
      },
      Effect.provide(
        gitLayer.pipe(Layer.provide(configLayer(process.cwd(), { prefix: "locations-git-" }))),
      ),
    );
    yield* fs.makeDirectory(repo);
    yield* fs.makeDirectory(existing);
    yield* fs.makeDirectory(reference);
    yield* git(repo, ["init", "-b", "main"]);
    yield* git(repo, ["commit", "--allow-empty", "-m", "initial"]);
    for (const [branch, cwd] of preparedPaths) {
      yield* git(repo, ["worktree", "add", "-b", branch, cwd]);
    }
    const harness = makeHarness({ preparedPaths, recordSources: true });
    yield* Effect.gen(function* () {
      const threads = yield* ThreadManagementService;
      const store = yield* ConversationLocationStore;
      const sources = yield* SourceLocationStore;
      const locations = yield* ConversationLocationService;
      const recording = yield* SourceRecordingService;
      yield* threads.dispatch({
        type: "thread.create",
        commandId: CommandId.make("mcp-create"),
        threadId,
        createdBy: "user",
        creationSource: "web",
        projectId: ProjectId.make("project:mcp"),
        workspaceRoot: existing,
        title: "MCP locations",
        modelSelection: antigravitySelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: "main",
        worktreePath: null,
      });
      yield* threads.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make("mcp-message"),
        threadId,
        messageId: MessageId.make("mcp-message"),
        text: "Work in two checkouts",
        attachments: [],
        dispatchMode: { type: "defer_start" },
        createdBy: "user",
        creationSource: "web",
      });
      const runId = yield* runSourceTurn;
      const outbox = yield* EffectOutboxV2;
      const workerId = "location-test";
      const applyNextLocation = Effect.gen(function* () {
        const next = yield* outbox.claimNext({ workerId });
        if (Option.isNone(next) || next.value.request.type !== "conversation.location.change")
          return yield* Effect.die("Expected a pending location effect");
        const overlapping = yield* outbox.claimNext({ workerId: "other-worker" });
        assert.isTrue(Option.isNone(overlapping));
        yield* locations.execute(next.value.request.operationId);
        yield* outbox.succeed({ effectId: next.value.id, workerId });
      });
      const caller = Layer.succeed(McpInvocationContext, {
        environmentId: EnvironmentId.make("locations-test"),
        requestNamespace: "session",
        thread: {
          threadId,
          providerInstanceId: antigravitySelection.instanceId,
          providerSessionId: "active-session",
        },
        client: undefined,
        capabilities: new Set(["orchestration", "worktree"] as const),
        issuedAt: 1,
      });
      const toolkit = yield* ConversationLocationsToolkit.pipe(
        Effect.provide(ConversationLocationsHandlersLive),
      );
      const change = (clientRequestId: string, input: ConversationLocationChange) =>
        toolkit.handle("t3_location_change", { clientRequestId, change: decodeJson(input) }).pipe(
          Stream.unwrap,
          Stream.runCollect,
          Effect.provide(caller),
          Effect.map((results) => results.at(-1)?.result),
        );
      const submit = Effect.fn("ConversationLocationService.test.submit")(function* (
        clientRequestId: string,
        input: ConversationLocationChange,
      ) {
        // Persist admission before draining the worker so the test needs no timing or polling.
        yield* locations.request({
          threadId,
          commandId: CommandId.make(
            `command:location:mcp:${encodeURIComponent(threadId)}:${clientRequestId}`,
          ),
          change: input,
        });
        return yield* change(clientRequestId, input).pipe(Effect.forkScoped);
      });
      yield* TestClock.adjust(Duration.seconds(1));
      const attaching = yield* submit("reference", {
        type: "attach",
        role: "reference",
        source: { type: "path", cwd: reference },
      });
      yield* applyNextLocation;
      const attached = yield* Fiber.join(attaching);
      assert.include(attached, { status: "ready", revision: 1, sourceRunId: runId });
      // This run had no locations when its initial checkpoint was captured.
      assert.isNull(yield* store.deliveredForRun(threadId, runId, 0));
      assert.include(
        attached && "context" in attached ? attached.context : "",
        "First instruction",
      );

      const preparing = yield* Effect.forEach(
        [...preparedPaths],
        ([branch]) =>
          submit(branch, {
            type: "prepare",
            source: { type: "path", cwd: repo },
            branch,
            ...(branch === "one" ? { sourceOnly: true } : {}),
          }),
        { concurrency: "unbounded" },
      );
      yield* applyNextLocation;
      yield* applyNextLocation;
      const prepared = yield* Effect.forEach(preparing, Fiber.join);
      for (const input of harness.preparations) {
        if (input.source.type !== "worktree") continue;
        assert.equal(input.runSetup !== false, input.source.branch !== "one");
      }
      // A replay is the same operation; its context is the one current when it replies.
      const replay = yield* change("one", {
        type: "prepare",
        source: { type: "path", cwd: repo },
        branch: "one",
        sourceOnly: true,
      });
      assert.include(replay, { contextRevision: 3 });
      assert.deepEqual(
        { ...replay, context: "", contextRevision: 0 },
        { ...prepared[0], context: "", contextRevision: 0 },
      );
      const snapshot = (yield* store.forRun(threadId, runId))!;
      assert.equal(snapshot.revision, 3);
      assert.sameMembers(
        prepared.map((result) => (result && "revision" in result ? result.revision : null)),
        [2, 3],
      );
      const run = yield* threads.getThreadProjection(threadId);
      assert.deepEqual(
        run.runs.map(({ id, status }) => ({ id, status })),
        [{ id: runId, status: "running" }],
      );
      assert.equal(run.thread.workspaceRoot, snapshot.executionCwd);
      assert.equal(run.thread.projectId, "project:mcp");
      assert.isNull(run.thread.branch);
      assert.deepEqual(
        run.providerSessions.map(({ id, status }) => ({ id, status })),
        [{ id: ProviderSessionId.make("active-session"), status: "running" }],
      );
      for (const [index, [, cwd]] of [...preparedPaths].entries()) {
        const operation = prepared[index];
        assert.include(operation, { status: "ready", sourceRunId: runId });
        const context = operation && "context" in operation ? operation.context : "";
        assert.include(context, "First instruction");
        assert.include(context, path.join(cwd, "subtree"));
        assert.notInclude(context, "Subtree instructions");
        const entry = snapshot.locations.find(({ location }) => location.cwd === cwd)!;
        const instructions = yield* toolkit
          .handle("t3_location_instructions", {
            locationId: entry.location.id,
            path: "subtree/source.ts",
          })
          .pipe(Stream.unwrap, Stream.runCollect, Effect.provide(caller));
        assert.deepNestedInclude(instructions.at(-1)?.result, {
          revision: 3,
          "instructions[0].content": "Subtree instructions",
        });
        const baseline = (yield* sources.forRun(threadId, runId)).find(
          (item) => item.locationId === entry.location.id,
        );
        assert.isDefined(baseline?.snapshotCommit);
        yield* fs.writeFileString(path.join(cwd, "same-turn.txt"), "added after preparation");
      }
      yield* recording.capture({ threadId, runId });
      for (const entry of snapshot.locations.filter(({ location }) =>
        [...preparedPaths.values()].includes(location.cwd),
      )) {
        const history = yield* recording.read({ threadId, locationId: entry.location.id });
        const captured = history.events.find(
          ({ payload }) => payload.type === "checkpoint" && payload.runId === runId,
        );
        assert.isDefined(captured);
        if (captured?.payload.type !== "checkpoint") return yield* Effect.die("Missing checkpoint");
        assert.equal(
          yield* git(entry.location.cwd, [
            "show",
            `${captured.payload.snapshotCommit}:same-turn.txt`,
          ]),
          "added after preparation",
        );
      }

      // A panel change during the run is selected for later turns; its agent has not received it.
      const detached = snapshot.locations.find((entry) => entry.role === "reference")!;
      const detach = CommandId.make("panel-detach-during-run");
      yield* locations.request({
        commandId: detach,
        threadId,
        change: { type: "detach", attachmentId: detached.attachmentId },
      });
      yield* applyNextLocation;
      assert.include(yield* store.operation(detach), {
        status: "ready",
        revision: 4,
        sourceRunId: runId,
      });
      assert.include(yield* locations.read(threadId), { desiredRevision: 4, appliedRevision: 3 });
      assert.equal((yield* store.forRun(threadId, runId))?.revision, 3);
      const stillGiven = yield* toolkit
        .handle("t3_location_instructions", { locationId: detached.location.id, path: "." })
        .pipe(Stream.unwrap, Stream.runCollect, Effect.provide(caller));
      assert.include(stillGiven.at(-1)?.result, { revision: 3 });
      // A child requested by the same agent inherits its delivered context, too.
      const { runs } = yield* threads.getThreadRecords(threadId, ["runs"], { runIds: [runId] });
      yield* threads.dispatch({
        type: "delegated_task.enqueue",
        commandId: CommandId.make("enqueue-during-panel-change"),
        createdBy: "agent",
        creationSource: "mcp",
        parentThreadId: threadId,
        parentRunId: runId,
        parentNodeId: runs[0]!.rootNodeId!,
        task: "Read the reference",
        locationIds: [detached.location.id],
        requirements: { complexity: "standard", excludeFamilies: [], differentFromTaskIds: [] },
        runtimeMode: "full-access",
        interactionMode: "default",
      });
      assert.equal(
        (yield* threads.getThreadRecords(threadId, ["subagents"])).subagents.at(-1)
          ?.contextRevision,
        3,
      );

      // Reattaching the prepared path runs setup once even if two callers retry the same request.
      const cwd = preparedPaths.get("one")!;
      const finish = { type: "attach", role: "working", source: { type: "path", cwd } } as const;
      const before = harness.preparations.length;
      const first = yield* submit("setup-one", finish);
      const retry = yield* submit("setup-one", finish);
      yield* applyNextLocation;
      for (const result of [yield* Fiber.join(first), yield* Fiber.join(retry)]) {
        assert.include(result, { status: "ready" });
      }
      assert.equal(harness.preparations.length, before + 1);
      assert.deepEqual(harness.preparations.at(-1)?.source, { type: "directory", path: cwd });
      assert.notEqual(harness.preparations.at(-1)?.runSetup, false);

      // Catches: a named request recorded with a checkout path conflicting with its own retry
      // once the name resolves elsewhere, or a request for another repository passing as a retry.
      const oldAttach = yield* submit("named-before-upgrade", {
        type: "attach",
        role: "reference",
        source: { type: "path", cwd: reference },
      });
      yield* applyNextLocation;
      assert.include(yield* Fiber.join(oldAttach), { status: "ready" });
      const oldPrepare = {
        type: "prepare",
        source: { type: "path", cwd: repo },
        baseRef: "main",
        branch: "one",
      } as const;
      const preparedBefore = yield* submit("prepare-before-upgrade", oldPrepare);
      yield* applyNextLocation;
      assert.include(yield* Fiber.join(preparedBefore), { status: "ready" });
      const located: Array<string | undefined> = [];
      const named = (clientRequestId: string, input: Schema.Json) =>
        toolkit.handle("t3_location_change", { clientRequestId, change: input }).pipe(
          Stream.unwrap,
          Stream.runCollect,
          Effect.provide(caller),
          Effect.provideService(RepositoryCheckouts, {
            referenceSource: (name, recordedCwd) =>
              Effect.succeed(
                name === "team/app" && recordedCwd === reference
                  ? { type: "path" as const, cwd: reference }
                  : namedReferenceSource("/managed", name)!,
              ),
            locate: (_name, baseRef, recordedCwd) =>
              Effect.sync(() => {
                located.push(baseRef);
                return recordedCwd ?? "/elsewhere";
              }),
            refresh: () => Effect.void,
            notice: () => Effect.succeed(null),
          }),
          Effect.map((results) => results.at(-1)?.result),
        );
      const attachNamed = (name: string) =>
        named("named-before-upgrade", {
          type: "attach",
          role: "reference",
          source: { type: "repository", name },
        });
      const prepareNamed = (branch: string) =>
        named("prepare-before-upgrade", {
          type: "prepare",
          source: { type: "repository", name: "team/app" },
          baseRef: "main",
          branch,
        });
      assert.include(yield* attachNamed("team/app"), { status: "ready" });
      assert.include(yield* attachNamed("team/other"), { code: "orchestration_error" });
      assert.include(yield* prepareNamed("one"), { status: "ready" });
      assert.include(yield* prepareNamed("two"), { code: "orchestration_error" });
      assert.deepEqual(located, ["main", "main"]);
    }).pipe(Effect.provide(harness.layer));
  }).pipe(Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer))),
);

// Catches: a change whose revision is published but whose workspace switch was rejected
// replaying that rejection on every retry, so it stays failed and keeps file restore blocked;
// or its replay in a later run handing over the replaced context without that run's baselines.
it.effect("retries the workspace switch of a published change after it was rejected", () => {
  const harness = makeHarness();
  return Effect.gen(function* () {
    const folder = yield* (yield* FileSystem.FileSystem).makeTempDirectoryScoped();
    const threads = yield* ThreadManagementService;
    const sink = yield* EventSinkV2;
    const service = yield* ConversationLocationService;
    const store = yield* ConversationLocationStore;
    yield* threads.dispatch({
      type: "thread.create",
      commandId: CommandId.make("create-rejected-switch"),
      threadId,
      createdBy: "user",
      creationSource: "web",
      projectId: ProjectId.make("project:rejected-switch"),
      workspaceRoot: folder,
      title: "Rejected switch",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
    });
    const commandId = CommandId.make("attach-before-rejected-switch");
    const input = {
      commandId,
      threadId,
      change: { type: "attach", role: "reference", source: { type: "path", cwd: "/reference" } },
    } as const;
    const requested = yield* service.request(input);
    // A rejected command keeps its receipt, which every dispatch under the same ID replays.
    yield* sink.commitRejectedCommand({
      commandId: CommandId.make(`${commandId}:neutral:${requested.requestedAt}`),
      threadId,
      commandType: "thread.metadata.update",
      rejectedAt: yield* DateTime.now,
      error: "Workspace switch refused",
    });
    yield* Effect.flip(service.execute(commandId));
    const failed = (yield* service.read(threadId)).operations[0];
    assert.include(failed, { status: "failed", revision: 1 });
    assert.equal((yield* threads.getThreadProjection(threadId)).thread.workspaceRoot, folder);

    yield* TestClock.adjust(Duration.seconds(1));
    yield* service.retry({ threadId, commandId });
    yield* service.execute(commandId);
    assert.include(yield* store.operation(commandId), { status: "ready", revision: 1 });
    const current = (yield* store.current(threadId))!;
    assert.equal(current.revision, 1);
    assert.equal(
      (yield* threads.getThreadProjection(threadId)).thread.workspaceRoot,
      current.executionCwd,
    );

    const later = CommandId.make("attach-after-rejected-switch");
    yield* service.request({
      commandId: later,
      threadId,
      change: { type: "attach", role: "reference", source: { type: "path", cwd: "/later" } },
    });
    yield* service.execute(later);
    const laterRunId = RunId.make("run:later-turn");
    const replayed = yield* service.change(input, laterRunId);
    assert.include(replayed, { revision: 1, contextRevision: 2 });
    assert.include(replayed.context, "/later");
    assert.equal((yield* store.deliveredForRun(threadId, laterRunId))?.revision, 2);
    // The folder the conversation already worked in: once on conversion, once for the later run.
    assert.deepEqual(harness.baselinePaths, [folder, folder]);
  }).pipe(Effect.provide(harness.layer));
});

// Catches: a folder that became a Git repository blocking later turns and location changes,
// or leaving its folder attachment active beside the repository.
it.effect("continues a folder attachment as the repository initialized in it", () => {
  const harness = makeHarness();
  return Effect.gen(function* () {
    const folder = yield* (yield* FileSystem.FileSystem).makeTempDirectoryScoped();
    const threads = yield* ThreadManagementService;
    const service = yield* ConversationLocationService;
    const store = yield* ConversationLocationStore;
    const context = yield* ConversationContextService;
    yield* threads.dispatch({
      type: "thread.create",
      commandId: CommandId.make("create-folder"),
      threadId,
      createdBy: "user",
      creationSource: "web",
      projectId: null,
      workspaceRoot: folder,
      title: "Folder",
      modelSelection,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
    });
    const attachFolder = CommandId.make("attach-folder");
    yield* service.request({
      commandId: attachFolder,
      threadId,
      change: { type: "attach", role: "working", source: { type: "path", cwd: folder } },
    });
    yield* service.execute(attachFolder);
    harness.initializeRepository(folder);
    const repository = LocationId.make(`${folder}:repository`);
    const captured = yield* context.captureForRun({ threadId, runId: RunId.make("after-init") });
    assert.deepEqual(
      captured?.locations.map((entry) => entry.location.id),
      [repository],
    );
    const attachReference = CommandId.make("attach-after-init");
    yield* service.request({
      commandId: attachReference,
      threadId,
      change: { type: "attach", role: "reference", source: { type: "path", cwd: "/reference" } },
    });
    yield* service.execute(attachReference);
    assert.deepEqual(
      (yield* store.current(threadId))?.locations.map((entry) => entry.location.id),
      [repository, LocationId.make("/reference")],
    );
    const history = yield* store.attachments(threadId, true);
    assert.deepEqual(
      history.map((entry) => [entry.locationId, entry.detachedAt === null]),
      [
        [LocationId.make(folder), false],
        [repository, true],
        [LocationId.make("/reference"), true],
      ],
    );
  }).pipe(Effect.provide(harness.layer));
});

// Catches: expired worktrees disappearing from read() or failing to re-prepare with or without a reference.
it.effect(
  "lists expired working locations and prepares a fresh workspace while preserving history",
  () => {
    const harness = makeHarness({
      preparedPaths: new Map([
        ["first", "/prepared/first"],
        ["", "/prepared/fresh"],
      ]),
    });
    return Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const neutralDir = yield* fs.makeTempDirectoryScoped();
      const repoRoot = yield* fs.makeTempDirectoryScoped();
      harness.setCommonRepositoryRoot("/prepared/first", repoRoot);
      harness.setCommonRepositoryRoot("/prepared/fresh", repoRoot);
      const threads = yield* ThreadManagementService;
      const service = yield* ConversationLocationService;
      const store = yield* ConversationLocationStore;
      const sources = yield* SourceLocationStore;
      const context = yield* ConversationContextService;
      yield* threads.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create-expired-reprepare"),
        threadId,
        projectId: null,
        workspaceRoot: neutralDir,
        title: "Expired worktree re-prepare",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      const attachRef = CommandId.make("attach-ref-reprepare");
      yield* service.request({
        commandId: attachRef,
        threadId,
        change: { type: "attach", role: "reference", source: { type: "path", cwd: repoRoot } },
      });
      yield* service.execute(attachRef);
      const prepFirst = CommandId.make("prep-first-worktree");
      yield* service.request({
        commandId: prepFirst,
        threadId,
        change: {
          type: "prepare",
          sourceLocationId: LocationId.make(repoRoot),
          branch: "first",
        },
      });
      yield* service.execute(prepFirst);

      // Simulate retention expiry: source history is retained and the worktree directory is gone.
      const firstId = LocationId.make("/prepared/first");
      const firstStored = (yield* sources.get(firstId))!;
      yield* sources.setHealth({
        ...firstStored.health,
        state: "retained",
        checkedAt: "2026-12-25T10:00:00.000Z",
      });
      harness.setMissingLocation(firstId);

      // Even before a turn runs, read() classifies the expired working location as detached/expired.
      const beforeResume = yield* service.read(threadId);
      assert.deepEqual(
        beforeResume.attachments.map((entry) => [
          entry.location.id,
          entry.attachment.role,
          entry.attachment.detachedAt !== null,
        ]),
        [
          [LocationId.make(repoRoot), "reference", false],
          [firstId, "working", true],
        ],
      );

      // Resuming the conversation detaches the expired worktree from active context without error.
      const resumed = yield* context.captureForRun({ threadId, runId: RunId.make("resume-1") });
      assert.deepEqual(
        resumed?.locations.map((entry) => entry.location.id),
        [LocationId.make(repoRoot)],
      );
      const afterResume = yield* service.read(threadId);
      assert.deepEqual(
        afterResume.attachments.map((entry) => [
          entry.location.id,
          entry.attachment.detachedAt !== null,
        ]),
        [
          [LocationId.make(repoRoot), false],
          [firstId, true],
        ],
      );

      // Re-preparing by the expired location id prefers the attached reference and creates a fresh worktree.
      const prepFresh = CommandId.make("prep-fresh-worktree");
      yield* service.request({
        commandId: prepFresh,
        threadId,
        change: { type: "prepare", sourceLocationId: firstId },
      });
      yield* service.execute(prepFresh);

      const afterFresh = yield* service.read(threadId);
      assert.deepEqual(
        afterFresh.attachments.map((entry) => [
          entry.location.id,
          entry.attachment.role,
          entry.attachment.detachedAt === null,
        ]),
        [
          [LocationId.make(repoRoot), "reference", true],
          [LocationId.make("/prepared/fresh"), "working", true],
        ],
      );
      // Historical identity remains preserved in the attachment store.
      const history = yield* store.attachments(threadId, true);
      const historical = history.find((entry) => entry.locationId === firstId);
      assert.isNotNull(historical?.detachedAt);
    }).pipe(Effect.provide(harness.layer));
  },
);

// Catches: failing to re-prepare an expired working location when no reference is attached,
// or bypassing repository identity validation when the checkout path was replaced.
it.effect(
  "re-prepares an expired working location without a reference only when repository identity validates",
  () => {
    const harness = makeHarness({
      preparedPaths: new Map([["", "/prepared/no-ref-fresh"]]),
    });
    return Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const neutralDir = yield* fs.makeTempDirectoryScoped();
      const repoRoot = yield* fs.makeTempDirectoryScoped();
      const oldWorktree = yield* fs.makeTempDirectoryScoped();
      harness.setCommonRepositoryRoot(oldWorktree, repoRoot);
      harness.setCommonRepositoryRoot("/prepared/no-ref-fresh", repoRoot);
      const threads = yield* ThreadManagementService;
      const service = yield* ConversationLocationService;
      const sources = yield* SourceLocationStore;
      yield* threads.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create-no-ref-expired"),
        threadId,
        projectId: null,
        workspaceRoot: neutralDir,
        title: "Expired without reference",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      const attachWork = CommandId.make("attach-only-working");
      yield* service.request({
        commandId: attachWork,
        threadId,
        change: { type: "attach", role: "working", source: { type: "path", cwd: oldWorktree } },
      });
      yield* service.execute(attachWork);

      const oldId = LocationId.make(oldWorktree);
      const stored = (yield* sources.get(oldId))!;
      yield* sources.setHealth({
        ...stored.health,
        state: "retained",
        checkedAt: "2026-12-25T10:00:00.000Z",
      });
      harness.setMissingLocation(oldId);

      // Replaced repository at the same path must be rejected by validateRepository.
      harness.setInvalidRepository(oldId);
      const blocked = CommandId.make("prep-blocked-replaced");
      yield* service.request({
        commandId: blocked,
        threadId,
        change: { type: "prepare", sourceLocationId: oldId },
      });
      const error = yield* Effect.flip(service.execute(blocked));
      assert.include(error.message, "Fixture repository replaced");

      // When repository identity validates, re-preparing without a reference succeeds from repoRoot.
      harness.setInvalidRepository(oldId, false);
      const reprepare = CommandId.make("prep-no-ref-valid");
      yield* service.request({
        commandId: reprepare,
        threadId,
        change: { type: "prepare", sourceLocationId: oldId },
      });
      yield* service.execute(reprepare);

      const after = yield* service.read(threadId);
      assert.deepEqual(
        after.attachments.map((entry) => [
          entry.location.id,
          entry.attachment.role,
          entry.attachment.detachedAt === null,
        ]),
        [[LocationId.make("/prepared/no-ref-fresh"), "working", true]],
      );
    }).pipe(Effect.provide(harness.layer));
  },
);

it.effect(
  "matches a reference and expired worktree without forge identity across Btrfs identity transition",
  () => {
    const repoRoot = "/repos/local-only";
    const oldWorktree = "/worktrees/local-only-old";
    const freshWorktree = "/prepared/local-only-fresh";
    const harness = makeHarness({
      preparedPaths: new Map([["", freshWorktree]]),
      gitCommonDirectoryIdentities: new Map([
        [repoRoot, "42:12345:1700000000000"],
        [oldWorktree, "btrfs-9f8e7d6c:12345:1700000000000"],
        [freshWorktree, "btrfs-9f8e7d6c:12345:1700000000000"],
      ]),
    });
    harness.setCommonRepositoryRoot(oldWorktree, repoRoot);
    harness.setCommonRepositoryRoot(freshWorktree, repoRoot);
    return Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const neutralDir = yield* fs.makeTempDirectoryScoped();
      const threads = yield* ThreadManagementService;
      const service = yield* ConversationLocationService;
      const sources = yield* SourceLocationStore;
      yield* threads.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create-btrfs-expired"),
        threadId,
        projectId: null,
        workspaceRoot: neutralDir,
        title: "Expired across Btrfs transition",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      const attachRef = CommandId.make("attach-btrfs-ref");
      yield* service.request({
        commandId: attachRef,
        threadId,
        change: { type: "attach", role: "reference", source: { type: "path", cwd: repoRoot } },
      });
      yield* service.execute(attachRef);

      const attachWork = CommandId.make("attach-btrfs-work");
      yield* service.request({
        commandId: attachWork,
        threadId,
        change: { type: "attach", role: "working", source: { type: "path", cwd: oldWorktree } },
      });
      yield* service.execute(attachWork);

      const oldId = LocationId.make(oldWorktree);
      const stored = (yield* sources.get(oldId))!;
      yield* sources.setHealth({
        ...stored.health,
        state: "retained",
        checkedAt: "2026-12-25T10:00:00.000Z",
      });
      harness.setMissingLocation(oldId);

      assert.equal(yield* service.isExpiredLocationPrepare(threadId, oldId), true);
      assert.equal(
        yield* service.isExpiredLocationPrepare(threadId, LocationId.make(repoRoot)),
        true,
      );
      assert.equal(
        yield* service.isExpiredLocationPrepare(threadId, LocationId.make("/repos/unrelated")),
        false,
      );

      // Re-preparing from the expired worktree finds the legacy reference instead of calling
      // validateRepository on the expired location.
      harness.setInvalidRepository(oldId);
      const reprepare = CommandId.make("reprepare-btrfs-from-expired");
      yield* service.request({
        commandId: reprepare,
        threadId,
        change: { type: "prepare", sourceLocationId: oldId },
      });
      yield* service.execute(reprepare);

      // Once a fresh working location is active for the repository, it is no longer an expired re-prepare.
      assert.equal(yield* service.isExpiredLocationPrepare(threadId, oldId), false);
      assert.equal(
        yield* service.isExpiredLocationPrepare(threadId, LocationId.make(repoRoot)),
        false,
      );

      const after = yield* service.read(threadId);
      assert.deepEqual(
        after.attachments.map((entry) => [
          entry.location.id,
          entry.attachment.role,
          entry.attachment.detachedAt === null,
        ]),
        [
          [LocationId.make(repoRoot), "reference", true],
          [LocationId.make(freshWorktree), "working", true],
        ],
      );
    }).pipe(Effect.provide(harness.layer), Effect.provideService(HostProcess.Platform, "linux"));
  },
);

it.effect(
  "deduplicates expired worktrees across Btrfs identity transition while keeping separate clones of one remote distinct",
  () => {
    const cloneA = "/repos/clone-a";
    const cloneB = "/repos/clone-b";
    const worktreeALegacy = "/worktrees/clone-a-legacy";
    const worktreeABtrfs = "/worktrees/clone-a-btrfs";
    const worktreeB = "/worktrees/clone-b-wt";
    const harness = makeHarness({
      gitCommonDirectoryIdentities: new Map([
        [worktreeALegacy, "42:12345:1700000000000"],
        [worktreeABtrfs, "btrfs-9f8e7d6c:12345:1700000000000"],
        [worktreeB, "btrfs-9f8e7d6c:67890:1700000050000"],
      ]),
    });
    harness.setCommonRepositoryRoot(worktreeALegacy, cloneA);
    harness.setCommonRepositoryRoot(worktreeABtrfs, cloneA);
    harness.setCommonRepositoryRoot(worktreeB, cloneB);
    return Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const neutralDir = yield* fs.makeTempDirectoryScoped();
      const threads = yield* ThreadManagementService;
      const service = yield* ConversationLocationService;
      const sources = yield* SourceLocationStore;
      yield* threads.dispatch({
        type: "thread.create",
        commandId: CommandId.make("create-expired-dedupe"),
        threadId,
        projectId: null,
        workspaceRoot: neutralDir,
        title: "Expired clone dedupe",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: null,
        createdBy: "user",
        creationSource: "web",
      });
      for (const [index, cwd] of [worktreeALegacy, worktreeABtrfs, worktreeB].entries()) {
        const commandId = CommandId.make(`attach-exp-${index}`);
        yield* service.request({
          commandId,
          threadId,
          change: { type: "attach", role: "working", source: { type: "path", cwd } },
        });
        yield* service.execute(commandId);
        const locationId = LocationId.make(cwd);
        const stored = (yield* sources.get(locationId))!;
        yield* sources.setHealth({
          ...stored.health,
          state: "retained",
          checkedAt: `2026-12-25T10:0${index}:00.000Z`,
        });
        harness.setMissingLocation(locationId);
      }

      const result = yield* service.read(threadId);
      assert.deepEqual(
        result.attachments.map((entry) => entry.location.id),
        [LocationId.make(worktreeABtrfs), LocationId.make(worktreeB)],
      );
    }).pipe(Effect.provide(harness.layer), Effect.provideService(HostProcess.Platform, "linux"));
  },
);

const startManagedRead = Effect.fnUntraced(function* (root?: string) {
  const fixture = yield* makeFixture;
  const threads = yield* ThreadManagementService;
  const service = yield* ConversationLocationService;
  const store = yield* ConversationLocationStore;
  const context = yield* ConversationContextService;
  const source = yield* (yield* RepositoryCheckouts).referenceSource(REMOTE_URL);
  const attach = { type: "attach" as const, source, role: "reference" as const };
  const submit = (
    id: string,
    change: typeof attach | typeof ConversationLocationChange.Type = attach,
  ) =>
    Effect.gen(function* () {
      const commandId = CommandId.make(id);
      yield* service.request({ commandId, threadId, change });
      yield* service.execute(commandId);
      return (yield* service.operation(threadId, commandId))!;
    }).pipe(Effect.provideService(HostProcess.Environment, fixture.env));
  yield* threads.dispatch({
    type: "thread.create",
    commandId: CommandId.make("managed-create"),
    threadId,
    projectId: null,
    workspaceRoot: root ?? fixture.root,
    title: "Read",
    modelSelection,
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    createdBy: "user",
    creationSource: "web",
  });

  return { fixture, service, store, context, attach, submit };
});

const managedReadLayer = () =>
  makeHarness({ managedCheckout: "/unused", recordSources: true }).layer;

// A shared checkout can have different check times, branch names and offline state in each thread.
it.live(
  "keeps the active check when reattaching a pinned location by ID or path",
  () =>
    Effect.gen(function* () {
      const { fixture, store, submit } = yield* startManagedRead();
      const sha = yield* fixture.commit({ file: "shared" });
      yield* submit("initial");
      const parent = (yield* store.current(threadId))!;
      const original = parent.locations[0]!;
      const child = ThreadId.make("reader-before-rename");
      yield* inheritConversationLocations(
        store,
        yield* SourceLocationStore,
        { threadId, revision: parent.revision },
        child,
        parent.createdAt,
        fixture.root,
      );
      fixtureGit(fixture.upstream, "branch", "-m", "main", "trunk");
      const renamed = (yield* submit("renamed")).preparation!;
      assert.equal(renamed.cwd, original.location.cwd);
      assert.equal(renamed.managedReference?.branch, "trunk");
      assert.notEqual(renamed.managedReference?.checkedAt, original.managedReference?.checkedAt);
      yield* fixture.fs.writeFileString(
        fixture.path.join(fixture.root, "failure"),
        "ssh: Could not resolve hostname forge.test: failure\n",
      );
      const offline = (yield* submit("offline")).preparation!.managedReference!;
      assert.deepEqual(offline, { ...renamed.managedReference, offline: true, commitSha: sha });
      const connections = yield* fixture.connections;
      for (const source of [
        { type: "location", locationId: original.location.id },
        { type: "path", cwd: original.location.cwd },
      ] as const) {
        const result = yield* submit("reattach-" + source.type, {
          type: "attach",
          role: "reference",
          source,
        });
        assert.deepEqual(result.preparation?.managedReference, offline);
        const snapshot = (yield* store.current(threadId))!;
        assert.deepEqual(snapshot.locations[0]?.managedReference, offline);
        assert.deepEqual((yield* store.attachments(threadId))[0]?.managedReference, offline);
        assert.include(formatConversationContext(snapshot), "OFFLINE");
      }
      assert.equal(yield* fixture.connections, connections);
      assert.deepEqual(
        (yield* store.current(child))!.locations[0]?.managedReference,
        original.managedReference,
      );
    }).pipe(Effect.scoped, Effect.provide(managedReadLayer())),
  90_000,
);

// Discovery succeeded. A later index read must not silently drop a versioned rule.
it.live(
  "keeps the previous pin when the second index read fails or is incomplete",
  () =>
    Effect.gen(function* () {
      const { fixture, store, submit } = yield* startManagedRead();
      yield* fixture.commit({ "AGENTS.md": "first" });
      yield* submit("initial");
      const before = yield* store.current(threadId);
      // Only the listing knows instruction files; an imported one is looked up on its own.
      yield* fixture.commit({
        "AGENTS.md": "replacement",
        "CLAUDE.md": "@docs/rule.md",
        "docs/rule.md": "imported",
      });
      const execute = fixture.driver.execute;
      for (const fault of ["error", "exit", "truncated", "partial"] as const) {
        let discovered = false;
        const spy = vi.spyOn(fixture.driver, "execute").mockImplementation((input) => {
          if (input.operation === "conversation.instructions")
            return execute(input).pipe(
              Effect.tap((result) =>
                Effect.sync(() => {
                  discovered = result.stdout.includes("AGENTS.md");
                }),
              ),
            );
          if (input.operation !== "conversation.instructions.tracked") return execute(input);
          if (fault === "error" || fault === "exit")
            return execute({
              ...input,
              args: ["--git-dir", fixture.path.join(fixture.root, "missing"), "ls-files"],
              allowNonZeroExit: fault === "exit",
            });
          return execute(input).pipe(
            Effect.map((result) => ({
              ...result,
              stdout: fault === "partial" ? "AGENTS.md" : "",
              stdoutTruncated: fault === "truncated",
            })),
          );
        });
        const failure = yield* submit("replace-" + fault).pipe(
          Effect.flip,
          Effect.ensuring(Effect.sync(() => spy.mockRestore())),
        );
        assert.isTrue(discovered);
        assert.include(failure.message, "Cannot capture instructions");
        assert.deepEqual(yield* store.current(threadId), before);
      }
      yield* submit("success");
      assert.isTrue(
        (yield* store.current(threadId))!.locations[0]!.instructions.some(
          (rule) => rule.content === "imported",
        ),
      );
    }).pipe(Effect.scoped, Effect.provide(managedReadLayer())),
  90_000,
);

// Exercise the real Git store, source registry, instruction reader and durable
// snapshots together. Capture the target of writes at the preparation boundary.
it.live(
  "pins named reads across publication, offline checks and working recovery",
  () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const root = yield* fs.realPath(yield* fs.makeTempDirectoryScoped());
      const ordinary = path.join(root, "ordinary");
      yield* fs.makeDirectory(ordinary);
      fixtureGit(ordinary, "init", "-q", "-b", "main");
      fixtureGit(ordinary, "remote", "add", "origin", REMOTE_URL);
      const harness = makeHarness({
        managedCheckout: ordinary,
        recordSources: true,
        preparedPaths: new Map([["topic", ordinary]]),
      });
      yield* Effect.gen(function* () {
        const { fixture, service, store, context, attach, submit } = yield* startManagedRead(root);
        yield* Effect.gen(function* () {
          const first = yield* fixture.commit({
            "AGENTS.md": "rule a",
            "sub/AGENTS.md": "nested a",
            file: "a",
            ".gitignore": "cache/\n",
          });
          const initial = yield* submit("named-a");
          const a = initial.preparation!;
          assert.equal(a.managedReference?.commitSha, first);
          const snapshot = (yield* store.current(threadId))!;
          const original = snapshot.locations[0]!;
          assert.isTrue(original.instructions.some((x) => x.content === "nested a"));
          assert.include(formatConversationContext(snapshot), first);
          assert.equal(original.location.kind, "forge-mirror");
          assert.equal((yield* submit("read-unchanged")).preparation?.cwd, a.cwd);
          yield* fs.writeFileString(path.join(a.cwd, "AGENTS.override.md"), "untracked override");
          const refreshed = (yield* context.captureForRun({
            threadId,
            runId: RunId.make("managed-extra"),
          }))!;
          assert.isTrue(refreshed.locations[0]?.managedReference?.extraFiles);
          assert.isFalse(
            refreshed.locations[0]!.instructions.some((x) => x.content === "untracked override"),
          );
          const sibling = (yield* submit("named-clean")).preparation!;
          assert.notEqual(sibling.cwd, a.cwd);
          assert.equal(sibling.baseCommit, first);
          const second = yield* fixture.commit({ "AGENTS.md": "rule b", file: "b" });
          const b = (yield* submit("named-b")).preparation!;
          assert.equal(b.baseCommit, second);
          assert.equal(yield* fs.readFileString(path.join(a.cwd, "file")), "a");
          assert.equal(yield* fs.readFileString(path.join(b.cwd, "file")), "b");
          assert.equal((yield* store.current(threadId))!.locations.length, 1);
          assert.equal((yield* submit("named-a")).preparation!.cwd, a.cwd);
          assert.equal((yield* store.current(threadId))!.locations[0]!.location.cwd, b.cwd);
          const failure = path.join(fixture.root, "failure");
          yield* fs.writeFileString(
            failure,
            "ssh: Could not resolve hostname forge.test: failure\n",
          );
          const offline = (yield* submit("named-offline")).preparation!;
          assert.equal(offline.cwd, b.cwd);
          assert.isTrue(offline.managedReference?.offline);
          assert.equal(offline.managedReference?.checkedAt, b.managedReference?.checkedAt);
          assert.include(formatConversationContext((yield* store.current(threadId))!), "OFFLINE");
          yield* fs.writeFileString(failure, "Permission denied (publickey).\n");
          assert.include((yield* submit("denied").pipe(Effect.flip)).message, "denied");
          yield* fs.remove(failure);
          const selected = (yield* store.current(threadId))!.locations[0]!;
          assert.equal(selected.location.cwd, b.cwd);
          // Simulate expiration by removing this owned test worktree. No turn
          // has reconciled its missing attachment when a client asks to prepare.
          fixtureGit(b.cwd, "worktree", "remove", b.cwd);
          const expired = yield* service.read(threadId);
          assert.isTrue(expired.attachments.some((x) => x.attachment.managedReference?.expired));
          yield* submit("prepare-read", {
            type: "prepare",
            sourceLocationId: selected.location.id,
            baseRef: second,
            sourceOnly: true,
            branch: "topic",
          });
          const prepared = harness.preparations.at(-1)!;
          assert.equal(prepared.source.type, "worktree");
          if (prepared.source.type === "worktree")
            assert.equal(prepared.source.repositoryRoot, ordinary);
          assert.equal(fixtureGit(ordinary, "rev-parse", "--verify", second + "^{commit}"), second);
          assert.isFalse(
            (yield* store.current(threadId))!.locations.some((x) => x.location.cwd === b.cwd),
          );
          const latest = (yield* submit("read-again")).preparation!;
          assert.notEqual(latest.cwd, b.cwd);
          assert.equal(latest.baseCommit, second);

          const other = yield* submit("attach-other", {
            type: "attach",
            role: "reference",
            source: { type: "path", cwd: yield* fs.makeTempDirectoryScoped() },
          });
          fixtureGit(latest.cwd, "worktree", "remove", latest.cwd);
          yield* submit("detach-other", { type: "detach", attachmentId: other.attachmentId! });
          const remaining = (yield* store.current(threadId))!;
          assert.deepEqual(remaining.detachedMissingReferences, [latest.cwd]);
          assert.deepEqual(
            remaining.locations.map((entry) => entry.role),
            ["working"],
          );

          yield* fs.writeFileString(
            fixture.globalConfig,
            '[url "ssh://git@forge.test/"]\n\tinsteadOf = https://forge.test/\n',
          );
          const checkouts = yield* RepositoryCheckouts;
          yield* submit("https", {
            ...attach,
            source: yield* checkouts.referenceSource("https://forge.test/team/app.git"),
          });
          const parent = (yield* store.current(threadId))!;
          const childId = ThreadId.make("managed-child");
          yield* inheritConversationLocations(
            store,
            yield* SourceLocationStore,
            { threadId, revision: parent.revision },
            childId,
            parent.createdAt,
            root,
          );
          const third = yield* fixture.commit({ "AGENTS.md": "rule c" });
          yield* submit("ssh");
          const ssh = (yield* store.current(threadId))!;
          assert.deepEqual(
            ssh.locations.flatMap((entry) => entry.managedReference?.commitSha ?? []),
            [third],
          );
          assert.notInclude(formatConversationContext(ssh), "rule b");
          const inherited = formatConversationContext((yield* store.current(childId))!);
          assert.include(inherited, "forge.test/team/app");
          assert.include(inherited, second);
          assert.notInclude(inherited, "git@");
          yield* submit("different-port", {
            ...attach,
            source: yield* checkouts.referenceSource("ssh://git@forge.test:2222/team/app.git"),
          });
          const keys = (yield* store.current(threadId))!.locations.flatMap(
            (entry) => entry.managedRepositoryKey ?? [],
          );
          assert.deepEqual(keys.sort(), ["forge.test/team/app", "forge.test:2222/team/app"]);
        }).pipe(Effect.provideService(HostProcess.Environment, fixture.env));
      }).pipe(Effect.provide(harness.layer));
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  120_000,
);
