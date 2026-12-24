import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  EnvironmentId,
  EventId,
  type ManagedPolicySummary,
  type ModelSelection,
  type OrchestrationV2AppThread,
  ProjectId,
  ProviderInstanceId,
  type RuntimeMode,
  type ServerProvider,
  ThreadId,
} from "@seszat/contracts";
import type { ProviderInstance } from "@seszat/provider-core/server/driver";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Redacted from "effect/Redacted";
import * as ProviderAdapter from "@seszat/provider-core/server/ProviderAdapter";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";

import * as ServerConfig from "../config.ts";
import { ServerEnvironmentIdentity } from "../environment/ServerEnvironment.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as OwnerInstructions from "./OwnerInstructions.ts";
import * as OwnerUsers from "./OwnerUsers.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import * as TaskFolderStore from "../workspace/TaskFolderStore.ts";
import * as ManagedPnpmStore from "../workspace/ManagedPnpmStore.ts";
import * as WorkspaceFolders from "../workspace/WorkspaceFolders.ts";
import * as ProjectStore from "./ProjectStore.ts";
import * as RuntimePolicy from "./RuntimePolicy.ts";
import * as ApplicationAgents from "./ApplicationAgents.ts";
import * as LocalGuidance from "./LocalGuidance.ts";
import * as AgentSourceControlEnvironment from "../sourceControl/AgentSourceControlEnvironment.ts";

const projectId = ProjectId.make("project:runtime-policy");
const providerInstanceId = ProviderInstanceId.make("codex");
const layerEnvironmentIdentity = Layer.succeed(ServerEnvironmentIdentity, {
  getEnvironmentId: Effect.succeed(EnvironmentId.make("home")),
});
const modelSelection = {
  instanceId: providerInstanceId,
  model: "gpt-5.5",
} satisfies ModelSelection;

function makeThread(input: {
  readonly now: DateTime.Utc;
  readonly worktreePath: string | null;
  readonly runtimeMode?: RuntimeMode;
}): OrchestrationV2AppThread {
  const threadId = ThreadId.make("thread:runtime-policy");
  return {
    createdBy: "user",
    creationSource: "web",
    id: threadId,
    projectId,
    title: "Runtime policy",
    providerInstanceId,
    modelSelection,
    runtimeMode: input.runtimeMode ?? "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: input.worktreePath,
    workspaceRoot: input.worktreePath ?? "/recorded-root",
    activeProviderThreadId: null,
    lineage: {
      parentThreadId: null,
      relationshipToParent: null,
      rootThreadId: threadId,
    },
    forkedFrom: null,
    createdAt: input.now,
    updatedAt: input.now,
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    lastVisitedAt: null,
    deletedAt: null,
  };
}

const grokInstanceId = ProviderInstanceId.make("grok");
const antigravityInstanceId = ProviderInstanceId.make("antigravity");
const supportedRuntimeModesByInstance = new Map<ProviderInstanceId, ReadonlyArray<RuntimeMode>>([
  [grokInstanceId, ["approval-required", "auto", "full-access"]],
  [antigravityInstanceId, ["approval-required", "auto-accept-edits", "full-access"]],
]);
const providerInstanceFor = (instanceId: ProviderInstanceId) =>
  ({
    snapshot: {
      getSnapshot: Effect.succeed({
        supportedRuntimeModes: supportedRuntimeModesByInstance.get(instanceId),
      } as ServerProvider),
    },
  }) as ProviderInstance;

const noWorkspace = { folders: [], extraRoots: [] };
const trackedWorkspace = {
  folders: [
    { name: "api", path: "/project-root/api", isGitRepository: true },
    { name: "docs", path: "/elsewhere/docs", isGitRepository: false },
  ],
  extraRoots: ["/elsewhere/docs"],
};

const layerWorkspaceFoldersTest = (onLookup?: () => void) =>
  Layer.succeed(
    WorkspaceFolders.WorkspaceFolders,
    WorkspaceFolders.WorkspaceFolders.of({
      forThread(input) {
        onLookup?.();
        return Effect.succeed(input.worktreePath === null ? trackedWorkspace : noWorkspace);
      },
      submodules: () => Effect.succeed([]),
      list: () => Effect.succeed({ folders: [] }),
      scan: () =>
        Effect.succeed({
          workspaceRoot: "/project-root",
          isGitRepository: false,
          codeWorkspaceFile: null,
          folders: [],
        }),
    }),
  );

function seededProjectStoreLayer(
  trackedFolders: ReadonlyArray<{ readonly name: string; readonly path: string }> = [],
) {
  const database = SqlitePersistence.layerMemory;
  const store = ProjectStore.layer.pipe(Layer.provide(database));
  return Layer.effect(
    ProjectStore.ProjectStoreV2,
    Effect.gen(function* () {
      const projects = yield* ProjectStore.ProjectStoreV2;
      yield* projects.apply({
        sequence: 1,
        eventId: EventId.make("event:runtime-policy:project"),
        type: "project.created",
        aggregateKind: "project",
        aggregateId: projectId,
        occurredAt: "2026-06-21T00:00:00.000Z",
        commandId: null,
        causationEventId: null,
        correlationId: null,
        metadata: {},
        payload: {
          projectId,
          title: "Project",
          workspaceRoot: "/project-root",
          defaultModelSelection: null,
          scripts: [],
          trackedFolders: [...trackedFolders],
          createdAt: "2026-06-21T00:00:00.000Z",
          updatedAt: "2026-06-21T00:00:00.000Z",
        },
      });
      return projects;
    }),
  ).pipe(Layer.provide(store), Layer.provideMerge(database), Layer.orDie);
}

const layerServerConfig = ServerConfig.layerTest(process.cwd(), { prefix: "runtime-policy-" }).pipe(
  Layer.provideMerge(NodeServices.layer),
  Layer.orDie,
);

const layerWithPolicy = (
  policy?: ManagedPolicySummary,
  options?: {
    readonly workspaceFolders?: Layer.Layer<WorkspaceFolders.WorkspaceFolders>;
    readonly agentEnvironment?: Layer.Layer<AgentSourceControlEnvironment.AgentSourceControlEnvironment>;
    readonly pnpmStore?: Layer.Layer<ManagedPnpmStore.ManagedPnpmStore>;
    readonly settings?: Parameters<typeof ServerSettings.layerTest>[0];
    readonly trackedFolders?: ReadonlyArray<{ readonly name: string; readonly path: string }>;
    readonly ownerUsers?: Layer.Layer<OwnerUsers.OwnerUsers>;
  },
) =>
  RuntimePolicy.layer.pipe(
    Layer.provide(ServerSettings.layerTest(options?.settings ?? {}, policy)),
    Layer.provide(options?.agentEnvironment ?? AgentSourceControlEnvironment.layerNone),
    Layer.provide(options?.pnpmStore ?? ManagedPnpmStore.layerNone),
    Layer.provide(layerEnvironmentIdentity),
    Layer.provide(
      Layer.mock(OwnerInstructions.OwnerInstructions)({
        forOwner: () => Effect.undefined,
      }),
    ),
    Layer.provide(options?.workspaceFolders ?? layerWorkspaceFoldersTest()),
    Layer.provide(
      Layer.succeed(ProviderInstanceRegistry.ProviderInstanceRegistry, {
        getInstance: (instanceId) => Effect.succeed(providerInstanceFor(instanceId)),
        listInstances: Effect.succeed([]),
        listUnavailable: Effect.succeed([]),
        streamChanges: Stream.empty,
        subscribeChanges: Effect.never,
      }),
    ),
    Layer.provide(seededProjectStoreLayer(options?.trackedFolders)),
    Layer.provide(options?.ownerUsers ?? Layer.empty),
    Layer.provide(layerServerConfig),
  );

const layerTest = layerWithPolicy();

// The real folder resolution over a recorded task folder, for a project that tracks `/tracked/api`.
const layerTaskFolderDb = seededProjectStoreLayer([{ name: "api", path: "/tracked/api" }]);
const layerTaskFolderStore = TaskFolderStore.layer.pipe(
  Layer.provide(layerTaskFolderDb),
  Layer.provide(NodeServices.layer),
);
const layerRealGitDriver = GitVcsDriver.layer.pipe(
  Layer.provide(VcsProcess.layer),
  Layer.provide(
    ServerConfig.layerTest(process.cwd(), { prefix: "runtime-policy-" }).pipe(
      Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
    ),
  ),
);
const layerTaskFolderPolicy = layerWithPolicy(undefined, {
  trackedFolders: [{ name: "api", path: "/tracked/api" }],
  workspaceFolders: WorkspaceFolders.layer.pipe(
    Layer.provide(Layer.mergeAll(layerTaskFolderStore, layerRealGitDriver, layerTaskFolderDb)),
    Layer.provide(NodeServices.layer),
    Layer.orDie,
  ),
}).pipe(Layer.provideMerge(layerTaskFolderStore));

it.effect("resolves the checkpoint root without walking the workspace until turn start", () => {
  let lookups = 0;
  const workspaceFolders = layerWorkspaceFoldersTest(() => {
    lookups++;
  });
  return Effect.gen(function* () {
    const policy = yield* RuntimePolicy.RuntimePolicyV2;
    const thread = makeThread({ now: yield* DateTime.now, worktreePath: null });
    const checkpoint = yield* policy.resolve({ thread, modelSelection, includeWorkspace: false });
    assert.equal(lookups, 0);
    assert.equal(checkpoint.cwd, "/recorded-root");
    assert.isUndefined(checkpoint.workspace);
    const turn = yield* policy.resolve({ thread, modelSelection });
    assert.equal(lookups, 1);
    assert.equal(turn.cwd, checkpoint.cwd);
    assert.deepEqual(turn.workspace, trackedWorkspace);
  }).pipe(Effect.provide(layerWithPolicy(undefined, { workspaceFolders })));
});

it.effect(
  "hands a turn its checkout's forge variables, kept secret until an adapter reads them",
  () => {
    const checkouts: Array<string> = [];
    const agentEnvironment = Layer.succeed(
      AgentSourceControlEnvironment.AgentSourceControlEnvironment,
      AgentSourceControlEnvironment.AgentSourceControlEnvironment.of({
        forCheckout: (cwd) =>
          Effect.sync(() => {
            checkouts.push(cwd);
            return { GH_TOKEN: Redacted.make("work-token") };
          }),
      }),
    );
    return Effect.gen(function* () {
      const policy = yield* RuntimePolicy.RuntimePolicyV2;
      const thread = makeThread({ now: yield* DateTime.now, worktreePath: null });
      const checkpoint = yield* policy.resolve({ thread, modelSelection, includeWorkspace: false });
      assert.isUndefined(checkpoint.environment);
      const turn = yield* policy.resolve({ thread, modelSelection });
      assert.deepEqual(checkouts, ["/recorded-root"]);
      assert.notInclude(JSON.stringify(turn), "work-token");
      assert.equal(ProviderAdapter.runtimePolicyEnvironment(turn).GH_TOKEN, "work-token");
    }).pipe(Effect.provide(layerWithPolicy(undefined, { agentEnvironment })));
  },
);

it.effect("leaves a provider instance's own GitHub token in charge of its agents", () =>
  Effect.gen(function* () {
    const policy = yield* RuntimePolicy.RuntimePolicyV2;
    const thread = makeThread({ now: yield* DateTime.now, worktreePath: null });
    const turn = yield* policy.resolve({ thread, modelSelection });
    assert.isUndefined(turn.environment);
  }).pipe(
    Effect.provide(
      layerWithPolicy(undefined, {
        agentEnvironment: Layer.succeed(
          AgentSourceControlEnvironment.AgentSourceControlEnvironment,
          AgentSourceControlEnvironment.AgentSourceControlEnvironment.of({
            forCheckout: Effect.fn("test.forCheckout")(function* () {
              return yield* Effect.succeed({ GH_TOKEN: Redacted.make("work-token") });
            }),
          }),
        ),
        settings: {
          providerInstances: {
            [modelSelection.instanceId]: {
              driver: "codex",
              environment: [{ name: "GH_TOKEN", value: "instance-token", sensitive: true }],
            },
          },
        },
      }),
    ),
  ),
);

it.effect("gives agents the managed pnpm store unless their provider instance sets one", () => {
  const pnpmStore = Layer.mock(ManagedPnpmStore.ManagedPnpmStore)({
    forThread: ({ cwd }) => Effect.succeed({ pnpm_config_store_dir: `${cwd}/store` }),
  });
  const environment = Effect.gen(function* () {
    const policy = yield* RuntimePolicy.RuntimePolicyV2;
    const thread = makeThread({ now: yield* DateTime.now, worktreePath: "/worktree" });
    return ProviderAdapter.runtimePolicyEnvironment(
      yield* policy.resolve({ thread, modelSelection }),
    ).pnpm_config_store_dir;
  });
  return Effect.gen(function* () {
    assert.equal(
      yield* environment.pipe(Effect.provide(layerWithPolicy(undefined, { pnpmStore }))),
      "/worktree/store",
    );
    const settings = {
      providerInstances: {
        [modelSelection.instanceId]: {
          driver: "codex",
          environment: [{ name: "PNPM_CONFIG_STORE_DIR", value: "/data/pnpm", sensitive: false }],
        },
      },
    };
    assert.isUndefined(
      yield* environment.pipe(Effect.provide(layerWithPolicy(undefined, { pnpmStore, settings }))),
    );
  });
});

const tempVariables = (policy: ProviderAdapter.ProviderAdapterRuntimePolicy) => {
  const { TMPDIR, TMP, TEMP } = ProviderAdapter.runtimePolicyEnvironment(policy);
  return [TMPDIR, TMP, TEMP];
};

it.effect("gives each thread a private temporary directory that stays the same", () =>
  Effect.gen(function* () {
    const policy = yield* RuntimePolicy.RuntimePolicyV2;
    const { baseDir } = yield* ServerConfig.ServerConfig;
    const fs = yield* FileSystem.FileSystem;
    const thread = makeThread({ now: yield* DateTime.now, worktreePath: null });
    const child = { ...thread, id: ThreadId.make("thread:runtime-policy:child") };
    const read = yield* policy.resolve({ thread, modelSelection, includeTempDir: false });
    assert.isUndefined(read.tempDir);
    assert.isFalse(yield* fs.exists(`${baseDir}/tmp`));

    const [first, second] = yield* Effect.all(
      [
        policy.resolve({ thread, modelSelection }),
        policy.resolve({ thread: child, modelSelection }),
      ],
      { concurrency: "unbounded" },
    );
    const directory = first.tempDir ?? "";
    assert.match(directory.slice(baseDir.length), /^\/tmp\/[0-9a-f]{12}$/);
    assert.notEqual(second.tempDir, directory);
    assert.deepEqual(tempVariables(first), [directory, directory, directory]);
    // The provider session's reuse key must not split threads that share a process.
    assert.equal(
      ProviderAdapter.runtimePolicyEnvironmentKey(first),
      ProviderAdapter.runtimePolicyEnvironmentKey(second),
    );
    if (process.platform !== "win32") {
      assert.equal((yield* fs.stat(directory)).mode & 0o777, 0o700);
    }

    yield* fs.remove(directory, { recursive: true });
    assert.equal((yield* policy.resolve({ thread, modelSelection })).tempDir, directory);
    assert.isTrue(yield* fs.exists(directory));

    if (process.platform !== "win32") {
      yield* fs.remove(directory, { recursive: true });
      yield* fs.symlink(second.tempDir!, directory);
      assert.isUndefined((yield* policy.resolve({ thread, modelSelection })).tempDir);
    }
    yield* fs.remove(`${baseDir}/tmp`, { recursive: true });
    yield* fs.writeFileString(`${baseDir}/tmp`, "in the way");
    const unavailable = yield* policy.resolve({ thread, modelSelection });
    assert.deepEqual(tempVariables(unavailable), [undefined, undefined, undefined]);
  }).pipe(Effect.provide(layerWithPolicy().pipe(Layer.provideMerge(layerServerConfig)))),
);

it.effect("puts the temporary directory of an owner with their own user in their home", () => {
  const created: Array<string> = [];
  return Effect.gen(function* () {
    const policy = yield* RuntimePolicy.RuntimePolicyV2;
    const thread = {
      ...makeThread({ now: yield* DateTime.now, worktreePath: null }),
      ownerSubject: "anna",
    };
    const { tempDir } = yield* policy.resolve({ thread, modelSelection });
    assert.match(tempDir ?? "", /^\/home\/anna\/\.local\/share\/seszat\/tmp\/[0-9a-f]{12}$/);
    assert.deepEqual(created, [`anna ${tempDir}`]);
  }).pipe(
    Effect.provide(
      layerWithPolicy(undefined, {
        ownerUsers: Layer.mock(OwnerUsers.OwnerUsers)({
          configured: true,
          forOwner: () => Effect.succeed({ user: "anna", home: "/home/anna" }),
          ensurePrivateFolder: (owner, _root, folder) =>
            Effect.sync(() => void created.push(`${owner.user} ${folder}`)),
        }),
      }),
    ),
  );
});

it.effect("leaves a provider instance's own temporary directory alone", () =>
  Effect.gen(function* () {
    const policy = yield* RuntimePolicy.RuntimePolicyV2;
    const thread = makeThread({ now: yield* DateTime.now, worktreePath: null });
    assert.isUndefined((yield* policy.resolve({ thread, modelSelection })).tempDir);
  }).pipe(
    Effect.provide(
      layerWithPolicy(undefined, {
        settings: {
          providerInstances: {
            [modelSelection.instanceId]: {
              driver: "codex",
              environment: [{ name: "TMPDIR", value: "/big-disk/tmp", sensitive: false }],
            },
          },
        },
      }),
    ),
  ),
);

it.layer(layerTest)("RuntimePolicyV2", (it) => {
  it.effect("keeps the recorded directory when the catalogue points somewhere else", () =>
    Effect.gen(function* () {
      const policy = yield* RuntimePolicy.RuntimePolicyV2;
      const now = yield* DateTime.now;
      const resolved = yield* policy.resolve({
        thread: makeThread({ now, worktreePath: null }),
        modelSelection,
      });
      assert.equal(resolved.cwd, "/recorded-root");
    }),
  );
  it.effect("prefers a provisioned worktree over the project root", () =>
    Effect.gen(function* () {
      const policy = yield* RuntimePolicy.RuntimePolicyV2;
      const now = yield* DateTime.now;
      const resolved = yield* policy.resolve({
        thread: makeThread({ now, worktreePath: "/project-worktree" }),
        modelSelection,
      });
      assert.equal(resolved.cwd, "/project-worktree");
    }),
  );
  it.effect("resolves a repository-free conversation without a project", () =>
    Effect.gen(function* () {
      const policy = yield* RuntimePolicy.RuntimePolicyV2;
      const now = yield* DateTime.now;
      const resolved = yield* policy.resolve({
        thread: {
          ...makeThread({ now, worktreePath: null }),
          projectId: null,
          workspaceRoot: "/conversation",
        },
        modelSelection,
      });
      assert.equal(resolved.cwd, "/conversation");
    }),
  );
  it.effect("refuses an unknown historical location even when its project still exists", () =>
    Effect.gen(function* () {
      const policy = yield* RuntimePolicy.RuntimePolicyV2;
      const now = yield* DateTime.now;
      const error = yield* policy
        .resolve({
          thread: { ...makeThread({ now, worktreePath: null }), workspaceRoot: null },
          modelSelection,
        })
        .pipe(Effect.flip);
      assert.equal(error._tag, "RuntimePolicyResolveError");
    }),
  );

  it.effect("runs a mode the provider does not offer in Supervised", () =>
    Effect.gen(function* () {
      const policy = yield* RuntimePolicy.RuntimePolicyV2;
      const now = yield* DateTime.now;
      const modeFor = (instanceId: ProviderInstanceId, runtimeMode: RuntimeMode) =>
        policy
          .resolve({
            thread: makeThread({ now, worktreePath: null, runtimeMode }),
            modelSelection: { instanceId, model: "test-model" },
          })
          .pipe(Effect.map((resolved) => resolved.runtimeMode));

      assert.equal(yield* modeFor(grokInstanceId, "auto-accept-edits"), "approval-required");
      assert.equal(yield* modeFor(grokInstanceId, "auto"), "auto");
      assert.equal(yield* modeFor(grokInstanceId, "full-access"), "full-access");
      assert.equal(yield* modeFor(providerInstanceId, "auto-accept-edits"), "auto-accept-edits");
    }),
  );
});

it.layer(layerTaskFolderPolicy)("RuntimePolicyV2 in a task folder", (it) => {
  it.effect("reaches the task folder's worktrees, never the checkouts they were made from", () =>
    Effect.gen(function* () {
      const policy = yield* RuntimePolicy.RuntimePolicyV2;
      const taskFolders = yield* TaskFolderStore.TaskFolderStore;
      const worktreePath = "/worktrees/task/project-root";
      yield* taskFolders.put({
        root: "/worktrees/task",
        projectId,
        projectRoot: "/project-root",
        anchor: "/",
        projectPath: worktreePath,
        projectIsWorktree: true,
        repositories: [
          {
            repositoryPath: "/tracked/api",
            worktreePath: "/worktrees/task/tracked/api",
            name: "api",
          },
        ],
      });

      const { workspace } = yield* policy.resolve({
        thread: makeThread({ now: yield* DateTime.now, worktreePath }),
        modelSelection,
      });

      assert.deepEqual(
        { folders: workspace?.folders.map((folder) => folder.path), roots: workspace?.extraRoots },
        { folders: ["/worktrees/task/tracked/api"], roots: ["/worktrees/task/tracked/api"] },
      );
    }),
  );
});

it.layer(
  layerWithPolicy({
    organization: "Example Corp",
    lockedSettings: [],
    limits: { maxRuntimeMode: "auto-accept-edits" },
  }),
)("RuntimePolicyV2 under a runtime mode ceiling", (it) => {
  it.effect("refuses to start a turn above the ceiling, such as one resumed after a restart", () =>
    Effect.gen(function* () {
      const policy = yield* RuntimePolicy.RuntimePolicyV2;
      const now = yield* DateTime.now;
      const resolve = (runtimeMode: RuntimeMode) =>
        policy.resolve({
          thread: makeThread({ now, worktreePath: "/work", runtimeMode }),
          modelSelection,
        });

      const refused = yield* resolve("full-access").pipe(Effect.flip);
      assert.equal(refused._tag, "RuntimePolicyAboveCeilingError");
      assert.equal(
        refused.message,
        "Example Corp limits threads to Auto-accept edits. Switch this thread's mode to continue.",
      );
      const allowed = yield* resolve("auto-accept-edits");
      assert.equal(allowed.runtimeMode, "auto-accept-edits");
      assert.equal(allowed.maxRuntimeMode, "auto-accept-edits");
    }),
  );
});

const missing = new OwnerInstructions.OwnerInstructionsReadError({
  path: "/home/owner/.agents/people/owner.md",
  cause: new Error("ENOENT"),
});
const layerOwnerLibrary = RuntimePolicy.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      layerEnvironmentIdentity,
      AgentSourceControlEnvironment.layerNone,
      ManagedPnpmStore.layerNone,
      Layer.mock(WorkspaceFolders.WorkspaceFolders)({
        forThread: () => Effect.succeed({ folders: [], extraRoots: [] }),
      }),
      Layer.mock(ProviderInstanceRegistry.ProviderInstanceRegistry)({
        getInstance: () =>
          Effect.succeed({
            snapshot: {
              getSnapshot: Effect.succeed({ driver: "codex", enabled: true, installed: true }),
            },
          } as unknown as ProviderInstance),
      }),
      Layer.succeed(OwnerInstructions.OwnerInstructions, { forOwner: () => Effect.fail(missing) }),
      ServerSettings.layerTest(),
    ),
  ),
  Layer.provide(layerServerConfig),
  Layer.provideMerge(ApplicationAgents.layer),
  Layer.provideMerge(SqlitePersistence.layerMemory),
);

// Registering a library must immediately bypass both legacy sources, even for an unflagged caller.
it.effect("uses only the registered owner library and fails closed again on disconnect", () =>
  Effect.gen(function* () {
    const policy = yield* RuntimePolicy.RuntimePolicyV2;
    const apps = yield* ApplicationAgents.ApplicationAgents;
    const sql = yield* SqlClient.SqlClient;
    const ownerSubject = "owner";
    const thread = {
      id: ThreadId.make("thread:policy"),
      ownerSubject,
      workspaceRoot: "/workspace",
      runtimeMode: "approval-required",
      interactionMode: "default",
      lineage: {},
      deletedAt: null,
      archivedAt: null,
    } as OrchestrationV2AppThread;
    const input = {
      thread,
      modelSelection: { instanceId: providerInstanceId, model: "gpt-5.4" },
      ownerGuidance: true,
    };
    yield* LocalGuidance.edit(
      sql,
      ownerSubject,
      {
        instanceId: providerInstanceId,
        action: "save",
        kind: "instruction",
        name: "legacy",
        instructions: "Old rule",
      },
      "codex",
    );
    const legacy = yield* policy.resolve({ ...input, suppressOwnerInstructions: true });
    assert.include(legacy.localGuidance?.preview ?? "", "Old rule");
    const connection = apps.connection(
      "session",
      ownerSubject,
      () => Effect.die("unexpected dispatch"),
      ownerSubject,
    );
    const registered = yield* connection
      .register({ agentId: "library", instructions: "", turnContext: "owner", tools: [] })
      .pipe(
        Stream.mapEffect(() => policy.resolve(input)),
        Stream.runHead,
      );
    assert.equal(registered._tag, "Some");
    if (registered._tag === "Some") {
      assert.isUndefined(registered.value.ownerInstructions);
      assert.isUndefined(registered.value.localGuidance);
    }
    assert.equal(yield* Effect.flip(policy.resolve(input)), missing);
  }).pipe(Effect.provide(layerOwnerLibrary)),
);
