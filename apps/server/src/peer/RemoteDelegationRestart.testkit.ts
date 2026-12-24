import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- Isolated temporary homes owned by this test.
import * as NodeFSP from "node:fs/promises";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- Isolated temporary homes owned by this test.
import * as NodeOS from "node:os";
// oxlint-disable-next-line effecttsgo/node-builtin-import -- Isolated temporary homes owned by this test.
import * as NodePath from "node:path";
import { assert } from "@effect/vitest";
import {
  CommandId,
  MessageId,
  OrchestratorMcpDelegateTaskResult,
  OrchestratorMcpFailure,
  ProviderDriverKind,
  ServerProvider,
  ThreadId,
  type ExecutionEnvironmentDescriptor,
} from "@seszat/contracts";
import { publicT3McpToolName } from "@seszat/contracts/t3McpNaming";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import { McpSchema, McpServer } from "effect/ai";
import * as ProviderAdapter from "@seszat/provider-core/server/ProviderAdapter";
import { HttpClient } from "effect/http";
import * as SqlClient from "effect/sql/SqlClient";

import {
  type CapturedTurn,
  makeCapturingCodexAdapter,
} from "../../testkit/CapturingCodexAdapter.ts";
import { TEST_MODEL_SELECTION as modelSelection } from "../../testkit/PersistenceFixtures.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as ServerConfig from "../config.ts";
import { ConversationLocationService } from "../conversationLocations/ConversationLocationService.ts";
import { ServerEnvironmentIdentity } from "../environment/ServerEnvironment.ts";
import * as McpHttpServer from "../mcp/McpHttpServer.ts";
import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import * as CommandReceiptStore from "../orchestration-v2/CommandReceiptStore.ts";
import * as EffectWorker from "../orchestration-v2/EffectWorker.ts";
import * as ModelRouting from "../orchestration-v2/ModelRoutingService.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ProviderRuntimeRecoveryService from "../orchestration-v2/ProviderRuntimeRecoveryService.ts";
import * as ThreadLaunch from "../orchestration-v2/ThreadLaunchService.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProjectCloneTracker from "../project/ProjectCloneTracker.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ScheduledTaskService from "../scheduledTasks/ScheduledTaskService.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as HandoffTestkit from "./handoff/ThreadHandoff.testkit.ts";
import * as PeerForwarding from "./PeerForwarding.ts";
import * as PeerLinkRequests from "./PeerLinkRequests.ts";
import { descriptorOf, layerLinkingEnvironment } from "./PeerLinks.testkit.ts";
import { PeerMcpClient } from "./PeerMcpClient.ts";
import * as RemoteDelegation from "./RemoteDelegation.ts";
import { scratchFoldersIn } from "./RemoteDelegation.testkit.ts";

// Two whole engines, each with its own database, worker and model allocations, restarted while one
// works for the other. Only the provider and the wire between them are stand-ins.

const laptop = descriptorOf("environment-laptop", "Laptop");
const box = descriptorOf("environment-box", "Box", { runScopedThreadWait: true });
const { instanceId } = modelSelection;
const driver = ProviderDriverKind.make("codex");
const provider = Schema.decodeSync(ServerProvider)({
  instanceId,
  driver,
  enabled: true,
  installed: true,
  version: null,
  status: "ready",
  auth: { status: "authenticated" },
  checkedAt: "2026-09-08T00:00:00.000Z",
  supportsRepositoryFree: true,
  models: [
    {
      slug: modelSelection.model,
      name: "Box",
      isCustom: false,
      capabilities: { modelFamily: "openai" },
    },
  ],
});
export const decodeTask = Schema.decodeUnknownEffect(OrchestratorMcpDelegateTaskResult);

const mcpClient = McpSchema.McpServerClient.of({
  clientId: 1,
  protocolVersion: "2025-06-18",
  clientCapabilities: {},
  clientInfo: { name: "remote-restart", version: "1" },
  initializePayload: {
    protocolVersion: "2025-06-18",
    capabilities: {},
    clientInfo: { name: "remote-restart", version: "1" },
  },
  getClient: Effect.die("unused"),
});

export const eventually = <A, E, R>(
  what: string,
  check: Effect.Effect<A, E, R>,
  ready: (value: A) => boolean,
) =>
  check.pipe(
    Effect.flatMap((value) =>
      ready(value) ? Effect.succeed(value) : Effect.fail({ last: value } as const),
    ),
    Effect.retry({ times: 200, schedule: Schedule.spaced("25 millis") }),
    Effect.catch((last) => Effect.die(new Error(`Never saw ${what}: ${JSON.stringify(last)}`))),
  );

/** One engine's durable state and provider, which outlive its process. */
const makeHost = Effect.fn(function* (
  descriptor: ExecutionEnvironmentDescriptor,
  peer: (
    input: Parameters<PeerMcpClient["Service"]["call"]>[0],
  ) => Effect.Effect<unknown, OrchestratorMcpFailure>,
) {
  const directory = yield* Effect.acquireRelease(
    Effect.promise(() => NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "seszat-remote-restart-"))),
    (path) => Effect.promise(() => NodeFSP.rm(path, { recursive: true, force: true })),
  );
  const linking = Context.add(
    yield* Layer.build(layerLinkingEnvironment(descriptor)),
    PeerMcpClient,
    PeerMcpClient.of({
      call: (input) =>
        peer(input).pipe(
          Effect.flatMap((result) =>
            // oxlint-disable-next-line t3code/no-inline-schema-compile -- The requested tool supplies its decoder.
            Schema.decodeUnknownEffect(input.success)(result).pipe(Effect.orDie),
          ),
        ),
    }),
  );
  const turns = yield* Ref.make<ReadonlyArray<CapturedTurn>>([]);
  // Each turn runs until `finish`, so a restart can cut it.
  const held: Array<Deferred.Deferred<void>> = [];
  const state = { refuses: false };
  const adapter = makeCapturingCodexAdapter(turns, {
    response: "All done",
    modelSelection,
    holdTurn: Effect.gen(function* () {
      const release = yield* Deferred.make<void>();
      held.push(release);
      yield* Deferred.await(release);
    }),
  });
  return {
    descriptor,
    directory,
    /** While set, the provider loads no thread of a child, so its starts fail. */
    provider: state,
    /** Named again by each kill, which leaves the next process what was on disk at that moment. */
    database: { path: NodePath.join(directory, "engine-0.sqlite"), kills: 0 },
    linking,
    adapter: {
      ...adapter,
      openSession: (input: Parameters<typeof adapter.openSession>[0]) =>
        adapter.openSession(input).pipe(
          Effect.map((session) => {
            type Session = ProviderAdapter.ProviderAdapterSessionRuntime;
            const refusing = (threadId: ThreadId | null) =>
              state.refuses && threadId !== parentThreadId;
            const signedOut = new ProviderAdapter.ProviderAdapterProtocolError({
              driver,
              detail: "The provider is signed out.",
            });
            return {
              ...session,
              ensureThread: (thread: Parameters<Session["ensureThread"]>[0]) =>
                Effect.suspend((): ReturnType<Session["ensureThread"]> =>
                  refusing(thread.threadId) ? Effect.fail(signedOut) : session.ensureThread(thread),
                ),
              resumeThread: (thread: Parameters<Session["resumeThread"]>[0]) =>
                Effect.suspend((): ReturnType<Session["resumeThread"]> =>
                  refusing(thread.providerThread.appThreadId)
                    ? Effect.fail(signedOut)
                    : session.resumeThread(thread),
                ),
            };
          }),
        ),
    },
    turns: Ref.get(turns),
    /** The turns running now die with their process. */
    dropTurns: () => void held.splice(0),
    /** Ends every turn running now. */
    finish: Effect.suspend(() =>
      Effect.forEach(held.splice(0), (release) => Deferred.succeed(release, undefined)),
    ),
  };
});
export type Host = Effect.Success<ReturnType<typeof makeHost>>;

/** Starts the engine on its durable state, in the order the server's startup does. */
const boot = Effect.fn(function* (host: Host) {
  const process = yield* Scope.make();
  const worker = yield* Scope.make();
  const database = yield* Layer.build(
    SqlitePersistence.layerFromPath(host.database.path).pipe(
      Layer.provide(NodeServices.layer),
      Layer.orDie,
      Layer.fresh,
    ),
  ).pipe(Scope.provide(process));
  const layerDatabase = Layer.succeedContext(database);
  const layerProviders = Layer.mock(ProviderRegistry.ProviderRegistry)({
    getProviders: Effect.succeed([provider]),
  });
  const routing = ModelRouting.layer.pipe(
    Layer.provide(layerDatabase),
    Layer.provide(ServerConfig.layerTest(host.directory, host.directory)),
    Layer.provide(
      Layer.mock(ServerEnvironmentIdentity)({
        getEnvironmentId: Effect.succeed(host.descriptor.environmentId),
      }),
    ),
    Layer.provide(layerProviders),
    Layer.provide(
      Layer.succeed(
        HttpClient.HttpClient,
        HttpClient.make(() => Effect.die("Unexpected routing HTTP request")),
      ),
    ),
    Layer.provide(NodeServices.layer),
    Layer.orDie,
  );
  const settings = ProviderReplayHarness.enabledInstanceSettings({ driver, modelSelection });
  const layerOrchestrator = Layer.mergeAll(
    layerDatabase,
    ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layer), Layer.provide(layerDatabase)),
    ProviderReplayHarness.layerWithRegistry(
      { name: `remote-restart-${host.descriptor.label.toLowerCase()}` },
      ProviderAdapterRegistry.layerFromAdapters([host.adapter]),
      {
        databaseLayer: layerDatabase,
        // On the host's own disk, so a conversation keeps its folder across restarts.
        managedFolders: scratchFoldersIn(
          ServerConfig.layerTest(host.directory, host.directory).pipe(
            Layer.provide(NodeServices.layer),
          ),
        ),
        modelRoutingEffects: Layer.merge(routing, layerProviders),
        runEffectWorker: false,
        runContinuationWorker: true,
        continueThreadsAfterServerUpdate: true,
        settings,
      },
    ),
  );
  const layerThreads = ThreadManagement.layer.pipe(
    Layer.provide(routing),
    Layer.provide(CommandReceiptStore.layer.pipe(Layer.provide(layerDatabase))),
    Layer.provideMerge(Layer.merge(layerOrchestrator, ServerSettings.layerTest(settings))),
  );
  const layer = McpHttpServer.layerOrchestratorToolkit.pipe(
    Layer.provide(HandoffTestkit.layerUnused),
    Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
    Layer.provideMerge(
      RemoteDelegation.layer.pipe(
        Layer.provideMerge(PeerForwarding.layer),
        Layer.provideMerge(routing),
      ),
    ),
    Layer.provide(
      Layer.succeed(RemoteDelegation.FollowRetrySchedule, Schedule.spaced("50 millis")),
    ),
    Layer.provide(Layer.succeedContext(host.linking)),
    Layer.provide(Layer.mock(PeerLinkRequests.PeerLinkRequests)({})),
    Layer.provide(Layer.mock(ConversationLocationService)({})),
    Layer.provide(NodeCrypto.layer),
    Layer.provideMerge(layerThreads),
    Layer.provide(layerProviders),
    Layer.provide(Layer.mock(ProviderAdapterRegistry.ProviderAdapterRegistryV2)({})),
    Layer.provide(Layer.mock(ScheduledTaskService.ScheduledTaskService)({})),
    Layer.provide(Layer.mock(ProjectService.ProjectService)({})),
    Layer.provide(Layer.mock(ProjectCloneTracker.ProjectCloneTracker)({})),
    Layer.provide(Layer.mock(SecretRequests.SecretRequests)({})),
    Layer.provide(Layer.mock(ThreadLaunch.ThreadLaunchService)({})),
    Layer.provide(Layer.mock(GitVcsDriver.GitVcsDriver)({})),
    Layer.fresh,
  );
  const context = yield* Layer.build(layer).pipe(Scope.provide(process));
  const recovery = Context.get(
    context,
    ProviderRuntimeRecoveryService.ProviderRuntimeRecoveryService,
  );
  const orchestrator = Context.get(context, Orchestrator.OrchestratorV2);
  const remote = Context.get(context, RemoteDelegation.RemoteDelegation);
  const server = Context.get(context, McpServer.McpServer);
  yield* orchestrator.recover;
  yield* recovery.recover;
  yield* orchestrator.recoverDelegatedTasks;
  yield* orchestrator.resumeQueuedRuns;
  // Looks often, so work a test moves forward starts at once.
  yield* EffectWorker.runDaemonWithOptions({ livenessPollIntervalMs: 50 }).pipe(
    Effect.provide(context),
    Effect.forkIn(worker, { startImmediately: true }),
  );
  yield* remote.start().pipe(Scope.provide(worker));
  const gone = yield* Deferred.make<void>();
  return {
    /** Completed when the process ends, which drops the calls it was answering. */
    gone,
    sql: Context.get(database, SqlClient.SqlClient),
    orchestrator,
    routing: Context.get(context, ModelRouting.ModelRoutingService),
    call: (
      name: string,
      args: Record<string, unknown>,
      scope: McpInvocationContext.McpInvocationScope,
    ) =>
      server
        .callTool({ name: publicT3McpToolName(name), arguments: args })
        .pipe(
          Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
          Effect.provideService(McpSchema.McpServerClient, mcpClient),
          Effect.orDie,
        ),
    /** Ends the process: `update` as the server's own shutdown does, `kill` with nothing recorded. */
    stop: (how: "update" | "kill") =>
      Effect.gen(function* () {
        if (how === "kill") {
          const path = NodePath.join(host.directory, `engine-${++host.database.kills}.sqlite`);
          yield* Context.get(database, SqlClient.SqlClient)`VACUUM INTO ${path}`;
          host.database.path = path;
        }
        yield* Deferred.succeed(gone, undefined);
        host.dropTurns();
        yield* Scope.close(worker, Exit.void);
        if (how === "update") {
          yield* recovery.prepareForShutdown;
          yield* recovery.reconcile("shutdown");
        }
        yield* Scope.close(process, Exit.void);
      }),
  };
});
export type Engine = Effect.Success<ReturnType<typeof boot>>;

/** What runs on one side; a compatibility check can hand in another version's. */
export interface EngineVersion {
  readonly makeHost: typeof makeHost;
  readonly boot: typeof boot;
}
export const thisVersion: EngineVersion = { makeHost, boot };

const parentThreadId = ThreadId.make("thread:laptop-parent");
const parentScope: McpInvocationContext.McpInvocationScope = {
  environmentId: laptop.environmentId,
  requestNamespace: "provider-session:laptop-parent",
  thread: {
    threadId: parentThreadId,
    providerSessionId: "provider-session:laptop-parent",
    providerInstanceId: instanceId,
  },
  client: undefined,
  capabilities: new Set(["orchestration"]),
  issuedAt: 1,
};

/**
 * A laptop whose agent is mid-turn with a task running on the box. With `sameComputer` the laptop
 * runs the child too, and `box` names the laptop everywhere.
 */
export const delegated = Effect.fn(function* ({
  versions = { laptop: thisVersion, box: thisVersion },
  sameComputer = false,
  refuseFirstStart = false,
}: {
  readonly versions?: { readonly laptop: EngineVersion; readonly box: EngineVersion };
  readonly sameComputer?: boolean;
  readonly refuseFirstStart?: boolean;
} = {}) {
  const running: { laptop?: Engine | undefined; box?: Engine | undefined } = {};
  const engines = {
    get laptop() {
      return running.laptop;
    },
    get box() {
      return sameComputer ? running.laptop : running.box;
    },
  };
  const otherHost = yield* versions.box.makeHost(box, () => Effect.die("The box calls nobody"));
  const isolated = yield* Effect.context<never>();
  const laptopHost = yield* versions.laptop.makeHost(laptop, (input) =>
    Effect.gen(function* () {
      const there = engines.box;
      if (there === undefined)
        return yield* new OrchestratorMcpFailure({
          code: "orchestration_error",
          message: "The linked environment did not answer.",
        });
      const response = yield* (
        there
          .call(input.tool, input.arguments, {
            environmentId: box.environmentId,
            client: {
              sessionId: "link",
              label: "Laptop",
              linked: true,
              access: "full-access",
              ...(input.sender === undefined ? {} : { senderThread: input.sender }),
              narrowedTo: input.limits,
              ...(input.questionCursor === undefined
                ? {}
                : { questionCursor: input.questionCursor }),
            },
            thread: undefined,
            issuedAt: 1,
            capabilities: new Set(["orchestration"]),
            requestNamespace: "link",
          } as McpInvocationContext.McpInvocationScope)
          // A peer only receives the wire data.
          .pipe(
            Effect.updateContext((_: Context.Context<never>) => isolated),
            Effect.raceFirst(
              Deferred.await(there.gone).pipe(
                Effect.andThen(
                  new OrchestratorMcpFailure({
                    code: "orchestration_error",
                    message: "The connection dropped before the reply arrived.",
                  }),
                ),
              ),
            ),
          )
      );
      if (response.isError)
        return yield* new OrchestratorMcpFailure({
          code: "orchestration_error",
          message: JSON.stringify(response.content),
        });
      return response.structuredContent;
    }),
  );
  const boxHost = sameComputer ? laptopHost : otherHost;
  const start = (which: "laptop" | "box") =>
    Effect.gen(function* () {
      if (which === "box" && !sameComputer) running.box = yield* versions.box.boot(otherHost);
      else running.laptop = yield* versions.laptop.boot(laptopHost);
    });
  if (!sameComputer) yield* start("box");
  yield* start("laptop");
  yield* Effect.addFinalizer(() =>
    Effect.forEach(
      [running.laptop, running.box],
      (engine) => (engine === undefined ? Effect.void : engine.stop("kill")),
      { discard: true },
    ).pipe(Effect.orDie),
  );
  yield* engines.laptop!.orchestrator.dispatch({
    type: "thread.create",
    workspaceRoot: null,
    createdBy: "user",
    creationSource: "web",
    commandId: CommandId.make("command:create:laptop-parent"),
    threadId: parentThreadId,
    projectId: null,
    title: "Laptop parent",
    modelSelection,
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
  });
  /** The person's next message to the parent, whose turn then stays open so it can delegate. */
  const askParent = Effect.fn(function* (text: string) {
    yield* engines.laptop!.orchestrator.dispatch({
      type: "message.dispatch",
      commandId: CommandId.make(`command:${text}`),
      threadId: parentThreadId,
      messageId: MessageId.make(`message:${text}`),
      text,
      attachments: [],
      dispatchMode: { type: "queue_after_active" },
      createdBy: "user",
      creationSource: "web",
    });
    const reached = laptopHost.turns.pipe(
      Effect.map((all) =>
        all.some((turn) => turn.threadId === parentThreadId && turn.text.includes(text)),
      ),
    );
    // Whatever was ahead of it, such as a turn that a result woke, ends first.
    yield* eventually(
      `"${text}" at the provider`,
      reached.pipe(Effect.tap((there) => (there ? Effect.void : laptopHost.finish))),
      (there) => there,
    );
  });
  yield* askParent("Delegate this");
  const call = (name: string, args: Record<string, unknown>) =>
    Effect.suspend(() => engines.laptop!.call(name, args, parentScope));
  // Set before the task exists: its child can start before the call returns.
  boxHost.provider.refuses = refuseFirstStart;
  const task = yield* call("delegate_task", {
    ...(sameComputer ? {} : { environmentId: box.environmentId }),
    task: "Run the suite",
    complexity: "standard",
    clientRequestId: "suite",
  }).pipe(
    Effect.tap((result) =>
      Effect.sync(() => assert.isFalse(result.isError, JSON.stringify(result))),
    ),
    Effect.flatMap((result) => decodeTask(result.structuredContent)),
  );
  const parent = Effect.suspend(() =>
    engines.laptop!.orchestrator.getThreadProjection(parentThreadId),
  );
  const childId = sameComputer
    ? (yield* eventually("the child's thread", parent, ({ subagents }) =>
        subagents.some(({ id, childThreadId }) => id === task.taskId && childThreadId !== null),
      )).subagents.find(({ id }) => id === task.taskId)!.childThreadId!
    : task.remoteChild!.threadId;
  const child = Effect.suspend(() => engines.box!.orchestrator.getThreadProjection(childId));
  const childRunning = (text: string, count = 1) =>
    eventually(
      `"${text}" running on the box`,
      boxHost.turns,
      (all) =>
        all.filter((turn) => turn.threadId === childId && turn.text.includes(text)).length >= count,
    ).pipe(
      Effect.andThen(
        eventually("a running turn on the box", child, (projection) =>
          projection.providerTurns.some((turn) => turn.status === "running"),
        ),
      ),
    );
  if (!refuseFirstStart) yield* childRunning("Run the suite");
  const status = (taskId: string = task.taskId) =>
    call("task_status", { taskId }).pipe(
      Effect.flatMap((result) => decodeTask(result.structuredContent)),
    );
  const stop = (which: "laptop" | "box", how: "update" | "kill") =>
    Effect.gen(function* () {
      const name = sameComputer ? "laptop" : which;
      const engine = running[name]!;
      running[name] = undefined;
      yield* engine.stop(how);
    });
  return {
    task,
    childId,
    child,
    childRunning,
    status,
    call,
    boxHost,
    laptopHost,
    parent,
    onBox: Effect.suspend(() => Effect.succeed(engines.box!)),
    stop,
    start,
    askParent,
    /** The new coordinator of a host that stopped, or started, sharing model choices. */
    forgetAllocations: Effect.promise(async () => {
      for (const name of await NodeFSP.readdir(boxHost.directory, { recursive: true }))
        if (NodePath.basename(name).startsWith("model-routing.sqlite"))
          await NodeFSP.rm(NodePath.join(boxHost.directory, name));
    }),
    /** The task as its parent records it, once it has a result; reading it acknowledges nothing. */
    result: (taskId: string = task.taskId) =>
      eventually(
        "the task's result",
        parent.pipe(
          Effect.map(({ subagents }) => subagents.find((candidate) => candidate.id === taskId)),
        ),
        (seen) => seen?.result != null,
      ).pipe(Effect.map((seen) => seen!)),
    /**
     * Every prompt that handed the parent a result, whether it joined an open turn or woke one.
     * The parent is then in a turn of its own again, so it can go on delegating.
     */
    handedBack: Effect.gen(function* () {
      const read = parent.pipe(
        Effect.map(({ messages }) =>
          messages.filter((message) => message.delegatedCompletion !== undefined),
        ),
      );
      yield* eventually(
        "a result handed to the parent",
        laptopHost.finish.pipe(Effect.andThen(read)),
        (seen) => seen.length > 0,
      );
      yield* askParent("Go on");
      // A second one would follow at once.
      yield* Effect.sleep("500 millis");
      return yield* read;
    }),
    /** Waits for something on the box while running its delayed work now, such as a next try. */
    hurryUntil: <A, E, R>(
      what: string,
      check: Effect.Effect<A, E, R>,
      ready: (value: A) => boolean,
    ) =>
      eventually(
        what,
        Effect.suspend(
          () => engines.box!.sql`UPDATE orchestration_v2_effect_outbox
            SET available_at = created_at WHERE status = 'pending' AND available_at > created_at`,
        ).pipe(Effect.andThen(check)),
        ready,
      ),
  };
});
