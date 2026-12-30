import * as SqlitePersistence from "../persistence/Sqlite.ts";
// oxlint-disable effecttsgo/node-builtin-import -- Isolated temporary homes owned by this test.
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  DEFAULT_SERVER_SETTINGS,
  CheckpointScopeId,
  EnvironmentId,
  MODEL_ROUTING_PATHS,
  ModelRoutingPolicy,
  type ServerSettings,
  ModelRoutingAllocationRequest,
  NodeId,
  ProviderDriverKind,
  ProviderInstanceId,
  RunId,
  ThreadId,
  ServerProvider,
  CommandId,
} from "@seszat/contracts";
import { expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Option from "effect/Option";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";
import { HttpClient, HttpClientResponse } from "effect/http";
import { openModelRoutingStore } from "@seszat/shared/modelRoutingStore";
import { ServerConfig, layerTest as configLayerTest } from "../config.ts";
import { ServerEnvironmentIdentity } from "../environment/ServerEnvironment.ts";
import { ProviderRegistry } from "../provider/ProviderRegistry.ts";
import {
  ModelRoutingService,
  ModelRoutingError,
  isModelRoutingWaiting,
  layer,
} from "./ModelRoutingService.ts";
import { EffectOutboxV2, layer as outboxLayer } from "./EffectOutbox.ts";
import { ProviderTurnStartRunStateMissingError } from "./ProviderTurnStartService.ts";
import {
  OrchestrationEffectExecutorV2,
  OrchestrationEffectWorkerV2,
  OrchestrationEffectExecutionError,
  layerWithOptions,
} from "./EffectWorker.ts";

const noHttp = Layer.succeed(
  HttpClient.HttpClient,
  HttpClient.make(() => Effect.die("Unexpected HTTP request during local routing")),
);
const json = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
const decodeAllocation = Schema.decodeUnknownSync(ModelRoutingAllocationRequest);
const decodePolicy = Schema.decodeSync(ModelRoutingPolicy);
const policy = Schema.decodeSync(ModelRoutingPolicy)({
  schemaVersion: 2,
  classes: Object.fromEntries(
    ["routine", "standard", "complex", "all_in"].map((tier) => [
      tier,
      { enabled: true, targets: [{ harness: "codex", model: "test-model" }] },
    ]),
  ),
});
const provider = Schema.decodeSync(ServerProvider)({
  instanceId: "local-codex",
  driver: "codex",
  enabled: true,
  installed: true,
  version: null,
  status: "ready",
  auth: { status: "authenticated", email: "test@example.com" },
  checkedAt: "2026-09-08T00:00:00.000Z",
  usageLimits: {
    checkedAt: "2026-09-08T00:00:00.000Z",
    windows: [
      {
        id: "weekly",
        kind: "weekly",
        label: "Week",
        usedPercent: 20,
        resetsAt: "2026-09-15T00:00:00.000Z",
      },
    ],
  },
  models: [
    {
      slug: "test-model",
      name: "Test",
      isCustom: false,
      capabilities: {
        modelFamily: "gpt",
        optionDescriptors: [{ type: "boolean", id: "fast", label: "Fast" }],
      },
    },
  ],
});
const threadChoice = {
  settings: {
    ...DEFAULT_SERVER_SETTINGS,
    providerInstances: { [provider.instanceId]: { driver: provider.driver, enabled: true } },
  },
  projectId: null,
  context: { repositoryFree: false, locationContext: false },
  pin: {
    instanceId: provider.instanceId,
    model: "test-model",
    options: [{ id: "fast", value: true }],
  },
};

it.effect("terminates malformed family exclusions for new and persisted allocations", () =>
  Effect.gen(function* () {
    const routing = yield* ModelRoutingService;
    const sql = yield* SqlClient.SqlClient;
    const request = {
      complexity: "standard",
      role: "reviewer",
      excludeFamilies: ["gpt-6.1"],
    } as const;
    yield* sql`INSERT INTO model_routing_allocations (execution_id, wire_execution_id, request_json)
      VALUES ('persisted-invalid-family', ${"f".repeat(64)}, ${json(request)})`;

    for (const executionId of ["new-invalid-family", "persisted-invalid-family"]) {
      const error = yield* routing.allocate({ ...request, executionId }).pipe(Effect.flip);
      expect(error).toMatchObject({
        _tag: "ModelRoutingError",
        retryable: false,
        message:
          "Excluded model families must be normalized identifiers such as openai or anthropic.",
      });
      expect(isModelRoutingWaiting(error)).toBe(false);
    }
    expect(yield* sql`SELECT execution_id, allocation_json FROM model_routing_allocations`).toEqual(
      [{ execution_id: "persisted-invalid-family", allocation_json: null }],
    );
  }).pipe(
    Effect.provide(
      layer.pipe(
        Layer.provideMerge(SqlitePersistence.layerMemory),
        Layer.provideMerge(configLayerTest("/test", { prefix: "seszat-invalid-family-" })),
        Layer.provide(
          Layer.mock(ServerEnvironmentIdentity)({
            getEnvironmentId: Effect.succeed(EnvironmentId.make("client-invalid-family")),
          }),
        ),
        Layer.provide(Layer.mock(ProviderRegistry)({ getProviders: Effect.succeed([provider]) })),
        Layer.provide(noHttp),
        Layer.provide(NodeServices.layer),
      ),
    ),
  ),
);

// Catches a user pick being replaced or rejected by the task palette, when a subscription window is full.
it.effect("uses the palette for delegation but keeps the user's exact thread model", () =>
  Effect.gen(function* () {
    const other = { ...provider, instanceId: ProviderInstanceId.make("another-account") };
    let snapshots: readonly ServerProvider[] = [other, provider];
    yield* Effect.gen(function* () {
      const routing = yield* ModelRoutingService;
      const parentSelection = threadChoice.pin;
      const request = { complexity: "standard", role: "implementer", parentSelection } as const;
      for (const complexity of ["routine", "standard", "complex", "all_in"] as const) {
        const decision = yield* routing.allocate({
          ...request,
          complexity,
          executionId: complexity,
        });
        expect(decision.selection).toEqual(parentSelection);
        yield* routing.release(decision.allocationId);
      }
      expect((yield* routing.getPolicy).document).toBeNull();
      const excluded = yield* routing
        .allocate({ ...request, executionId: "excluded", excludeFamilies: ["gpt"] })
        .pipe(Effect.flip);
      expect(excluded.retryable).toBe(false);
      const ambiguous = yield* routing
        .allocate({ role: "implementer", complexity: "standard", executionId: "ambiguous" })
        .pipe(Effect.flip);
      expect(ambiguous.retryable).toBe(false);
      const limited = [
        other,
        {
          ...provider,
          usageLimits: {
            checkedAt: provider.checkedAt,
            windows: [{ ...provider.usageLimits!.windows[0]!, usedPercent: 100, exhausted: true }],
          },
        },
      ];
      snapshots = limited;
      const exhausted = yield* routing
        .allocate({ ...request, executionId: "limited" })
        .pipe(Effect.flip);
      expect(isModelRoutingWaiting(exhausted)).toBe(true);
      snapshots = [other];
      const missing = yield* routing
        .allocate({ ...request, executionId: "limited" })
        .pipe(Effect.flip);
      expect(missing.retryable).toBe(false);
      expect((yield* routing.getState).allocations).toEqual([]);
      snapshots = [{ ...provider, models: [{ ...provider.models[0]!, capabilities: null }] }];
      const unclassified = {
        ...request,
        parentSelection: { instanceId: provider.instanceId, model: "test-model" },
      };
      const unknown = yield* routing.allocate({ ...unclassified, executionId: "unclassified" });
      expect(unknown.modelFamily).toBe("unknown");
      yield* routing.release(unknown.allocationId);
      const constrained = yield* routing
        .allocate({ ...unclassified, executionId: "unclassified-review", excludeFamilies: ["gpt"] })
        .pipe(Effect.flip);
      expect(constrained.retryable).toBe(false);
      snapshots = [other];
      const initial = yield* routing.publishPolicy({ expectedRevision: null, policy });
      const configured = yield* routing.allocate({ ...request, executionId: "configured" });
      expect(configured.selection).toEqual({
        instanceId: other.instanceId,
        model: "test-model",
        options: [],
      });
      snapshots = [other, provider];
      const manual = routing.checkThreadModel(threadChoice);
      expect(yield* manual).toEqual(parentSelection);
      snapshots = limited;
      expect(yield* manual).toEqual(parentSelection);

      // A schedule can name a model outside the palette even after the plan is spent.
      const pin = { ...parentSelection, model: "outside-standard" };
      const scheduled = routing.checkThreadModel({
        ...threadChoice,
        pin,
        context: { ...threadChoice.context, budgetCheckAt: Date.parse(provider.checkedAt) },
      });
      const spentPlan = (exhausted: boolean) => ({
        ...provider,
        models: [{ ...provider.models[0]!, slug: pin.model }],
        usageLimits: {
          checkedAt: provider.checkedAt,
          windows: [{ ...provider.usageLimits!.windows[0]!, usedPercent: 100, exhausted }],
        },
      });
      snapshots = [spentPlan(true)];
      expect((yield* scheduled.pipe(Effect.flip)).message).toContain("exhausted");
      snapshots = [spentPlan(false)]; // Paid credits remain.
      expect(yield* scheduled).toEqual(pin);

      snapshots = [other];
      expect((yield* manual.pipe(Effect.flip)).retryable).toBe(false);

      // An application thread must reject a policy's only choice if it cannot run that agent.
      const unsupported = { ...other, driver: ProviderDriverKind.make("opencode") };
      const job = {
        projectId: null,
        settings: {
          ...threadChoice.settings,
          providerInstances: {
            ...threadChoice.settings.providerInstances,
            [unsupported.instanceId]: { driver: unsupported.driver, enabled: true },
          },
        },
        complexity: "standard",
      } as const;
      const targets = [
        { harness: unsupported.driver, model: "test-model" },
        ...policy.classes.standard.targets,
      ];
      yield* routing.publishPolicy({
        expectedRevision: initial.document!.revision,
        policy: decodePolicy({
          ...policy,
          classes: { ...policy.classes, standard: { enabled: true, targets } },
        }),
      });
      snapshots = [unsupported];
      const application = routing
        .independent({ ...job, applicationAgent: true })
        .pipe(Effect.scoped);
      yield* application.pipe(Effect.flip);
      expect((yield* routing.independent(job).pipe(Effect.scoped)).selection.instanceId).toBe(
        unsupported.instanceId,
      );
      snapshots = [unsupported, provider];
      expect((yield* application).selection.instanceId).toBe(provider.instanceId);

      // Tet must start where the host's default permissions are ones its only provider lacks.
      const auto = { ...job, runtimeMode: "auto" } as const;
      snapshots = [{ ...provider, supportedRuntimeModes: ["approval-required", "full-access"] }];
      expect(
        (yield* routing.independent({ ...auto, applicationAgent: true }).pipe(Effect.scoped))
          .selection.instanceId,
      ).toBe(provider.instanceId);
      yield* routing.independent(auto).pipe(Effect.scoped, Effect.flip);

      // Tet must run on any current Codex, and an outdated one must say so before the first turn.
      snapshots = [{ ...provider, version: "0.180.0" }];
      expect((yield* application).selection.instanceId).toBe(provider.instanceId);
      snapshots = [{ ...provider, version: "0.176.0" }];
      expect((yield* application.pipe(Effect.flip)).message).toContain("Update it to 0.177.4");

      // A disabled application pool must never push a private request onto an ordinary account.
      const reserved = { ...other, applicationOnly: true };
      const applicationJob = (enabled: boolean) => ({
        ...job,
        applicationAgent: true,
        settings: {
          ...job.settings,
          providerInstances: {
            ...job.settings.providerInstances,
            [reserved.instanceId]: { driver: reserved.driver, enabled, applicationOnly: true },
          },
        },
      });
      snapshots = [provider, reserved];
      expect(
        (yield* routing.independent(applicationJob(true)).pipe(Effect.scoped)).selection.instanceId,
      ).toBe(reserved.instanceId);
      const refused = yield* routing
        .independent(applicationJob(false))
        .pipe(Effect.scoped, Effect.flip);
      expect(refused.message).toContain("No provider reserved for application agents");
      snapshots = [reserved];
      yield* routing.prepare(request).pipe(Effect.flip);
    }).pipe(
      Effect.provide(
        layer.pipe(
          Layer.provide(SqlitePersistence.layerMemory),
          Layer.provide(configLayerTest("/test", { prefix: "seszat-local-routing-" })),
          Layer.provide(
            Layer.mock(ServerEnvironmentIdentity)({
              getEnvironmentId: Effect.succeed(EnvironmentId.make("local-test")),
            }),
          ),
          Layer.provide(
            Layer.mock(ProviderRegistry)({ getProviders: Effect.sync(() => snapshots) }),
          ),
          Layer.provide(noHttp),
          Layer.provide(NodeServices.layer),
        ),
      ),
    );
  }),
);

// Catches a one-shot prompt being admitted to a model other than the host's ephemeral choice.
it.effect("admits a one-shot run only to the host's ephemeral text model", () =>
  Effect.gen(function* () {
    const routing = yield* ModelRoutingService;
    const generator = ProviderInstanceId.make("home-text");
    const settings: ServerSettings = {
      ...DEFAULT_SERVER_SETTINGS,
      textGenerators: {
        [generator]: {
          kind: "openaiCompatible",
          baseUrl: "https://text.test/v1",
          apiKey: "",
          enabled: true,
        },
      },
      textGenerationModelSelection: { instanceId: provider.instanceId, model: "test-model" },
      ephemeralModelSelection: { instanceId: generator, model: "luna" },
    };
    const run = (job: Partial<Parameters<typeof routing.independent>[0]> = {}) =>
      routing
        .independent({
          projectId: null,
          settings,
          ephemeral: new Set(),
          complexity: "standard",
          ...job,
        })
        .pipe(Effect.scoped);
    const admitted = { instanceId: generator, model: "luna", options: [] };
    expect((yield* run()).selection).toEqual(admitted);
    yield* run({ pin: { instanceId: generator, model: "other" } }).pipe(Effect.flip);
    // Cleared, it follows the text model, which cannot run tool-free here.
    yield* run({ settings: { ...settings, ephemeralModelSelection: null } }).pipe(Effect.flip);
    // With nothing chosen, one signed-in provider is enough even if the default names another.
    const subscription = yield* run({
      ephemeral: new Set([provider.instanceId]),
      settings: {
        ...settings,
        ephemeralModelSelection: null,
        textGenerationModelSelection: {
          instanceId: ProviderInstanceId.make("absent"),
          model: "absent-model",
        },
        providerInstances: { [provider.instanceId]: { driver: provider.driver, enabled: true } },
      },
    });
    expect(subscription.selection).toEqual({
      instanceId: provider.instanceId,
      model: "test-model",
      options: [],
    });

    const targeting = (model: string) =>
      decodePolicy({
        schemaVersion: 2,
        classes: Object.fromEntries(
          ["routine", "standard", "complex", "all_in"].map((tier) => [
            tier,
            { enabled: true, targets: [{ harness: "openaiCompatible", model }] },
          ]),
        ),
      });
    const unapproved = yield* routing.publishPolicy({
      expectedRevision: null,
      policy: targeting("other"),
    });
    yield* run().pipe(Effect.flip);
    yield* routing.publishPolicy({
      expectedRevision: unapproved.document!.revision,
      policy: targeting("luna"),
    });
    expect((yield* run()).selection).toEqual(admitted);
    expect((yield* routing.getState).allocations).toEqual([]);
  }).pipe(
    Effect.provide(
      layer.pipe(
        Layer.provide(SqlitePersistence.layerMemory),
        Layer.provide(configLayerTest("/test", { prefix: "seszat-ephemeral-routing-" })),
        Layer.provide(
          Layer.mock(ServerEnvironmentIdentity)({
            getEnvironmentId: Effect.succeed(EnvironmentId.make("local-test")),
          }),
        ),
        Layer.provide(Layer.mock(ProviderRegistry)({ getProviders: Effect.succeed([provider]) })),
        Layer.provide(noHttp),
        Layer.provide(NodeServices.layer),
      ),
    ),
  ),
);

// Catches a coordinator outage preventing an exact user selection from reaching its provider.
it.effect("consults the shared budget only for automatic allocation", () =>
  Effect.gen(function* () {
    const config = yield* ServerConfig;
    const tokenFile = NodePath.join(config.stateDir, "token");
    yield* Effect.promise(() => NodeFSP.writeFile(tokenFile, "test-token", { mode: 0o600 }));
    yield* Effect.promise(() =>
      NodeFSP.writeFile(
        NodePath.join(config.stateDir, "settings-sync.json"),
        json({ url: "http://127.0.0.1:1234", tokenFile }),
      ),
    );
    let requests = 0;
    const http = HttpClient.make((request) => {
      requests++;
      return Effect.succeed(
        HttpClientResponse.fromWeb(request, Response.json({}, { status: 503 })),
      );
    });
    yield* Effect.gen(function* () {
      const routing = yield* ModelRoutingService;
      const failure = yield* routing
        .allocate({ complexity: "standard", role: "implementer", executionId: "remote" })
        .pipe(Effect.flip);
      expect(isModelRoutingWaiting(failure)).toBe(true);
      expect(failure.message).toContain("503");
      const attempts = requests;
      expect(yield* routing.checkThreadModel(threadChoice)).toEqual(threadChoice.pin);
      expect(requests).toBe(attempts);
    }).pipe(Effect.provide(layer), Effect.provideService(HttpClient.HttpClient, http));
  }).pipe(
    Effect.provide(
      Layer.mergeAll(
        SqlitePersistence.layerMemory,
        configLayerTest("/test", { prefix: "seszat-remote-routing-" }),
        Layer.mock(ServerEnvironmentIdentity)({
          getEnvironmentId: Effect.succeed(EnvironmentId.make("remote-test")),
        }),
        Layer.mock(ProviderRegistry)({ getProviders: Effect.succeed([provider]) }),
      ).pipe(Layer.provideMerge(NodeServices.layer)),
    ),
  ),
);

// Catches a preferences-only connection still sending model choices to the shared service.
it.effect("keeps the model policy local when only preferences are shared", () =>
  Effect.gen(function* () {
    const config = yield* ServerConfig;
    yield* Effect.promise(() =>
      NodeFSP.writeFile(
        NodePath.join(config.stateDir, "settings-sync.json"),
        json({ url: "http://127.0.0.1:1234", tokenFile: "/missing", modelRouting: false }),
      ),
    );
    yield* Effect.gen(function* () {
      const routing = yield* ModelRoutingService;
      expect((yield* routing.getPolicy).document).toBeNull();
    }).pipe(Effect.provide(layer));
  }).pipe(
    Effect.provide(
      Layer.mergeAll(
        SqlitePersistence.layerMemory,
        configLayerTest("/test", { prefix: "seszat-preferences-only-" }),
        Layer.mock(ServerEnvironmentIdentity)({
          getEnvironmentId: Effect.succeed(EnvironmentId.make("preferences-only-test")),
        }),
        Layer.mock(ProviderRegistry)({ getProviders: Effect.succeed([provider]) }),
        noHttp,
      ).pipe(Layer.provideMerge(NodeServices.layer)),
    ),
  ),
);

/** A host whose restarts can move it between the shared coordinator and its own. */
const movingHost = Effect.gen(function* () {
  const directory = yield* Effect.acquireRelease(
    Effect.promise(() =>
      NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "seszat-routing-moved-")),
    ),
    (path) => Effect.promise(() => NodeFSP.rm(path, { recursive: true, force: true })),
  );
  const tokenFile = NodePath.join(directory, "token");
  const sharedStore = yield* Effect.acquireRelease(
    Effect.promise(() =>
      openModelRoutingStore({ dataDir: NodePath.join(directory, "shared") }),
    ),
    (store) => Effect.sync(() => store.close()),
  );
  sharedStore.writePolicy({
    environmentId: EnvironmentId.make("moved-test"),
    expectedRevision: null,
    policy,
  });
  const answer = (path: string, body: never) => {
    switch (path) {
      case MODEL_ROUTING_PATHS.policy:
        return sharedStore.readPolicy();
      case MODEL_ROUTING_PATHS.state:
        return sharedStore.readState(EnvironmentId.make("moved-test"));
      case MODEL_ROUTING_PATHS.allocations:
        return sharedStore.allocate(body);
      case MODEL_ROUTING_PATHS.confirmations:
        return sharedStore.confirm(body);
      case MODEL_ROUTING_PATHS.activity:
        return sharedStore.reportActivity(body);
      case MODEL_ROUTING_PATHS.settlements:
        return sharedStore.settle(body);
      default:
        return sharedStore.reconcile(body);
    }
  };
  const coordinator = Layer.succeed(
    HttpClient.HttpClient,
    HttpClient.make((request) =>
      Effect.sync(() => {
        const body =
          request.body._tag === "Uint8Array"
            ? JSON.parse(new TextDecoder().decode(request.body.body))
            : undefined;
        return HttpClientResponse.fromWeb(
          request,
          Response.json(answer(new URL(request.url).pathname, body as never)),
        );
      }),
    ),
  );
  const connect = (modelRouting: boolean) =>
    Effect.gen(function* () {
      const config = yield* ServerConfig;
      yield* Effect.promise(async () => {
        await NodeFSP.writeFile(tokenFile, "token");
        await NodeFSP.writeFile(
          NodePath.join(config.stateDir, "settings-sync.json"),
          json({ url: "http://127.0.0.1:1234", tokenFile, modelRouting }),
        );
      });
    });
  const deps = Layer.mergeAll(
    configLayerTest(directory, directory).pipe(Layer.provide(NodeServices.layer)),
    Layer.mock(ServerEnvironmentIdentity)({
      getEnvironmentId: Effect.succeed(EnvironmentId.make("moved-test")),
    }),
    Layer.mock(ProviderRegistry)({ getProviders: Effect.succeed([provider]) }),
    coordinator,
    NodeServices.layer,
  );
  const boot = () => Layer.fresh(layer.pipe(Layer.provide(deps)));
  const threadId = ThreadId.make("moved-child");
  const start = (allocationId: string, runId: string) =>
    Effect.flatMap(ModelRoutingService, (routing) =>
      routing.beforeStart({ allocationId, threadId, runId: RunId.make(runId) }),
    );
  /** One process of the host, on its durable state. */
  const run = <A, E>(
    coordinator: "shared" | "local",
    work: Effect.Effect<A, E, ModelRoutingService | SqlClient.SqlClient>,
  ) =>
    connect(coordinator === "shared").pipe(
      Effect.provide(deps),
      Effect.andThen(work.pipe(Effect.provide(boot()))),
    );
  const allocate = Effect.flatMap(ModelRoutingService, (routing) =>
    routing.allocate({ executionId: threadId, complexity: "standard", role: "implementer" }),
  );
  const open = Effect.flatMap(ModelRoutingService, (routing) =>
    Effect.map(routing.getState, ({ allocations }) =>
      allocations.map(({ allocationId, state }) => ({ allocationId, state })),
    ),
  );
  return { threadId, start, run, allocate, open };
});
/** One database for every process of the host in a test. */
const onOneDatabase = Effect.provide(
  SqlitePersistence.layerMemory.pipe(Layer.provide(NodeServices.layer)),
);

// seszat#fp2w: a restart that moved to another coordinator ended every open child, since the new
// coordinator had no record of the allocation and that read as settled.
it.effect.each(
  (["started", "admitted"] as const).flatMap((progress) => [
    { progress, from: "shared", to: "local" } as const,
    { progress, from: "local", to: "shared" } as const,
  ]),
)("keeps a child $progress under the $from coordinator when a restart moves it to the $to one", ({
  progress,
  from,
  to,
}) =>
  Effect.gen(function* () {
    const host = yield* movingHost;
    const { allocationId } = yield* host.run(
      from,
      host.allocate.pipe(
        Effect.tap((decision) =>
          progress === "started" ? host.start(decision.allocationId, "before") : Effect.void,
        ),
      ),
    );
    yield* host.run(
      to,
      Effect.gen(function* () {
        const routing = yield* ModelRoutingService;
        yield* host.start(allocationId, "after");
        yield* host.start(allocationId, "later");
        // The coordinator that did not choose this model counts nothing for it.
        expect(yield* host.open).toEqual([]);
        yield* routing.reconcile;
        // Closing it here is still final, whatever a coordinator knows.
        yield* routing.releaseExecution(host.threadId);
        expect((yield* host.start(allocationId, "late").pipe(Effect.flip)).message).toBe(
          "The child's model allocation is not available.",
        );
      }),
    );
    // Back at the first one, which still held it: the close reaches it too, and nothing revives it.
    yield* host.run(
      from,
      Effect.gen(function* () {
        const routing = yield* ModelRoutingService;
        expect(yield* host.open).toHaveLength(1);
        yield* routing.reconcile;
        expect(yield* host.open).toEqual([]);
        expect(yield* Effect.isFailure(host.start(allocationId, "revived"))).toBe(true);
      }),
    );
  }).pipe(onOneDatabase, Effect.scoped),
);

it.effect("counts a child once when its host moves away and back", () =>
  Effect.gen(function* () {
    const host = yield* movingHost;
    const { allocationId } = yield* host.run(
      "shared",
      host.allocate.pipe(Effect.tap((decision) => host.start(decision.allocationId, "first"))),
    );
    yield* host.run("local", host.start(allocationId, "second"));
    yield* host.run(
      "shared",
      Effect.gen(function* () {
        const routing = yield* ModelRoutingService;
        expect((yield* host.allocate).allocationId).toBe(allocationId);
        yield* host.start(allocationId, "third");
        expect(yield* host.open).toEqual([{ allocationId, state: "active" }]);
        // None of these runs is open any more, so the share it held is free again.
        yield* routing.reconcile;
        expect(yield* host.open).toEqual([{ allocationId, state: "idle" }]);
      }),
    );
  }).pipe(onOneDatabase, Effect.scoped),
);

it.effect("retains a durable selection across client restart and stops counting idle work", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const directory = yield* Effect.acquireRelease(
        Effect.promise(() =>
          NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "seszat-routing-client-")),
        ),
        (path) => Effect.promise(() => NodeFSP.rm(path, { recursive: true, force: true })),
      );
      const stateDir = NodePath.join(directory, "userdata");
      const deps = Layer.mergeAll(
        configLayerTest(directory, directory).pipe(Layer.provide(NodeServices.layer)),
        Layer.mock(ServerEnvironmentIdentity)({
          getEnvironmentId: Effect.succeed(EnvironmentId.make("client-test")),
        }),
        Layer.mock(ProviderRegistry)({ getProviders: Effect.succeed([provider]) }),
        noHttp,
        NodeServices.layer,
      );
      const boot = layer.pipe(Layer.provide(deps));
      yield* Effect.gen(function* () {
        const first = yield* Effect.gen(function* () {
          const routing = yield* ModelRoutingService;
          expect((yield* routing.getPolicy).document).toBeNull();
          return yield* routing.allocate({
            executionId: "sticky-child",
            complexity: "standard",
            role: "implementer",
          });
        }).pipe(Effect.provide(boot));
        expect(first.selection.instanceId).toBe(provider.instanceId);
        yield* Effect.gen(function* () {
          const routing = yield* ModelRoutingService;
          const again = yield* routing.allocate({
            executionId: "sticky-child",
            complexity: "standard",
            role: "implementer",
          });
          expect(again).toEqual(first);
          expect((yield* routing.getPolicy).document).toBeNull();
          expect((yield* routing.getState).pools).toEqual([]);
          yield* routing.beforeStart({
            allocationId: again.allocationId,
            threadId: ThreadId.make("child"),
            runId: RunId.make("first-turn"),
          });
          expect((yield* routing.getState).allocations).toHaveLength(1);
          expect((yield* routing.getState).allocations[0]?.state).toBe("active");
          // Canonical projection contains no open run: reconciliation ends the activity.
          yield* routing.reconcile;
          expect((yield* routing.getState).allocations[0]?.state).toBe("idle");
          yield* routing.beforeStart({
            allocationId: again.allocationId,
            threadId: ThreadId.make("child"),
            runId: RunId.make("follow-up"),
          });
          expect((yield* routing.getState).allocations[0]?.allocationId).toBe(first.allocationId);
          expect((yield* routing.getState).allocations[0]?.state).toBe("active");
          yield* routing.release(first.allocationId);
          const cancelled = yield* routing
            .beforeStart({
              allocationId: again.allocationId,
              threadId: ThreadId.make("child"),
              runId: RunId.make("late-turn"),
            })
            .pipe(Effect.result);
          expect(cancelled._tag).toBe("Failure");
          expect((yield* routing.getState).allocations).toHaveLength(0);
          yield* routing.releaseExecution("cancelled-before-allocation");
          const lateAllocation = yield* routing
            .allocate({
              executionId: "cancelled-before-allocation",
              complexity: "standard",
              role: "implementer",
            })
            .pipe(Effect.result);
          expect(lateAllocation._tag).toBe("Failure");
          expect((yield* routing.getState).allocations).toHaveLength(0);
          // An admission can finish after cancellation settled "absent",
          // with the original process lost before it handled the late reply.
          const sql = yield* SqlClient.SqlClient;
          const [cancelledRow] = yield* sql<{
            readonly wire_execution_id: string;
          }>`SELECT wire_execution_id
            FROM model_routing_allocations WHERE execution_id = 'cancelled-before-allocation'`;
          expect(cancelledRow).toBeDefined();
          yield* routing.publishPolicy({ expectedRevision: null, policy });
          const concurrent = yield* Effect.acquireRelease(
            Effect.promise(() => openModelRoutingStore({ dataDir: stateDir })),
            (store) => Effect.sync(() => store.close()),
          );
          concurrent.allocate(
            decodeAllocation({
              environmentId: "client-test",
              executionId: cancelledRow!.wire_execution_id,
              complexity: "standard",
              role: "implementer",
              candidates: [
                {
                  candidateId: "codex/test-model",
                  modelFamily: "gpt",
                  localTargetRef: provider.instanceId,
                },
              ],
            }),
          );
          expect((yield* routing.getState).allocations).toHaveLength(1);
          yield* routing.reconcile;
          expect((yield* routing.getState).allocations).toHaveLength(0);
        }).pipe(Effect.provide(Layer.fresh(boot)));
      }).pipe(
        Effect.provide(SqlitePersistence.layerMemory.pipe(Layer.provide(NodeServices.layer))),
      );
    }),
  ),
);

it.effect("waiting for model capacity does not spend the durable effect retry budget", () =>
  Effect.gen(function* () {
    let waiting = true;
    const executor = Layer.succeed(OrchestrationEffectExecutorV2, {
      execute: (effect) =>
        Effect.fail(
          new OrchestrationEffectExecutionError({
            effectId: effect.id,
            effectType: effect.request.type,
            cause: waiting
              ? new ModelRoutingError({
                  message: "Capacity unavailable",
                  retryable: true,
                  retryAfterMs: 5_000,
                })
              : new ProviderTurnStartRunStateMissingError({ runId: RunId.make("capacity-test") }),
          }),
        ),
    });
    yield* Effect.gen(function* () {
      const outbox = yield* EffectOutboxV2;
      const worker = yield* OrchestrationEffectWorkerV2;
      yield* outbox.enqueue([
        {
          id: "capacity-test",
          commandId: CommandId.make("capacity-test"),
          threadId: ThreadId.make("capacity-test"),
          request: { type: "provider-turn.start", runId: RunId.make("capacity-test") },
        },
      ]);
      for (let index = 0; index < 7; index++) {
        expect(yield* worker.runOnce()).toBe(true);
        const row = yield* outbox.get("capacity-test");
        expect(Option.getOrThrow(row).status).toBe("pending");
        expect(Option.getOrThrow(row).attemptCount).toBe(0);
        // A coordinator hint must survive the executor wrapper and bound the next claim.
        yield* TestClock.adjust("4999 millis");
        expect(yield* worker.runOnce()).toBe(false);
        yield* TestClock.adjust("501 millis");
      }
      waiting = false;
      for (let index = 1; index <= 5; index++) {
        expect(yield* worker.runOnce()).toBe(true);
        const row = Option.getOrThrow(yield* outbox.get("capacity-test"));
        expect(row.attemptCount).toBe(index);
        expect(row.status).toBe(index === 5 ? "failed" : "pending");
        yield* TestClock.adjust("30 seconds");
      }
    }).pipe(
      Effect.provide(
        layerWithOptions({ maxAttempts: 5 }).pipe(
          Layer.provideMerge(outboxLayer),
          Layer.provide(executor),
          Layer.provide(SqlitePersistence.layerMemory.pipe(Layer.provide(NodeServices.layer))),
        ),
      ),
    );
  }),
);

const allocationTestLayer = outboxLayer.pipe(
  Layer.provideMerge(SqlitePersistence.layerMemory.pipe(Layer.provide(NodeServices.layer))),
);

const claimAllocation = Effect.gen(function* () {
  const outbox = yield* EffectOutboxV2;
  const workerId = "allocation-wait-worker";
  const threadId = ThreadId.make("thread:allocation-wait");
  yield* outbox.enqueue([
    {
      id: "effect:allocation-wait:allocate",
      commandId: CommandId.make("command:allocation-wait:delegate"),
      threadId,
      request: {
        type: "model-routing.allocate",
        parentRunId: RunId.make("run:allocation-wait"),
        parentNodeId: NodeId.make("node:allocation-wait:parent"),
        taskId: NodeId.make("node:allocation-wait:task"),
        sourceCommandId: CommandId.make("command:allocation-wait:delegate"),
        requirements: {
          role: "implementer",
          complexity: "complex",
          excludeFamilies: ["anthropic", "google"],
          differentFromTaskIds: [],
        },
        runtimeMode: "auto",
        interactionMode: "default",
      },
    },
  ]);
  const allocate = yield* outbox.claimNext({ workerId });
  expect(Option.getOrUndefined(allocate)?.id).toBe("effect:allocation-wait:allocate");
  return { outbox, workerId, threadId };
});

it.effect("unblocks the parent when a task is cancelled during allocation", () =>
  Effect.gen(function* () {
    const { outbox, workerId, threadId } = yield* claimAllocation;
    const sql = yield* SqlClient.SqlClient;
    yield* sql`INSERT INTO orchestration_v2_projection_subagents
      (subagent_id, thread_id, parent_node_id, provider, origin, status, updated_at, payload_json)
      VALUES ('node:allocation-wait:task', ${threadId}, 'node:allocation-wait:parent', 'codex',
              'app_owned', 'pending', '2026-12-26T09:31:12Z', '{}')`;
    yield* outbox.enqueue([
      {
        id: "effect:allocation-wait:location",
        commandId: CommandId.make("command:allocation-wait:location"),
        threadId,
        request: {
          type: "conversation.location.change",
          operationId: CommandId.make("command:allocation-wait:location"),
        },
      },
      {
        id: "effect:allocation-wait:capture",
        commandId: CommandId.make("command:allocation-wait:capture"),
        threadId,
        request: {
          type: "checkpoint.capture",
          runId: RunId.make("run:allocation-wait"),
          scopeId: CheckpointScopeId.make("scope:allocation-wait"),
        },
      },
    ]);
    expect(Option.isNone(yield* outbox.claimNext({ workerId }))).toBe(true);
    yield* sql`UPDATE orchestration_v2_projection_subagents SET status = 'cancelled'
      WHERE subagent_id = 'node:allocation-wait:task'`;
    const location = yield* outbox.claimNext({ workerId, lane: "turns" });
    expect(Option.getOrUndefined(location)?.id).toBe("effect:allocation-wait:location");
    expect(Option.isNone(yield* outbox.claimNext({ workerId, lane: "housekeeping" }))).toBe(true);
    yield* outbox.succeed({ effectId: "effect:allocation-wait:location", workerId });
    const capture = yield* outbox.claimNext({ workerId, lane: "housekeeping" });
    expect(Option.getOrUndefined(capture)?.id).toBe("effect:allocation-wait:capture");
    yield* outbox.succeed({ effectId: "effect:allocation-wait:capture", workerId });
  }).pipe(Effect.provide(allocationTestLayer)),
);

// Catches a waiting model allocation in backoff blocking later effects on the same thread.
it.effect("lets later thread effects pass an allocation waiting for model capacity", () =>
  Effect.gen(function* () {
    const { outbox, workerId, threadId } = yield* claimAllocation;
    yield* outbox.retry({
      effectId: "effect:allocation-wait:allocate",
      workerId,
      error: "Every eligible complex target is temporarily exhausted.",
      delayMs: 15 * 60_000,
    });

    yield* outbox.enqueue([
      {
        id: "effect:allocation-wait:stop",
        commandId: CommandId.make("command:allocation-wait:stop"),
        threadId,
        request: { type: "delegated-tasks.stop" },
      },
    ]);
    const stop = yield* outbox.claimNext({ workerId });
    expect(Option.getOrUndefined(stop)?.id).toBe("effect:allocation-wait:stop");
    yield* outbox.succeed({ effectId: "effect:allocation-wait:stop", workerId });
    yield* outbox.cancelUnsettled({
      threadId,
      effectTypes: ["model-routing.allocate"],
      reason: "Test cleanup.",
    });
  }).pipe(Effect.provide(allocationTestLayer)),
);

// Catches preview advancing rotation, zero-config default tiers missing effort scaling, or pinned auto-send failing to rotate or silently substituting an exhausted model.
it.effect("previews default tiers read-only and commits pinned winners while advancing rotation", () =>
  Effect.gen(function* () {
    const codex = Schema.decodeSync(ServerProvider)({
      ...provider,
      instanceId: "local-codex",
      driver: "codex",
      supportsRepositoryFree: true,
      models: [
        {
          slug: "gpt-5.4",
          name: "GPT 5.4",
          isCustom: false,
          isDefault: true,
          capabilities: {
            modelFamily: "openai",
            optionDescriptors: [
              {
                id: "reasoningEffort",
                label: "Reasoning",
                type: "select",
                role: "reasoning",
                options: [
                  { id: "low", label: "Low" },
                  { id: "medium", label: "Medium", isDefault: true },
                  { id: "high", label: "High" },
                  { id: "xhigh", label: "Extra high" },
                ],
              },
            ],
          },
        },
      ],
    });
    const claude = Schema.decodeSync(ServerProvider)({
      ...provider,
      instanceId: "local-claude",
      driver: "claudeAgent",
      supportsRepositoryFree: true,
      models: [
        {
          slug: "claude-opus",
          name: "Claude Opus",
          isCustom: false,
          isDefault: true,
          capabilities: {
            modelFamily: "anthropic",
            optionDescriptors: [
              {
                id: "effort",
                label: "Effort",
                type: "select",
                role: "reasoning",
                options: [
                  { id: "low", label: "Low" },
                  { id: "medium", label: "Medium", isDefault: true },
                  { id: "high", label: "High" },
                  { id: "max", label: "Max" },
                ],
              },
            ],
          },
        },
      ],
    });
    let snapshots: Array<typeof provider> = [codex, claude];
    const settings: ServerSettings = {
      ...DEFAULT_SERVER_SETTINGS,
      providerInstances: {
        [codex.instanceId]: { driver: codex.driver, enabled: true },
        [claude.instanceId]: { driver: claude.driver, enabled: true },
      },
    };
    yield* Effect.gen(function* () {
      const routing = yield* ModelRoutingService;
      const first = yield* routing.preview({
        settings,
        projectId: null,
        tiers: ["standard", "complex", "all_in"],
      });
      expect(first.source).toBe("default");
      const standard = first.tiers.find((t) => t.complexity === "standard")!;
      const complex = first.tiers.find((t) => t.complexity === "complex")!;
      const allIn = first.tiers.find((t) => t.complexity === "all_in")!;
      expect(standard.status).toBe("ready");
      expect(standard.winner).not.toBeNull();
      expect(standard.alternatives.map((c) => c.modelFamily).sort()).toEqual([
        "anthropic",
        "openai",
      ]);
      expect(standard.alternatives[0]!.candidateId).toBe(standard.winner!.candidateId);
      expect(standard.winner!.options[0]?.value).toBe("medium");
      expect(complex.winner!.options[0]?.value).toBe("high");
      expect(["xhigh", "max"]).toContain(allIn.winner!.options[0]?.value);

      // Repeated previews must be read-only and keep the exact same winner.
      const second = yield* routing.preview({
        settings,
        projectId: null,
        tiers: ["standard"],
      });
      expect(second.tiers[0]!.winner!.candidateId).toBe(standard.winner!.candidateId);

      // Committing the exact previewed winner must honor the pin and advance rotation.
      const pin = {
        instanceId: standard.winner!.instanceId,
        model: standard.winner!.model,
        options: standard.winner!.options,
      };
      const committed = yield* routing
        .independent({ settings, projectId: null, complexity: "standard", pin })
        .pipe(Effect.scoped);
      expect(committed.selection).toEqual(pin);

      const afterCommit = yield* routing.preview({
        settings,
        projectId: null,
        tiers: ["standard"],
      });
      expect(afterCommit.tiers[0]!.winner!.modelFamily).not.toBe(standard.winner!.modelFamily);

      // If the pinned model becomes exhausted before send, commit must fail instead of substituting.
      const exhausted = Schema.decodeSync(ServerProvider)({
        ...(standard.winner!.instanceId === codex.instanceId ? codex : claude),
        usageLimits: {
          checkedAt: new Date().toISOString(),
          windows: [
            {
              id: "session",
              kind: "session",
              label: "Session",
              usedPercent: 100,
              exhausted: true,
              resetsAt: new Date(Date.now() + 60_000).toISOString(),
            },
          ],
        },
      });
      snapshots =
        standard.winner!.instanceId === codex.instanceId ? [exhausted, claude] : [codex, exhausted];
      const failure = yield* routing
        .independent({ settings, projectId: null, complexity: "standard", pin })
        .pipe(Effect.scoped, Effect.flip);
      expect(isModelRoutingWaiting(failure)).toBe(true);
    }).pipe(
      Effect.provide(
        layer.pipe(
          Layer.provide(SqlitePersistence.layerMemory),
          Layer.provide(configLayerTest("/test", { prefix: "seszat-preview-routing-" })),
          Layer.provide(
            Layer.mock(ServerEnvironmentIdentity)({
              getEnvironmentId: Effect.succeed(EnvironmentId.make("local-preview")),
            }),
          ),
          Layer.provide(
            Layer.mock(ProviderRegistry)({ getProviders: Effect.sync(() => snapshots) }),
          ),
          Layer.provide(noHttp),
          Layer.provide(NodeServices.layer),
        ),
      ),
    );
  }),
);

// Catches Auto ignoring spent subscriptions behind CLIProxyAPI on a host without a coordinator,
// and a proxy read taking models outside its pools, or on other endpoints, out of the choice.
it.effect("ranks proxied providers by the budgets their proxy publishes", () =>
  Effect.gen(function* () {
    const now = Date.parse("2026-12-22T16:30:00.000Z");
    yield* TestClock.setTime(now);
    const at = (hours: number) => new Date(now + hours * 3_600_000).toISOString();
    const proxied = (instanceId: string, driver: string, family: string, endpoint: string) =>
      Schema.decodeSync(ServerProvider)({
        ...provider,
        instanceId,
        driver,
        supportsRepositoryFree: true,
        auth: { status: "unknown", endpoint },
        usageLimits: {
          checkedAt: at(0),
          windows: [],
          unavailable: { reason: "unsupported" },
        },
        models: [
          {
            slug: `${family}-model`,
            name: family,
            isCustom: false,
            isDefault: true,
            capabilities: { modelFamily: family },
          },
        ],
      });
    const proxy = "https://proxy.test";
    const snapshots = [
      proxied("codex", "codex", "openai", proxy),
      proxied("claude", "claudeAgent", "anthropic", proxy),
      proxied("cursor", "cursor", "unpooled", proxy),
      proxied("opencode", "opencode", "other", "https://elsewhere.test"),
    ];
    const settings: ServerSettings = {
      ...DEFAULT_SERVER_SETTINGS,
      providerInstances: Object.fromEntries(
        snapshots.map(({ instanceId, driver }) => [instanceId, { driver, enabled: true }]),
      ),
    };
    const pool = (family: string, window: object) => ({
      name: family,
      declared_members: 2,
      models: [`${family}-model`],
      windows: [
        {
          id: "weekly",
          kind: "weekly",
          scope: "account",
          capacity_share: 1,
          members: 2,
          observed_at: at(0),
          resets_at: at(100),
          ...window,
        },
      ],
    });
    let openai: object = { state: "known", headroom: 0.58, remaining_percent: 35 };
    const requests: string[] = [];
    const http = Layer.succeed(
      HttpClient.HttpClient,
      HttpClient.make((request) =>
        Effect.sync(() => {
          requests.push(request.url);
          return HttpClientResponse.fromWeb(
            request,
            request.url === `${proxy}/v0/usage/pools`
              ? Response.json({
                  pools: [
                    pool("openai", openai),
                    pool("anthropic", { state: "known", headroom: 1.02, remaining_percent: 84 }),
                  ],
                })
              : new Response("not found", { status: 404 }),
          );
        }),
      ),
    );
    yield* Effect.gen(function* () {
      const routing = yield* ModelRoutingService;
      const preview = routing
        .preview({ settings, projectId: null, tiers: ["standard"] })
        .pipe(
          Effect.map(({ tiers }) =>
            Object.fromEntries(
              tiers[0]!.alternatives.map(({ instanceId, available, headroom, availableAt }) => [
                instanceId,
                { available, headroom, availableAt },
              ]),
            ),
          ),
        );
      const free = (headroom: number) => ({ available: true, headroom, availableAt: null });
      expect(yield* preview).toEqual({
        codex: free(0.58),
        claude: free(1.02),
        cursor: free(1),
        opencode: free(1),
      });
      // Every model shares one read of its endpoint.
      expect(requests.sort()).toEqual([
        "https://elsewhere.test/v0/usage/pools",
        "https://proxy.test/v0/usage/pools",
      ]);

      // A credit-backed pool reports state "known" at 0% remaining and zero headroom.
      // It must stay available and selectable rather than turning into an exhaustion block.
      openai = { state: "known", headroom: 0, remaining_percent: 0 };
      yield* TestClock.adjust("2 minutes");
      expect((yield* preview)["codex"]).toEqual(free(0));
      const codexOnlySettings: ServerSettings = {
        ...DEFAULT_SERVER_SETTINGS,
        providerInstances: {
          [ProviderInstanceId.make("codex")]: {
            driver: ProviderDriverKind.make("codex"),
            enabled: true,
          },
        },
      };
      const creditBacked = yield* routing
        .independent({
          settings: codexOnlySettings,
          projectId: null,
          complexity: "standard",
        })
        .pipe(Effect.scoped);
      expect(creditBacked.selection.instanceId).toBe("codex");

      openai = { state: "exhausted", remaining_percent: 0 };
      yield* TestClock.adjust("2 minutes");
      expect((yield* preview)["codex"]).toEqual({
        available: false,
        headroom: null,
        availableAt: at(100),
      });
      const chosen = new Set<string>();
      for (let run = 0; run < 6; run += 1) {
        const { selection } = yield* routing
          .independent({ settings, projectId: null, complexity: "standard" })
          .pipe(Effect.scoped);
        chosen.add(selection.instanceId);
      }
      expect([...chosen].sort()).toEqual(["claude", "cursor", "opencode"]);
    }).pipe(
      Effect.provide(
        layer.pipe(
          Layer.provide(SqlitePersistence.layerMemory),
          Layer.provide(configLayerTest("/test", { prefix: "seszat-pool-budgets-" })),
          Layer.provide(
            Layer.mock(ServerEnvironmentIdentity)({
              getEnvironmentId: Effect.succeed(EnvironmentId.make("local-pools")),
            }),
          ),
          Layer.provide(
            Layer.mock(ProviderRegistry)({ getProviders: Effect.sync(() => snapshots) }),
          ),
          Layer.provide(http),
          Layer.provide(NodeServices.layer),
        ),
      ),
    );
  }),
);

it.effect("moves an open delegation to another model of its tier and keeps its exclusions", () =>
  Effect.scoped(
    Effect.gen(function* () {
      const directory = yield* Effect.acquireRelease(
        Effect.promise(() =>
          NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "seszat-routing-reallocate-")),
        ),
        (path) => Effect.promise(() => NodeFSP.rm(path, { recursive: true, force: true })),
      );
      const instance = (driver: string, model: string, modelFamily: string) =>
        Schema.decodeSync(ServerProvider)({
          instanceId: driver,
          driver,
          enabled: true,
          installed: true,
          version: null,
          status: "ready",
          auth: { status: "authenticated" },
          checkedAt: "2026-09-08T00:00:00.000Z",
          models: [{ slug: model, name: model, isCustom: false, capabilities: { modelFamily } }],
        });
      const target = (harness: string, model: string) => ({ harness, model });
      const tiers = Object.fromEntries(
        ["routine", "standard", "complex", "all_in"].map((tier) => [
          tier,
          {
            enabled: true,
            targets: [
              target("codex", "gpt"),
              target("claudeAgent", "opus"),
              target("antigravity", "gemini"),
            ],
          },
        ]),
      );
      const deps = Layer.mergeAll(
        configLayerTest(directory, directory).pipe(Layer.provide(NodeServices.layer)),
        Layer.mock(ServerEnvironmentIdentity)({
          getEnvironmentId: Effect.succeed(EnvironmentId.make("reallocate-test")),
        }),
        Layer.mock(ProviderRegistry)({
          getProviders: Effect.succeed([
            instance("codex", "gpt", "openai"),
            instance("claudeAgent", "opus", "anthropic"),
            instance("antigravity", "gemini", "google"),
          ]),
        }),
        noHttp,
        NodeServices.layer,
      );
      yield* Effect.gen(function* () {
        const routing = yield* ModelRoutingService;
        yield* routing.publishPolicy({
          expectedRevision: null,
          policy: decodePolicy({ schemaVersion: 2, classes: tiers }),
        });
        const executionId = "limited-review";
        const first = yield* routing.allocate({
          executionId,
          complexity: "standard",
          role: "reviewer",
          excludeFamilies: ["openai"],
        });
        const second = (yield* routing.reallocate({ executionId, limited: [first.selection] }))!;
        // Never the excluded family, and never the model that just refused.
        expect(new Set([first.modelFamily, second.modelFamily])).toEqual(
          new Set(["anthropic", "google"]),
        );
        const { allocations } = yield* routing.getState;
        expect(allocations.map((row) => row.allocationId)).toEqual([second.allocationId]);
        yield* routing.beforeStart({
          allocationId: second.allocationId,
          threadId: ThreadId.make("child"),
          runId: RunId.make("continued"),
        });
        expect((yield* routing.getState).allocations[0]?.state).toBe("active");
        // Both allowed models are spent: wait, do not fall back to the excluded family.
        const none = yield* routing
          .reallocate({ executionId, limited: [first.selection, second.selection] })
          .pipe(Effect.flip);
        expect(none).toMatchObject({ retryable: true, exhausted: true });
        yield* routing.releaseExecution(executionId);
        expect(yield* routing.reallocate({ executionId })).toBeNull();
      }).pipe(
        Effect.provide(layer.pipe(Layer.provide(deps))),
        Effect.provide(SqlitePersistence.layerMemory.pipe(Layer.provide(NodeServices.layer))),
      );
    }),
  ),
);
