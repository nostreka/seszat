import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { ClaudeSettings, ProviderInstanceId } from "@seszat/contracts";
import * as IdAllocator from "@seszat/provider-core/server/IdAllocator";
import * as McpProviderSessions from "@seszat/provider-core/server/McpProviderSessions";
import * as ModelCatalog from "@seszat/provider-core/server/ModelCatalog";
import { ProviderEventLoggers } from "@seszat/provider-core/server/ProviderEventLoggers";
import * as ProviderLatestVersions from "@seszat/provider-core/server/ProviderLatestVersions";
import * as HostProcess from "@seszat/shared/HostProcess";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import { FetchHttpClient } from "effect/http";
import * as Child from "effect/process/ChildProcessSpawner";
import * as TestClock from "effect/testing/TestClock";
import { afterEach, beforeEach, vi } from "vite-plus/test";

import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as BackgroundPolicy from "../background/BackgroundPolicy.ts";
import * as ServerConfig from "../config.ts";
import { ClaudeAgentSdkQueryRunner } from "../orchestration-v2/Adapters/ClaudeAdapterSupport.ts";
import * as ServerSettings from "../serverSettings.ts";
import {
  ClaudeCredentialsUnavailableError,
  checkClaudeProviderStatus,
  isClaudeCredentialsUnavailableError,
  isClaudeKeychainAccessErrorText,
  probeClaudeCapabilities,
} from "./ClaudeProvider.ts";
import { ClaudeDriver } from "./Drivers/ClaudeDriver.ts";
import * as ProviderHostLive from "./ProviderHostLive.ts";
import * as ProviderInstallationGate from "./ProviderInstallationGate.ts";

interface MockClaudeProbeScenario {
  readonly account?: {
    readonly email?: string;
    readonly subscriptionType?: string;
    readonly tokenSource?: string;
    readonly apiKeySource?: string;
    readonly apiProvider?: string;
  };
  readonly stderr?: string;
  readonly initError?: Error;
  readonly onInit?: () => Promise<void>;
  readonly usage?: {
    readonly rate_limits_available: boolean;
    readonly rate_limits?: {
      readonly five_hour?: {
        readonly status: "allowed";
        readonly utilization: number;
        readonly resets_at?: number;
      };
    };
  };
}

const mockProbeState = {
  initCalls: 0,
  usageCalls: 0,
  scenario: {} as MockClaudeProbeScenario,
  onQuery: undefined as (() => void) | undefined,
};

vi.mock("@anthropic-ai/claude-agent-sdk", () => ({
  query: (input: { readonly options?: { readonly stderr?: (chunk: string) => void } }) => {
    mockProbeState.initCalls += 1;
    const scenario = mockProbeState.scenario;
    mockProbeState.onQuery?.();
    if (scenario.stderr) {
      input.options?.stderr?.(scenario.stderr);
    }
    return {
      initializationResult: async () => {
        if (scenario.onInit) {
          await scenario.onInit();
        }
        if (scenario.initError) {
          throw scenario.initError;
        }
        return {
          account: scenario.account,
          commands: [],
          models: [],
        };
      },
      usage_EXPERIMENTAL_MAY_CHANGE_DO_NOT_RELY_ON_THIS_API_YET: async () => {
        mockProbeState.usageCalls += 1;
        if (!scenario.usage) {
          throw new Error("usage unavailable");
        }
        return scenario.usage;
      },
      getSettings: async () => ({ effective: {}, sources: [] }),
    };
  },
}));

const decodeClaudeSettings = Schema.decodeSync(ClaudeSettings);

const fakeVersionSpawner = Child.make(() =>
  Effect.succeed(
    Child.makeHandle({
      pid: Child.ProcessId(1),
      exitCode: Effect.succeed(Child.ExitCode(0)),
      exitStatus: Effect.succeed({ _tag: "Exited", code: Child.ExitCode(0) }),
      isRunning: Effect.succeed(false),
      kill: () => Effect.void,
      unref: Effect.succeed(Effect.void),
      stdin: Sink.drain,
      stdout: Stream.make(new TextEncoder().encode("2.1.292 (Claude Code)\n")),
      stderr: Stream.empty,
      all: Stream.make(new TextEncoder().encode("2.1.292 (Claude Code)\n")),
      getInputFd: () => Sink.drain,
      getOutputFd: () => Stream.empty,
    }),
  ),
);

const hostLayer = ProviderHostLive.layer.pipe(
  Layer.provideMerge(
    Layer.mock(BackgroundPolicy.BackgroundPolicy)({
      shouldRunScopeWork: () => Effect.succeed(true),
    }),
  ),
  Layer.provideMerge(ServerSettings.layerTest()),
  Layer.provideMerge(ServerSecretStore.layer),
  Layer.provideMerge(
    ServerConfig.layerTest(process.cwd(), { prefix: "seszat-claude-provider-test-" }),
  ),
);

const testLayer = Layer.mergeAll(
  hostLayer,
  IdAllocator.layer,
  FetchHttpClient.layer,
  Layer.succeed(Child.ChildProcessSpawner, fakeVersionSpawner),
  Layer.succeed(ProviderEventLoggers, { native: undefined, canonical: undefined }),
  Layer.mock(ClaudeAgentSdkQueryRunner)({}),
  Layer.mock(McpProviderSessions.McpProviderSessions)({}),
  Layer.mock(ProviderInstallationGate.ProviderInstallationGate)({}),
  Layer.mock(ProviderLatestVersions.ProviderLatestVersions)({
    cached: () => Effect.succeed(null),
  }),
  Layer.mock(ModelCatalog.ModelCatalog)({
    current: () => Effect.succeed(undefined),
    bundled: () => undefined,
  }),
).pipe(Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)));

const writeOAuthAccount = (homeDir: string) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    yield* fs.writeFileString(
      path.join(homeDir, ".claude.json"),
      JSON.stringify({
        oauthAccount: {
          accountUuid: "acc-123",
          organizationUuid: "org-123",
          emailAddress: "user@example.com",
        },
      }),
    );
  });

const authenticatedScenario: MockClaudeProbeScenario = {
  account: {
    email: "user@example.com",
    subscriptionType: "max",
    tokenSource: "oauth",
  },
  usage: {
    rate_limits_available: true,
    rate_limits: {
      five_hour: {
        status: "allowed",
        utilization: 0.25,
        resets_at: 1_800_000_000,
      },
    },
  },
};

const inaccessibleKeychainScenario: MockClaudeProbeScenario = {
  account: {
    tokenSource: "none",
  },
};

const flushMicrotasks = Effect.promise(
  () => new Promise<void>((resolve) => setTimeout(resolve, 25)),
);

const createTestClaudeDriver = (
  instanceId: string,
  homeDir: string,
  platform: NodeJS.Platform = "darwin",
) => {
  const settings = decodeClaudeSettings({ enabled: true, binaryPath: process.execPath });
  return ClaudeDriver.create({
    instanceId: ProviderInstanceId.make(instanceId),
    displayName: "Claude",
    accentColor: undefined,
    environment: [],
    enabled: true,
    usageAccess: Effect.succeed(true),
    config: settings,
  }).pipe(
    Effect.provideService(HostProcess.Platform, platform),
    Effect.provideService(HostProcess.HomeDirectory, homeDir),
    Effect.provideService(HostProcess.Environment, {}),
  );
};

it("detects macOS Keychain access errors in probe stderr", () => {
  expect(
    isClaudeKeychainAccessErrorText(
      "securityd: ACL partition mismatch: client apple-tool: ACL (teamid:NKUJUXUJ3B)",
    ),
  ).toBe(true);
  expect(
    isClaudeKeychainAccessErrorText(
      "security: SecKeychainSearchCopyNext: User interaction is not allowed.",
    ),
  ).toBe(true);
  expect(isClaudeKeychainAccessErrorText("Claude Code-credentials timed out after 2000ms")).toBe(
    true,
  );
  expect(isClaudeKeychainAccessErrorText("Failed to read keychain item")).toBe(true);
  expect(isClaudeKeychainAccessErrorText("network request failed: ECONNRESET")).toBe(false);
});

it.layer(testLayer)("Claude background Keychain protection", (it) => {
  beforeEach(() => {
    mockProbeState.initCalls = 0;
    mockProbeState.usageCalls = 0;
    mockProbeState.onQuery = undefined;
    vi.stubEnv("ANTHROPIC_BASE_URL", "");
    vi.stubEnv("ANTHROPIC_AUTH_TOKEN", "");
    vi.stubEnv("ANTHROPIC_API_KEY", "");
    vi.stubEnv("CLAUDE_CODE_OAUTH_TOKEN", "");
  });

  afterEach(() => {
    mockProbeState.onQuery = undefined;
    vi.unstubAllEnvs();
  });

  it.effect(
    "detects inaccessible macOS Keychain credentials without calling usage a second time",
    () =>
      Effect.gen(function* () {
        mockProbeState.scenario = inaccessibleKeychainScenario;

        const fs = yield* FileSystem.FileSystem;
        const homeDir = yield* fs.makeTempDirectoryScoped({ prefix: "claude-home-" });
        yield* writeOAuthAccount(homeDir);

        const settings = decodeClaudeSettings({ enabled: true, binaryPath: process.execPath });
        const result = yield* probeClaudeCapabilities(settings, {}, homeDir, true).pipe(
          Effect.provideService(HostProcess.Platform, "darwin"),
          Effect.provideService(HostProcess.HomeDirectory, homeDir),
          Effect.result,
        );

        expect(Result.isFailure(result)).toBe(true);
        if (Result.isFailure(result)) {
          expect(isClaudeCredentialsUnavailableError(result.failure)).toBe(true);
        }
        expect(mockProbeState.initCalls).toBe(1);
        expect(mockProbeState.usageCalls).toBe(0);
      }),
  );

  it.effect("does not treat explicit API key auth as missing Keychain credentials", () =>
    Effect.gen(function* () {
      mockProbeState.scenario = {
        account: {
          tokenSource: "none",
          apiKeySource: "ANTHROPIC_API_KEY",
        },
      };

      const fs = yield* FileSystem.FileSystem;
      const homeDir = yield* fs.makeTempDirectoryScoped({ prefix: "claude-home-apikey-" });
      yield* writeOAuthAccount(homeDir);

      const settings = decodeClaudeSettings({ enabled: true, binaryPath: process.execPath });
      const result = yield* probeClaudeCapabilities(
        settings,
        { ANTHROPIC_API_KEY: "sk-ant-test" },
        homeDir,
        true,
      ).pipe(
        Effect.provideService(HostProcess.Platform, "darwin"),
        Effect.provideService(HostProcess.HomeDirectory, homeDir),
        Effect.result,
      );

      expect(Result.isSuccess(result)).toBe(true);
      expect(mockProbeState.initCalls).toBe(1);
    }),
  );

  it.effect("reports unknown auth and recovery message when credentials are unavailable", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const homeDir = yield* fs.makeTempDirectoryScoped({ prefix: "claude-status-" });
      const settings = decodeClaudeSettings({ enabled: true, binaryPath: process.execPath });

      const status = yield* checkClaudeProviderStatus(
        settings,
        () =>
          Effect.fail(
            new ClaudeCredentialsUnavailableError({ reason: "missingKeychainCredentials" }),
          ),
        {},
        homeDir,
      ).pipe(
        Effect.provideService(HostProcess.Platform, "darwin"),
        Effect.provideService(HostProcess.HomeDirectory, homeDir),
      );

      expect(status.status).toBe("warning");
      expect(status.auth.status).toBe("unknown");
      expect(status.usageLimits?.unavailable?.reason).toBe("probeFailed");
      expect(status.message).toContain("macOS Keychain");
      expect(status.message).toContain("refresh");
    }),
  );

  it.effect(
    "pauses background interval, background refresh, usage, and workspace probes after Keychain failure and recovers on manual refresh",
    () =>
      Effect.gen(function* () {
        mockProbeState.scenario = inaccessibleKeychainScenario;

        const fs = yield* FileSystem.FileSystem;
        const homeDir = yield* fs.makeTempDirectoryScoped({ prefix: "claude-driver-home-" });
        const workspaceDir = yield* fs.makeTempDirectoryScoped({ prefix: "claude-driver-ws-" });
        yield* writeOAuthAccount(homeDir);

        const instance = yield* createTestClaudeDriver("claude-test", homeDir);
        const changes = yield* Stream.toPull(instance.snapshot.streamChanges);
        const firstChecked = (yield* changes)[0]!;
        expect(firstChecked.status).toBe("warning");
        expect(firstChecked.auth.status).toBe("unknown");
        expect(firstChecked.usageLimits?.unavailable?.reason).toBe("probeFailed");
        expect(firstChecked.message).toContain("macOS Keychain");
        expect(mockProbeState.initCalls).toBe(1);
        expect(mockProbeState.usageCalls).toBe(0);

        // Multiple 5-minute background intervals must not repeat Keychain probes.
        yield* TestClock.adjust("5 minutes");
        yield* flushMicrotasks;
        yield* TestClock.adjust("5 minutes");
        yield* flushMicrotasks;
        expect(mockProbeState.initCalls).toBe(1);

        // Background refresh (e.g. usage/http.ts refreshIfStale) must respect the pause.
        const bgRefreshed = yield* instance.snapshot.refreshBackground!;
        expect(bgRefreshed.status).toBe("warning");
        expect(bgRefreshed.auth.status).toBe("unknown");
        expect(mockProbeState.initCalls).toBe(1);

        // Background usage refresh and workspace snapshot probe must also skip spawning Claude.
        yield* instance.snapshot.refreshUsage?.({ fresh: false }) ?? Effect.void;
        expect(mockProbeState.initCalls).toBe(1);

        const workspaceSnapshot = yield* instance.snapshotForCwd!(workspaceDir);
        expect(workspaceSnapshot.slashCommandsPending).toBe(false);
        expect(mockProbeState.initCalls).toBe(1);

        // Once Keychain access is restored, manual refresh recovers normal Claude initialization.
        mockProbeState.scenario = authenticatedScenario;
        const recovered = yield* instance.snapshot.refresh;
        expect(recovered.status).toBe("ready");
        expect(recovered.auth.status).toBe("authenticated");
        expect(recovered.auth.email).toBe("user@example.com");
        expect(recovered.usageLimits?.windows.length).toBeGreaterThan(0);
        expect(mockProbeState.initCalls).toBe(2);
        expect(mockProbeState.usageCalls).toBe(1);

        // Background interval probing resumes once credentials are healthy again (wait for the 3rd query).
        const thirdProbeStarted = yield* Deferred.make<void>();
        mockProbeState.onQuery = () => {
          Deferred.doneUnsafe(thirdProbeStarted, Exit.void);
        };
        yield* TestClock.adjust("5 minutes");
        yield* flushMicrotasks;
        yield* TestClock.adjust("5 minutes");
        yield* Deferred.await(thirdProbeStarted);
        expect(mockProbeState.initCalls).toBeGreaterThanOrEqual(3);
      }),
  );

  it.effect(
    "publishes degraded snapshot when workspace probe discovers Keychain failure and recovers on manual usage refresh",
    () =>
      Effect.gen(function* () {
        mockProbeState.scenario = authenticatedScenario;

        const fs = yield* FileSystem.FileSystem;
        const homeDir = yield* fs.makeTempDirectoryScoped({ prefix: "claude-driver-ws-fail-" });
        const workspaceDir = yield* fs.makeTempDirectoryScoped({ prefix: "claude-ws-fail-" });
        yield* writeOAuthAccount(homeDir);

        const instance = yield* createTestClaudeDriver("claude-ws-test", homeDir);
        const changes = yield* Stream.toPull(
          instance.snapshot.streamChanges.pipe(
            Stream.filter(
              (snapshot) => snapshot.status === "ready" || snapshot.status === "warning",
            ),
          ),
        );
        const healthy = (yield* changes)[0]!;
        expect(healthy.status).toBe("ready");
        expect(healthy.auth.status).toBe("authenticated");
        expect(mockProbeState.initCalls).toBe(1);

        // Workspace probe hits a Keychain failure mid-session.
        mockProbeState.scenario = {
          stderr: "securityd: ACL partition mismatch: client apple-tool: ACL",
          initError: new Error("probe exited"),
        };
        const wsSnapshot = yield* instance.snapshotForCwd!(workspaceDir);
        expect(wsSnapshot.slashCommandsPending).toBe(false);
        expect(mockProbeState.initCalls).toBe(2);

        // The degraded machine snapshot is published without making any additional Keychain probe.
        const degraded = yield* Stream.runHead(
          instance.snapshot.streamChanges.pipe(
            Stream.filter((snapshot) => snapshot.status === "warning"),
          ),
        ).pipe(
          Effect.forkScoped,
          Effect.flatMap((fiber) =>
            instance.snapshot.getSnapshot.pipe(
              Effect.flatMap((current) =>
                current.status === "warning"
                  ? Fiber.interrupt(fiber).pipe(Effect.as(current))
                  : Fiber.join(fiber).pipe(
                      Effect.flatMap((opt) =>
                        opt._tag === "Some"
                          ? Effect.succeed(opt.value)
                          : instance.snapshot.getSnapshot,
                      ),
                    ),
              ),
            ),
          ),
        );
        expect(degraded.status).toBe("warning");
        expect(degraded.auth.status).toBe("unknown");
        expect(degraded.message).toContain("macOS Keychain");
        expect(mockProbeState.initCalls).toBe(2);

        // Subsequent intervals stay paused.
        yield* TestClock.adjust("5 minutes");
        yield* flushMicrotasks;
        expect(mockProbeState.initCalls).toBe(2);

        // Manual fresh usage refresh recovers both provider status and usage limits.
        mockProbeState.scenario = authenticatedScenario;
        yield* instance.snapshot.refreshUsage?.({ fresh: true }) ?? Effect.void;
        const recovered = yield* instance.snapshot.getSnapshot;
        expect(recovered.status).toBe("ready");
        expect(recovered.auth.status).toBe("authenticated");
        expect(recovered.usageLimits?.windows.length).toBeGreaterThan(0);
      }),
  );

  it.effect(
    "prevents an older in-flight probe failure from re-pausing after a manual refresh",
    () =>
      Effect.gen(function* () {
        let releaseFirstInit: (() => void) | undefined;
        const firstInitStarted = yield* Deferred.make<void>();
        mockProbeState.scenario = {
          account: { tokenSource: "none" },
          onInit: () => {
            Deferred.doneUnsafe(firstInitStarted, Exit.void);
            return new Promise<void>((resolve) => {
              releaseFirstInit = resolve;
            });
          },
        };

        const fs = yield* FileSystem.FileSystem;
        const homeDir = yield* fs.makeTempDirectoryScoped({ prefix: "claude-race-home-" });
        yield* writeOAuthAccount(homeDir);

        const instance = yield* createTestClaudeDriver("claude-race-test", homeDir);
        yield* Deferred.await(firstInitStarted);

        // User fixes Keychain and triggers manual refresh while the initial background probe is still in flight.
        mockProbeState.scenario = authenticatedScenario;
        const manualRefreshFiber = yield* instance.snapshot.refresh.pipe(Effect.forkScoped);
        yield* flushMicrotasks;

        // Now the older background probe finishes and fails with missing Keychain credentials.
        releaseFirstInit?.();

        const recovered = yield* Fiber.join(manualRefreshFiber);
        expect(recovered.status).toBe("ready");
        expect(recovered.auth.status).toBe("authenticated");
        expect(mockProbeState.initCalls).toBe(2);
      }),
  );

  it.effect(
    "keeps interval recovery for genuinely signed-out users without saved oauthAccount",
    () =>
      Effect.gen(function* () {
        mockProbeState.scenario = { account: { tokenSource: "none" } };

        const fs = yield* FileSystem.FileSystem;
        const homeDir = yield* fs.makeTempDirectoryScoped({ prefix: "claude-signedout-home-" });

        const instance = yield* createTestClaudeDriver("claude-signedout-test", homeDir);
        const changes = yield* Stream.toPull(instance.snapshot.streamChanges);
        const signedOut = (yield* changes)[0]!;
        expect(signedOut.status).toBe("error");
        expect(signedOut.auth.status).toBe("unauthenticated");
        expect(mockProbeState.initCalls).toBe(1);

        // User runs `claude auth login` externally; the next 5-minute interval detects it automatically.
        mockProbeState.scenario = authenticatedScenario;
        const nextProbe = yield* Deferred.make<void>();
        mockProbeState.onQuery = () => {
          Deferred.doneUnsafe(nextProbe, Exit.void);
        };
        yield* TestClock.adjust("5 minutes");
        yield* Deferred.await(nextProbe);
        const recovered = (yield* changes)[0]!;
        expect(recovered.status).toBe("ready");
        expect(recovered.auth.status).toBe("authenticated");
      }),
  );
});
