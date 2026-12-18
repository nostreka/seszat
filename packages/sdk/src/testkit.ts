import {
  DEFAULT_SERVER_SETTINGS,
  EnvironmentId,
  EventId,
  MessageId,
  ORCHESTRATION_PROTOCOL_VERSION,
  ProviderDriverKind,
  ProviderInstanceId,
  RunId,
  ServerConfig,
  type ServerConfig as ServerConfigType,
  ServerConfigStreamEvent,
  type ServerConfigStreamEvent as ServerConfigStreamEventType,
  ThreadId,
  TurnItemId,
  type ExecutionEnvironmentDescriptor,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2Run,
  type OrchestrationV2ShellSnapshot,
  type OrchestrationV2ThreadProjection,
  type OrchestrationV2ThreadShell,
} from "@seszat/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as TestClock from "effect/testing/TestClock";

export const TEST_ENVIRONMENT_ID = EnvironmentId.make("env-test-1");
export const TEST_TIMESTAMP = DateTime.makeUnsafe("2026-12-01T12:00:00.000Z");

export const TEST_DESCRIPTOR: ExecutionEnvironmentDescriptor = {
  environmentId: TEST_ENVIRONMENT_ID,
  label: "Synthetic Host",
  platform: { os: "linux", arch: "x64" },
  serverVersion: "0.1.16-test",
  orchestrationProtocolVersion: ORCHESTRATION_PROTOCOL_VERSION,
  capabilities: {
    repositoryIdentity: true,
    connectionProbe: true,
    accessTokenRenewal: true,
  },
};

export const TEST_MODEL_SELECTION = {
  instanceId: ProviderInstanceId.make("codex"),
  model: "gpt-test",
};

export const TEST_SERVER_CONFIG: ServerConfigType = {
  environment: TEST_DESCRIPTOR,
  auth: {
    policy: "remote-reachable",
    bootstrapMethods: ["one-time-token"],
    sessionMethods: ["bearer-access-token", "dpop-access-token"],
    sessionCookieName: "seszat_session",
  },
  cwd: "/tmp/synthetic",
  keybindingsConfigPath: "/tmp/synthetic/keybindings.json",
  keybindings: [],
  issues: [],
  providers: [
    {
      instanceId: ProviderInstanceId.make("codex"),
      driver: ProviderDriverKind.make("codex"),
      displayName: "Codex",
      enabled: true,
      installed: true,
      version: "1.0.0",
      status: "ready",
      auth: { status: "authenticated" },
      checkedAt: "2026-12-01T12:00:00.000Z",
      models: [
        {
          slug: "gpt-test",
          name: "GPT Test",
          isCustom: false,
          capabilities: null,
        },
      ],
      slashCommands: [],
      skills: [],
    },
  ],
  availableEditors: [],
  observability: {
    logsDirectoryPath: "/tmp/synthetic/logs",
    localTracingEnabled: false,
    otlpTracesEnabled: false,
    otlpMetricsEnabled: false,
  },
  settings: DEFAULT_SERVER_SETTINGS,
};

const RpcRequestSchema = Schema.TaggedStruct("Request", {
  id: Schema.Union([Schema.String, Schema.Number]),
  payload: Schema.Unknown,
  tag: Schema.String,
});

export type DecodedRpcRequest = typeof RpcRequestSchema.Type;

export const decodeJson = Schema.decodeUnknownSync(Schema.fromJsonString(Schema.Unknown));
export const encodeJson = Schema.encodeUnknownSync(Schema.fromJsonString(Schema.Unknown));
export const isRpcRequest = Schema.is(RpcRequestSchema);
export const encodeServerConfigEvent = Schema.encodeSync(ServerConfigStreamEvent);

export function makeServerConfigSnapshotEvent(
  config: ServerConfigType = TEST_SERVER_CONFIG,
): ServerConfigStreamEventType {
  return { version: 1, type: "snapshot", config };
}

export function rpcExitSuccessFrame(requestId: string | number, value: unknown): string {
  return encodeJson({
    _tag: "Exit",
    requestId,
    exit: { _tag: "Success", value },
  });
}

export function rpcExitFailureFrame(requestId: string | number, error: unknown): string {
  return encodeJson({
    _tag: "Exit",
    requestId,
    exit: {
      _tag: "Failure",
      cause: [{ _tag: "Fail", error }],
    },
  });
}

export function rpcChunkFrame(requestId: string | number, values: ReadonlyArray<unknown>): string {
  return encodeJson({
    _tag: "Chunk",
    requestId,
    values,
  });
}

type SocketEventType = "open" | "message" | "close" | "error";
type SocketEvent = {
  readonly code?: number;
  readonly data?: unknown;
  readonly reason?: string;
  readonly type: SocketEventType;
};
type SocketListener = (event: SocketEvent) => void;

export class FakeWebSocket {
  static readonly CONNECTING = 0;
  static readonly OPEN = 1;
  static readonly CLOSING = 2;
  static readonly CLOSED = 3;

  readyState = FakeWebSocket.CONNECTING;
  readonly url: string;
  readonly options: unknown;
  readonly sent: Array<string> = [];
  private readonly listeners = new Map<SocketEventType, Set<SocketListener>>();
  private readonly onSend?: (socket: FakeWebSocket, data: string) => void;

  constructor(
    url: string,
    options: unknown,
    onSend?: (socket: FakeWebSocket, data: string) => void,
  ) {
    this.url = url;
    this.options = options;
    if (onSend !== undefined) {
      this.onSend = onSend;
    }
  }

  addEventListener(type: SocketEventType, listener: SocketListener) {
    const group = this.listeners.get(type) ?? new Set<SocketListener>();
    group.add(listener);
    this.listeners.set(type, group);
  }

  removeEventListener(type: SocketEventType, listener: SocketListener) {
    this.listeners.get(type)?.delete(listener);
  }

  send(data: string) {
    this.sent.push(data);
    this.onSend?.(this, data);
  }

  open() {
    if (this.readyState !== FakeWebSocket.CONNECTING) return;
    this.readyState = FakeWebSocket.OPEN;
    this.emit("open", { type: "open" });
  }

  serverMessage(data: string) {
    if (this.readyState !== FakeWebSocket.OPEN) return;
    this.emit("message", { data, type: "message" });
  }

  close(code = 1000, reason = "") {
    if (this.readyState === FakeWebSocket.CLOSED) return;
    this.readyState = FakeWebSocket.CLOSED;
    this.emit("close", { code, reason, type: "close" });
  }

  private emit(type: SocketEventType, event: SocketEvent) {
    for (const listener of this.listeners.get(type) ?? []) {
      listener(event);
    }
  }
}

export interface SyntheticWsHost {
  readonly sockets: ReadonlyArray<FakeWebSocket>;
  readonly requests: ReadonlyArray<DecodedRpcRequest>;
  readonly constructor: (url: string, options?: unknown) => globalThis.WebSocket;
  readonly nextRequest: Effect.Effect<DecodedRpcRequest>;
}

export const adjustTestClockOnceSleeping = Effect.fn("SeszatSdk.test.adjustTestClockOnceSleeping")(
  function* (ms: number) {
    for (let attempt = 0; attempt < 200; attempt += 1) {
      const state = yield* TestClock.testClockWith((clock) =>
        Effect.sync(() => clock.stateUnsafe()),
      );
      if (state.sleeps.some(([deadline]) => deadline <= state.timestamp + ms)) {
        yield* TestClock.adjust(`${ms} millis`);
        return;
      }
      yield* Effect.yieldNow;
    }
    yield* TestClock.adjust(`${ms} millis`);
  },
);

export const createSyntheticWsHost = Effect.fn("SeszatSdk.test.createSyntheticWsHost")(function* (
  onRequest: (socket: FakeWebSocket, request: DecodedRpcRequest) => void,
  options?: {
    readonly autoOpen?: boolean;
    readonly onAck?: (socket: FakeWebSocket, requestId: string | number) => void;
  },
): Effect.fn.Return<SyntheticWsHost> {
  const sockets: Array<FakeWebSocket> = [];
  const requests: Array<DecodedRpcRequest> = [];
  const requestQueue = yield* Queue.unbounded<DecodedRpcRequest>();

  const constructor = (url: string, wsOptions?: unknown): globalThis.WebSocket => {
    const socket = new FakeWebSocket(url, wsOptions, (active, raw) => {
      const parsed = decodeJson(raw);
      if (isRpcRequest(parsed)) {
        requests.push(parsed);
        Queue.offerUnsafe(requestQueue, parsed);
        onRequest(active, parsed);
      } else if (
        typeof parsed === "object" &&
        parsed !== null &&
        "_tag" in parsed &&
        parsed._tag === "Ack" &&
        "requestId" in parsed &&
        (typeof parsed.requestId === "string" || typeof parsed.requestId === "number")
      ) {
        options?.onAck?.(active, parsed.requestId);
      }
    });
    sockets.push(socket);
    if (options?.autoOpen !== false) {
      queueMicrotask(() => {
        socket.open();
      });
    }
    return socket as unknown as globalThis.WebSocket;
  };

  return {
    sockets,
    requests,
    constructor,
    nextRequest: Queue.take(requestQueue),
  };
});

export function makeThreadShell(
  overrides: Partial<OrchestrationV2ThreadShell> & { readonly id: ThreadId },
): OrchestrationV2ThreadShell {
  return {
    createdBy: "user",
    creationSource: "web",
    projectId: null,
    workspaceRoot: null,
    title: "Projectless thread",
    providerInstanceId: ProviderInstanceId.make("codex"),
    modelSelection: TEST_MODEL_SELECTION,
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    lineage: {
      parentThreadId: null,
      relationshipToParent: null,
      rootThreadId: overrides.id,
    },
    forkedFrom: null,
    activeProviderThreadId: null,
    latestRunId: null,
    activeRunId: null,
    status: "idle",
    pendingRuntimeRequest: null,
    latestVisibleMessage: null,
    latestUserMessageAt: null,
    hasActionableProposedPlan: false,
    pendingBackgroundTasks: [],
    providerInstanceHistory: [],
    itemCount: 0,
    visibleItemCount: 0,
    createdAt: TEST_TIMESTAMP,
    updatedAt: TEST_TIMESTAMP,
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    deletedAt: null,
    ...overrides,
  };
}

export function makeShellSnapshot(
  overrides?: Partial<OrchestrationV2ShellSnapshot>,
): OrchestrationV2ShellSnapshot {
  return {
    schemaVersion: 1,
    snapshotSequence: 1,
    projects: [],
    threads: [],
    archivedThreads: [],
    ...overrides,
  };
}

export function makeMessage(input: {
  readonly id: string;
  readonly threadId: ThreadId;
  readonly role: "user" | "assistant" | "system";
  readonly text: string;
  readonly runId?: RunId | null;
}): OrchestrationV2ConversationMessage {
  return {
    createdBy: input.role === "user" ? "user" : "agent",
    creationSource: "web",
    id: MessageId.make(input.id),
    threadId: input.threadId,
    runId: input.runId ?? null,
    nodeId: null,
    role: input.role,
    text: input.text,
    attachments: [],
    streaming: false,
    createdAt: TEST_TIMESTAMP,
    updatedAt: TEST_TIMESTAMP,
  };
}

export function makeRun(input: {
  readonly id: string;
  readonly threadId: ThreadId;
  readonly userMessageId: MessageId;
  readonly status: OrchestrationV2Run["status"];
  readonly ordinal?: number;
}): OrchestrationV2Run {
  return {
    id: RunId.make(input.id),
    threadId: input.threadId,
    ordinal: input.ordinal ?? 1,
    providerInstanceId: ProviderInstanceId.make("codex"),
    modelSelection: TEST_MODEL_SELECTION,
    providerThreadId: null,
    userMessageId: input.userMessageId,
    rootNodeId: null,
    activeAttemptId: null,
    status: input.status,
    requestedAt: TEST_TIMESTAMP,
    startedAt: input.status === "queued" ? null : TEST_TIMESTAMP,
    completedAt:
      input.status === "completed" ||
      input.status === "failed" ||
      input.status === "cancelled" ||
      input.status === "interrupted" ||
      input.status === "rolled_back"
        ? TEST_TIMESTAMP
        : null,
    checkpointId: null,
    contextHandoffId: null,
  };
}

export function makeThreadProjection(input: {
  readonly threadId: ThreadId;
  readonly title?: string;
  readonly messages?: ReadonlyArray<OrchestrationV2ConversationMessage>;
  readonly runs?: ReadonlyArray<OrchestrationV2Run>;
  readonly runtimeRequests?: OrchestrationV2ThreadProjection["runtimeRequests"];
}): OrchestrationV2ThreadProjection {
  const messages = input.messages ?? [];
  const visibleTurnItems: OrchestrationV2ThreadProjection["visibleTurnItems"] = messages.flatMap(
    (message, index) => {
      if (message.role === "system") return [];
      const itemId = TurnItemId.make(`item:${message.id}`);
      const baseFields = {
        id: itemId,
        threadId: input.threadId,
        runId: message.runId,
        nodeId: null,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: index + 1,
        status: "completed" as const,
        title: null,
        startedAt: TEST_TIMESTAMP,
        completedAt: TEST_TIMESTAMP,
        updatedAt: TEST_TIMESTAMP,
      };
      const item =
        message.role === "user"
          ? ({
              ...baseFields,
              type: "user_message" as const,
              messageId: message.id,
              inputIntent: "turn_start" as const,
              text: message.text,
              attachments: [],
              createdBy: "user" as const,
              creationSource: "web" as const,
            } as const)
          : ({
              ...baseFields,
              type: "assistant_message" as const,
              messageId: message.id,
              text: message.text,
              streaming: false,
            } as const);
      return [
        {
          position: index,
          visibility: "local" as const,
          sourceThreadId: input.threadId,
          sourceItemId: itemId,
          item,
        },
      ];
    },
  );

  return {
    thread: {
      createdBy: "user",
      creationSource: "web",
      id: input.threadId,
      projectId: null,
      workspaceRoot: null,
      title: input.title ?? "Synthetic thread",
      providerInstanceId: ProviderInstanceId.make("codex"),
      modelSelection: TEST_MODEL_SELECTION,
      runtimeMode: "full-access",
      interactionMode: "default",
      branch: null,
      worktreePath: null,
      activeProviderThreadId: null,
      lineage: {
        parentThreadId: null,
        relationshipToParent: null,
        rootThreadId: input.threadId,
      },
      forkedFrom: null,
      createdAt: TEST_TIMESTAMP,
      updatedAt: TEST_TIMESTAMP,
      archivedAt: null,
      settledOverride: null,
      settledAt: null,
      lastVisitedAt: null,
      deletedAt: null,
    },
    runs: input.runs ?? [],
    attempts: [],
    nodes: [],
    subagents: [],
    providerSessions: [],
    providerThreads: [],
    providerTurns: [],
    runtimeRequests: input.runtimeRequests ?? [],
    messages,
    plans: [],
    turnItems: visibleTurnItems.map((row) => row.item),
    checkpointScopes: [],
    checkpoints: [],
    contextHandoffs: [],
    contextTransfers: [],
    visibleTurnItems,
    updatedAt: TEST_TIMESTAMP,
  };
}

export const encodeServerConfig = Schema.encodeSync(ServerConfig);
export { EventId };
