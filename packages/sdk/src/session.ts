import {
  type EnvironmentId,
  type ServerConfig,
  type ServerConfigStreamEvent,
  WS_METHODS,
  WsSubscribeServerConfigRpc,
} from "@seszat/contracts";
import * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Equal from "effect/Equal";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Ref from "effect/Ref";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import type * as Rpc from "effect/rpc/Rpc";
import * as RpcClient from "effect/rpc/RpcClient";
import * as RpcClientError from "effect/rpc/RpcClientError";
import * as RpcSerialization from "effect/rpc/RpcSerialization";
import * as Socket from "effect/socket/Socket";

import { environmentMismatchError, SeszatConnectionError } from "./errors.ts";
import {
  applyServerConfigProjection,
  expandServerConfigStreamEvent,
  type ServerConfigProjection,
  withoutEphemeralServerConfigFields,
} from "./projection.ts";
import { makeWsRpcProtocolClient, PING_TIMEOUT, type WsRpcProtocolClient } from "./protocol.ts";
import { joinSocketFrameParts, SOCKET_FRAME_PARTS_QUERY_PARAM } from "./socketFrameParts.ts";

const SOCKET_OPEN_TIMEOUT = "15 seconds";
const PING_TIMEOUT_SECONDS = Duration.toSeconds(PING_TIMEOUT);
const isSocketErrorReason = Schema.is(Socket.SocketErrorReason);

export type ServerConfigSubscriptionInput = Parameters<
  WsRpcProtocolClient[typeof WS_METHODS.subscribeServerConfig]
>[0];

type ServerConfigSubscriptionError =
  | Rpc.ErrorExit<typeof WsSubscribeServerConfigRpc>
  | RpcClientError.RpcClientError;

type InitialConfigError = Effect.Error<
  ReturnType<WsRpcProtocolClient[typeof WS_METHODS.serverGetConfig]>
>;
type ProbeError = Effect.Error<ReturnType<WsRpcProtocolClient[typeof WS_METHODS.serverProbe]>>;

export interface SdkRpcSession {
  readonly client: WsRpcProtocolClient;
  readonly initialConfig: Effect.Effect<ServerConfig, SeszatConnectionError>;
  readonly currentConfig: Effect.Effect<ServerConfig, SeszatConnectionError>;
  readonly subscribeServerConfig: (
    input?: ServerConfigSubscriptionInput,
  ) => Stream.Stream<ServerConfigStreamEvent, ServerConfigSubscriptionError>;
  readonly ready: Effect.Effect<void, SeszatConnectionError>;
  readonly probe: Effect.Effect<void, SeszatConnectionError>;
  readonly closed: Effect.Effect<never, SeszatConnectionError>;
}

export interface ConnectRpcSessionInput {
  readonly socketUrl: string;
  readonly socketHeaders?: Readonly<Record<string, string>>;
  readonly expectedEnvironmentId?: EnvironmentId;
  readonly label?: string;
  readonly pingInterval?: Duration.Input;
  readonly serverConfigInput?: ServerConfigSubscriptionInput;
}

interface ServerConfigReplayState {
  readonly projection: ServerConfigProjection;
  readonly revision: number;
}

interface BufferedServerConfigEvent {
  readonly event: ServerConfigStreamEvent;
  readonly replay: ServerConfigReplayState;
  readonly revision: number;
}

function replayEvents(state: ServerConfigReplayState): ReadonlyArray<ServerConfigStreamEvent> {
  return [
    {
      version: 1 as const,
      type: "snapshot" as const,
      config: withoutEphemeralServerConfigFields(state.projection.config),
    },
  ];
}

function mapSessionRpcError(
  error: InitialConfigError | ProbeError | ServerConfigSubscriptionError | SeszatConnectionError,
  socketFailure: () => SeszatConnectionError,
): SeszatConnectionError {
  switch (error._tag) {
    case "SeszatConnectionError":
      return error;
    case "EnvironmentAuthorizationError":
      return new SeszatConnectionError({
        reason: "permission",
        detail: error.message,
        cause: error,
      });
    case "KeybindingsConfigParseError":
    case "ServerSettingsError":
      return new SeszatConnectionError({
        reason: "remote-unavailable",
        detail: error.message,
        cause: error,
      });
    case "RpcClientError":
      return isSocketErrorReason(error.reason)
        ? socketFailure()
        : new SeszatConnectionError({
            reason: "transport",
            detail: error.message,
            cause: error,
          });
  }
}

export const connectRpcSession = Effect.fn("SeszatSdk.connectRpcSession")(function* (
  input: ConnectRpcSessionInput,
): Effect.fn.Return<
  SdkRpcSession,
  SeszatConnectionError,
  Scope.Scope | Socket.WebSocketConstructor
> {
  const webSocketConstructor = yield* Socket.WebSocketConstructor;
  const hostLabel = input.label ?? input.socketUrl;
  const defaultConfigInput: ServerConfigSubscriptionInput = {
    omitKeybindings: true,
    workspaceSnapshotsOnDemand: true,
    ...input.serverConfigInput,
  };

  const connected = yield* Deferred.make<void>();
  const disconnected = yield* Deferred.make<never, SeszatConnectionError>();
  let pingTimedOut = false;

  const socketFailure = () =>
    new SeszatConnectionError({
      reason: "transport",
      detail: !Deferred.isDoneUnsafe(connected)
        ? `Could not establish a WebSocket connection to ${hostLabel}.`
        : pingTimedOut
          ? `${hostLabel} stopped responding for ${PING_TIMEOUT_SECONDS}s.`
          : `${hostLabel} disconnected.`,
    });
  const mapRpcError = (error: Parameters<typeof mapSessionRpcError>[0]) =>
    mapSessionRpcError(error, socketFailure);

  const hooks = RpcClient.ConnectionHooks.of({
    onConnect: Deferred.succeed(connected, undefined).pipe(Effect.asVoid),
    onDisconnect: Effect.suspend(() => Deferred.fail(disconnected, socketFailure())).pipe(
      Effect.asVoid,
    ),
  });

  const socketUrl = new URL(input.socketUrl);
  socketUrl.searchParams.set(SOCKET_FRAME_PARTS_QUERY_PARAM, "1");

  const layerSocket = Layer.effect(
    Socket.Socket,
    Effect.map(Effect.service(Socket.Socket), joinSocketFrameParts),
  ).pipe(
    Layer.provide(
      Socket.layerWebSocket(socketUrl.toString(), {
        openTimeout: SOCKET_OPEN_TIMEOUT,
        ...(input.socketHeaders === undefined ? {} : { headers: input.socketHeaders }),
      }),
    ),
    Layer.provide(Layer.succeed(Socket.WebSocketConstructor, webSocketConstructor)),
  );

  const layerProtocol = Layer.effect(
    RpcClient.Protocol,
    RpcClient.makeProtocolSocket({
      ...(input.pingInterval === undefined ? {} : { pingInterval: input.pingInterval }),
      pingTimeout: PING_TIMEOUT,
      retryTransientErrors: false,
      retryPolicy: Schedule.recurs(0),
      onPingTimeout: Effect.sync(() => {
        pingTimedOut = true;
      }),
    }).pipe(
      Effect.map((protocol) => ({
        ...protocol,
        send: (clientId, request, transferables) =>
          request._tag === "Request" || !Deferred.isDoneUnsafe(disconnected)
            ? protocol.send(clientId, request, transferables)
            : Effect.void,
      })),
    ),
  ).pipe(
    Layer.provide(
      Layer.mergeAll(
        layerSocket,
        RpcSerialization.layerJson,
        Layer.succeed(RpcClient.ConnectionHooks, hooks),
      ),
    ),
  );

  const protocolContext = yield* Layer.build(layerProtocol);
  const protocolClient = yield* makeWsRpcProtocolClient.pipe(Effect.provide(protocolContext));

  const initialConfigDeferred = yield* Deferred.make<ServerConfig>();
  const serverConfigExit = yield* Deferred.make<
    void,
    ServerConfigSubscriptionError | SeszatConnectionError
  >();
  const configSubscriptionClosed = yield* Deferred.make<never, SeszatConnectionError>();
  const serverConfigState = yield* Ref.make(Option.none<ServerConfigReplayState>());
  const serverConfigUpdates = yield* PubSub.sliding<BufferedServerConfigEvent>(64);
  const configEndedError = new SeszatConnectionError({
    reason: "remote-unavailable",
    detail: `${hostLabel} config subscription ended.`,
  });

  let closingSession = false;
  const serverConfigSource = protocolClient[WS_METHODS.subscribeServerConfig](
    defaultConfigInput,
  ).pipe(
    Stream.runForEach((wireEvent) =>
      Effect.gen(function* () {
        const event = expandServerConfigStreamEvent(wireEvent);
        const isInitialConfig =
          event.type === "snapshot" && !Deferred.isDoneUnsafe(initialConfigDeferred);
        const buffered = yield* Ref.modify(serverConfigState, (current) => {
          const projection = applyServerConfigProjection(
            Option.map(current, (state) => state.projection),
            event,
          );
          if (Option.isNone(projection)) {
            return [Option.none<BufferedServerConfigEvent>(), current] as const;
          }
          const next: ServerConfigReplayState = {
            projection: projection.value,
            revision: Option.match(current, {
              onNone: () => 1,
              onSome: (state) => state.revision + 1,
            }),
          };
          return [
            Option.some({ event, replay: next, revision: next.revision }),
            Option.some(next),
          ] as const;
        });
        if (!isInitialConfig && Option.isSome(buffered)) {
          yield* PubSub.publish(serverConfigUpdates, buffered.value);
        }
        if (event.type === "snapshot") {
          yield* Deferred.succeed(initialConfigDeferred, event.config);
        }
      }),
    ),
    Effect.catchDefect((defect) =>
      Schema.isSchemaError(defect)
        ? Effect.fail(
            Deferred.isDoneUnsafe(initialConfigDeferred)
              ? new SeszatConnectionError({
                  reason: "remote-unavailable",
                  detail: `${hostLabel} sent an unreadable server configuration update.`,
                  cause: defect,
                })
              : new SeszatConnectionError({
                  reason: "unsupported-protocol",
                  detail: `${hostLabel} sent an incompatible server configuration.`,
                  cause: defect,
                }),
          )
        : Effect.die(defect),
    ),
    Effect.onExit((exit) => {
      if (Exit.isSuccess(exit) || (Cause.hasInterruptsOnly(exit.cause) && !closingSession)) {
        return Effect.all([
          Deferred.succeed(serverConfigExit, undefined),
          Deferred.fail(configSubscriptionClosed, configEndedError),
        ]).pipe(Effect.asVoid);
      }
      if (Cause.hasInterruptsOnly(exit.cause)) {
        return Effect.void;
      }
      return Effect.all([
        Deferred.failCause(serverConfigExit, exit.cause),
        Deferred.failCause(configSubscriptionClosed, Cause.map(exit.cause, mapRpcError)),
      ]).pipe(Effect.asVoid);
    }),
  );

  yield* serverConfigSource.pipe(Effect.forkScoped);
  yield* Effect.addFinalizer(() =>
    Effect.sync(() => {
      closingSession = true;
    }),
  );

  const initialConfig = Effect.raceFirst(
    Deferred.await(initialConfigDeferred),
    Deferred.await(serverConfigExit).pipe(
      Effect.mapError(mapRpcError),
      Effect.flatMap(() => Effect.fail(configEndedError)),
    ),
  ).pipe(
    Effect.filterOrElse(
      (config) =>
        input.expectedEnvironmentId === undefined ||
        config.environment.environmentId === input.expectedEnvironmentId,
      (config) =>
        environmentMismatchError({
          expected: input.expectedEnvironmentId!,
          actual: config.environment.environmentId,
        }),
    ),
  );

  const serverConfigEvents = Stream.unwrap(
    Effect.gen(function* () {
      const subscription = yield* PubSub.subscribe(serverConfigUpdates);
      const snapshot = yield* Ref.get(serverConfigState);
      if (Option.isNone(snapshot)) return Stream.empty;
      const updates = Stream.fromSubscription(subscription).pipe(
        Stream.filter((buffered) => buffered.revision > snapshot.value.revision),
        Stream.mapAccum(
          () => snapshot.value.revision,
          (revision, buffered) => [
            buffered.revision,
            buffered.revision === revision + 1 ? [buffered.event] : replayEvents(buffered.replay),
          ],
        ),
      );
      const terminal = Stream.fromEffect(Deferred.await(serverConfigExit)).pipe(Stream.drain);
      return Stream.concat(
        Stream.fromIterable(replayEvents(snapshot.value)),
        Stream.merge(updates, terminal, { haltStrategy: "either" }),
      );
    }),
  ).pipe(
    Stream.catchCause((cause) => {
      if (Cause.hasInterruptsOnly(cause)) {
        return Stream.failCause(
          Cause.fromReasons<never>(cause.reasons.filter(Cause.isInterruptReason)),
        );
      }
      return Stream.fail(
        new RpcClientError.RpcClientError({
          reason: new RpcClientError.RpcClientDefect({
            message: `${hostLabel} config subscription failed.`,
            cause,
          }),
        }),
      );
    }),
  );

  const validatedInitialConfig = initialConfig.pipe(
    Effect.mapError(
      (cause) =>
        new RpcClientError.RpcClientError({
          reason: new RpcClientError.RpcClientDefect({
            message: `${hostLabel} config subscription failed.`,
            cause,
          }),
        }),
    ),
  );

  const subscribeServerConfig: SdkRpcSession["subscribeServerConfig"] = (
    subscriptionInput = defaultConfigInput,
  ) =>
    Stream.unwrap(
      validatedInitialConfig.pipe(
        Effect.as(
          Equal.equals(subscriptionInput, defaultConfigInput)
            ? serverConfigEvents
            : protocolClient[WS_METHODS.subscribeServerConfig]({
                ...subscriptionInput,
                workspaceSnapshotsOnDemand: true,
              }),
        ),
      ),
    );

  const probe = initialConfig.pipe(
    Effect.flatMap(() =>
      protocolClient[WS_METHODS.serverProbe]({}).pipe(Effect.mapError(mapRpcError), Effect.asVoid),
    ),
  );

  return {
    client: protocolClient,
    initialConfig,
    currentConfig: Effect.gen(function* () {
      const initial = yield* initialConfig;
      const current = yield* Ref.get(serverConfigState);
      return Option.isSome(current) ? current.value.projection.config : initial;
    }),
    subscribeServerConfig,
    ready: initialConfig.pipe(Effect.asVoid),
    probe,
    closed: Deferred.await(configSubscriptionClosed),
  } satisfies SdkRpcSession;
});
