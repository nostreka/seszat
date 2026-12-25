import {
  type AuthClientPresentationMetadata,
  type EnvironmentId,
  ORCHESTRATION_V2_WS_METHODS,
  type OrchestrationV2ShellStreamItem,
  type OrchestrationV2SubscribeShellInput,
  type OrchestrationV2SubscribeThreadInput,
  type OrchestrationV2ThreadStreamItem,
  type ServerConfig,
  type ThreadId,
  WS_METHODS,
} from "@seszat/contracts";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Random from "effect/Random";
import * as Ref from "effect/Ref";
import * as Result from "effect/Result";
import * as Schedule from "effect/Schedule";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as HttpClient from "effect/http/HttpClient";
import * as Socket from "effect/socket/Socket";

import { checkProtocolCompatibility, deriveWsBaseUrl, normalizeHttpBaseUrl } from "./endpoint.ts";
import {
  environmentMismatchError,
  isAuthorizationFailure,
  isBlockedConnectionReason,
  isRpcClientError,
  isSeszatConnectionError,
  SeszatConnectionError,
} from "./errors.ts";
import {
  type DirectAuth,
  type DirectAuthState,
  fetchEnvironmentDescriptor,
  fetchShellSnapshot,
  makeDirectAuthState,
  mapHttpErrorToConnectionError,
} from "./http.ts";
import {
  applyShellStreamItem,
  applyThreadStreamItem,
  coalesceThreadStreamItems,
  initialShellStreamState,
  initialThreadStreamState,
  type ShellStreamState,
  type ThreadStreamState,
} from "./projection.ts";
import type {
  SdkRpcInput,
  SdkRpcStreamFailure,
  SdkRpcStreamValue,
  SdkRpcSuccess,
  SdkRpcFailure,
  SdkStreamCommandRpcTag,
  SdkSubscriptionRpcTag,
  SdkUnaryRpcTag,
} from "./protocol.ts";
import {
  connectRpcSession,
  type SdkRpcSession,
  type ServerConfigSubscriptionInput,
} from "./session.ts";

const DEFAULT_CONNECT_TIMEOUT_MS = 15_000;
const DEFAULT_BASE_RETRY_DELAY_MS = 1_000;
const DEFAULT_MAX_RETRY_DELAY_MS = 60_000;
const DEFAULT_STABLE_AFTER_MS = 30_000;
const DEFAULT_SESSION_LOSS_DELAY_MS = 250;
const STREAM_FAILURE_RETRY_DELAY = Duration.seconds(1);
const MAX_STREAM_RETRY_DELAY_MS = 30_000;
const TEXT_DELTA_MISMATCH_LIMIT = 2;

export type ConnectionPhase =
  | "disconnected"
  | "connecting"
  | "connected"
  | "backoff"
  | "blocked"
  | "closed";

export interface ConnectionState {
  readonly phase: ConnectionPhase;
  readonly attempt: number;
  readonly generation: number;
  readonly lastError: SeszatConnectionError | null;
  readonly retryAtEpochMs: number | null;
  readonly environmentId: EnvironmentId | null;
  readonly serverConfig: ServerConfig | null;
}

export interface ReconnectPolicy {
  readonly enabled?: boolean;
  readonly baseDelayMs?: number;
  readonly maxDelayMs?: number;
  readonly stableAfterMs?: number;
  readonly sessionLossDelayMs?: number;
}

export interface DirectConnectionOptions {
  readonly httpBaseUrl: string;
  readonly wsBaseUrl?: string;
  readonly auth?: DirectAuth;
  readonly expectedEnvironmentId?: EnvironmentId;
  readonly label?: string;
  readonly directWebSocketHeaders?: boolean;
  readonly verifyDescriptor?: boolean;
  readonly clientMetadata?: AuthClientPresentationMetadata;
  readonly connectTimeoutMs?: number;
  readonly pingInterval?: Duration.Input;
  readonly serverConfigInput?: ServerConfigSubscriptionInput;
  readonly reconnect?: ReconnectPolicy;
  readonly autoConnect?: boolean;
}

export interface DurableSubscriptionOptions<TTag extends SdkSubscriptionRpcTag> {
  readonly onExpectedFailure?: (
    cause: Cause.Cause<SdkRpcStreamFailure<TTag>>,
  ) => Effect.Effect<void>;
  readonly retryExpectedFailureAfter?: Duration.Input;
  readonly resubscribe?: Stream.Stream<unknown>;
}

export interface ResyncingShellSubscriptionOptions {
  readonly omitIdleSubagents?: boolean;
  readonly omitOlderSettled?: boolean;
  readonly httpSnapshotFallback?: boolean;
  readonly afterSequence?: number;
}

export interface ResyncingShellUpdate {
  readonly item: OrchestrationV2ShellStreamItem;
  readonly state: ShellStreamState;
}

export interface ResyncingThreadSubscriptionOptions {
  readonly acceptLocationChanges?: boolean;
  readonly afterSequence?: number;
  readonly acceptBoundedSnapshot?: boolean;
  readonly acceptDeferredWork?: boolean;
  readonly acceptCompactTurnItems?: boolean;
  readonly acceptDedupedBodies?: boolean;
  readonly acceptCompactIds?: boolean;
  readonly acceptTextDeltas?: boolean;
  readonly acceptCompactItemBodies?: boolean;
  readonly acceptPrunedOffWindowMessages?: boolean;
}

export interface ResyncingThreadUpdate {
  readonly item: OrchestrationV2ThreadStreamItem;
  readonly state: ThreadStreamState;
}

export interface DirectConnection {
  readonly httpBaseUrl: string;
  readonly wsBaseUrl: string;
  readonly authState: DirectAuthState;
  readonly state: SubscriptionRef.SubscriptionRef<ConnectionState>;
  readonly session: SubscriptionRef.SubscriptionRef<Option.Option<SdkRpcSession>>;
  readonly connect: Effect.Effect<void>;
  readonly disconnect: Effect.Effect<void>;
  readonly reconnect: Effect.Effect<void>;
  readonly close: Effect.Effect<void>;
  readonly probe: Effect.Effect<void, SeszatConnectionError>;
  readonly waitUntilConnected: (
    timeoutMs?: number,
  ) => Effect.Effect<SdkRpcSession, SeszatConnectionError>;
  readonly currentSession: Effect.Effect<SdkRpcSession, SeszatConnectionError>;
  readonly request: <TTag extends SdkUnaryRpcTag>(
    tag: TTag,
    input: SdkRpcInput<TTag>,
  ) => Effect.Effect<SdkRpcSuccess<TTag>, SdkRpcFailure<TTag> | SeszatConnectionError>;
  readonly runStream: <TTag extends SdkStreamCommandRpcTag>(
    tag: TTag,
    input: SdkRpcInput<TTag>,
  ) => Stream.Stream<SdkRpcStreamValue<TTag>, SdkRpcStreamFailure<TTag> | SeszatConnectionError>;
  readonly subscribeDynamic: <TTag extends SdkSubscriptionRpcTag>(
    tag: TTag,
    makeInput: (session: SdkRpcSession) => Effect.Effect<SdkRpcInput<TTag>>,
    options?: DurableSubscriptionOptions<TTag>,
  ) => Stream.Stream<SdkRpcStreamValue<TTag>, SdkRpcStreamFailure<TTag>>;
  readonly subscribe: <TTag extends SdkSubscriptionRpcTag>(
    tag: TTag,
    input: SdkRpcInput<TTag>,
    options?: DurableSubscriptionOptions<TTag>,
  ) => Stream.Stream<SdkRpcStreamValue<TTag>, SdkRpcStreamFailure<TTag>>;
  readonly subscribeShell: (
    options?: ResyncingShellSubscriptionOptions,
  ) => Stream.Stream<
    ResyncingShellUpdate,
    SdkRpcStreamFailure<typeof ORCHESTRATION_V2_WS_METHODS.subscribeShell>
  >;
  readonly subscribeThread: (
    threadId: ThreadId,
    options?: ResyncingThreadSubscriptionOptions,
  ) => Stream.Stream<
    ResyncingThreadUpdate,
    SdkRpcStreamFailure<typeof ORCHESTRATION_V2_WS_METHODS.subscribeThread>
  >;
}

type ControlSignal = "connect" | "disconnect" | "reconnect" | "close";

function subscriptionRetryDelay(base: Duration.Input, retries: number): Duration.Duration {
  return Duration.millis(
    Math.min(Duration.toMillis(base) * 2 ** retries, MAX_STREAM_RETRY_DELAY_MS),
  );
}

function computeBackoffDelayMs(
  failureCount: number,
  random: number,
  baseDelayMs: number,
  maxDelayMs: number,
): number {
  const ceiling = Math.min(maxDelayMs, baseDelayMs * 2 ** failureCount);
  return Math.round(ceiling / 2 + (ceiling / 2) * random);
}

export const makeDirectConnection = Effect.fn("SeszatSdk.makeDirectConnection")(function* (
  options: DirectConnectionOptions,
): Effect.fn.Return<
  DirectConnection,
  SeszatConnectionError,
  Scope.Scope | HttpClient.HttpClient | Socket.WebSocketConstructor
> {
  const parentScope = yield* Effect.scope;
  const httpBaseUrl = yield* Effect.try({
    try: () => normalizeHttpBaseUrl(options.httpBaseUrl),
    catch: (cause) =>
      isSeszatConnectionError(cause)
        ? cause
        : new SeszatConnectionError({
            reason: "invalid-url",
            detail: `Invalid environment URL: ${options.httpBaseUrl}`,
            cause,
          }),
  });
  const wsBaseUrl =
    options.wsBaseUrl === undefined
      ? deriveWsBaseUrl(httpBaseUrl)
      : yield* Effect.try({
          try: () => deriveWsBaseUrl(options.wsBaseUrl!),
          catch: (cause) =>
            isSeszatConnectionError(cause)
              ? cause
              : new SeszatConnectionError({
                  reason: "invalid-url",
                  detail: `Invalid WebSocket URL: ${options.wsBaseUrl}`,
                  cause,
                }),
        });

  const httpClient = yield* HttpClient.HttpClient;
  const webSocketConstructor = yield* Socket.WebSocketConstructor;
  const authState = yield* makeDirectAuthState(options.auth ?? { type: "none" });
  const label = options.label ?? httpBaseUrl;
  const verifyDescriptor = options.verifyDescriptor ?? options.expectedEnvironmentId !== undefined;
  const connectTimeoutMs = options.connectTimeoutMs ?? DEFAULT_CONNECT_TIMEOUT_MS;
  const reconnectEnabled = options.reconnect?.enabled ?? true;
  const baseDelayMs = options.reconnect?.baseDelayMs ?? DEFAULT_BASE_RETRY_DELAY_MS;
  const maxDelayMs = options.reconnect?.maxDelayMs ?? DEFAULT_MAX_RETRY_DELAY_MS;
  const stableAfterMs = options.reconnect?.stableAfterMs ?? DEFAULT_STABLE_AFTER_MS;
  const sessionLossDelayMs = options.reconnect?.sessionLossDelayMs ?? DEFAULT_SESSION_LOSS_DELAY_MS;

  const state = yield* SubscriptionRef.make<ConnectionState>({
    phase: "disconnected",
    attempt: 0,
    generation: 0,
    lastError: null,
    retryAtEpochMs: null,
    environmentId: options.expectedEnvironmentId ?? null,
    serverConfig: null,
  });
  const sessionRef = yield* SubscriptionRef.make<Option.Option<SdkRpcSession>>(Option.none());
  const signals = yield* Queue.unbounded<ControlSignal>();
  const closedRef = yield* Ref.make(false);

  const sendSignal = (signal: ControlSignal) => Queue.offer(signals, signal).pipe(Effect.asVoid);

  const setState = (patch: Partial<ConnectionState>) =>
    SubscriptionRef.update(state, (current) => ({ ...current, ...patch }));

  const clearTerminalErrorForConnect = SubscriptionRef.update(state, (current): ConnectionState =>
    current.phase === "disconnected" || current.phase === "blocked"
      ? { ...current, phase: "disconnected", lastError: null, retryAtEpochMs: null }
      : current,
  );

  const clearSession = SubscriptionRef.set(sessionRef, Option.none());

  const openAttempt = Effect.fnUntraced(function* (attemptScope: Scope.Closeable) {
    if (verifyDescriptor) {
      const descriptor = yield* fetchEnvironmentDescriptor({
        httpBaseUrl,
        timeoutMs: connectTimeoutMs,
      }).pipe(
        Effect.provideService(HttpClient.HttpClient, httpClient),
        Effect.mapError(mapHttpErrorToConnectionError),
      );
      if (
        options.expectedEnvironmentId !== undefined &&
        descriptor.environmentId !== options.expectedEnvironmentId
      ) {
        return yield* environmentMismatchError({
          expected: options.expectedEnvironmentId,
          actual: descriptor.environmentId,
        });
      }
      const compatibility = checkProtocolCompatibility(descriptor);
      if (compatibility !== null) {
        return yield* compatibility;
      }
    }

    const wsAuth = yield* authState
      .resolveWebSocketAuth({
        httpBaseUrl,
        wsBaseUrl,
        ...(options.directWebSocketHeaders === undefined
          ? {}
          : { directWebSocketHeaders: options.directWebSocketHeaders }),
        ...(options.clientMetadata === undefined ? {} : { clientMetadata: options.clientMetadata }),
        timeoutMs: connectTimeoutMs,
      })
      .pipe(Effect.provideService(HttpClient.HttpClient, httpClient));

    const rpcSession = yield* connectRpcSession({
      socketUrl: wsAuth.socketUrl,
      ...(wsAuth.socketHeaders === undefined ? {} : { socketHeaders: wsAuth.socketHeaders }),
      ...(options.expectedEnvironmentId === undefined
        ? {}
        : { expectedEnvironmentId: options.expectedEnvironmentId }),
      label,
      ...(options.pingInterval === undefined ? {} : { pingInterval: options.pingInterval }),
      ...(options.serverConfigInput === undefined
        ? {}
        : { serverConfigInput: options.serverConfigInput }),
    }).pipe(
      Effect.provideService(Scope.Scope, attemptScope),
      Effect.provideService(Socket.WebSocketConstructor, webSocketConstructor),
    );

    const config = yield* rpcSession.initialConfig.pipe(
      Effect.timeoutOrElse({
        duration: Duration.millis(connectTimeoutMs),
        orElse: () =>
          Effect.fail(
            new SeszatConnectionError({
              reason: "timeout",
              detail: `${label} did not finish initial sync within ${connectTimeoutMs}ms.`,
            }),
          ),
      }),
    );

    return { rpcSession, config } as const;
  });

  const supervisorLoop = Effect.gen(function* () {
    let desired = options.autoConnect === true;
    let attempt = 0;
    let failureCount = 0;
    let generation = 0;

    while (true) {
      if (yield* Ref.get(closedRef)) {
        yield* clearSession;
        yield* setState({ phase: "closed", retryAtEpochMs: null });
        return;
      }

      if (!desired) {
        yield* clearSession;
        yield* setState({ phase: "disconnected", retryAtEpochMs: null });
        const nextSignal = yield* Queue.take(signals);
        if (nextSignal === "close") {
          yield* Ref.set(closedRef, true);
          yield* setState({ phase: "closed", retryAtEpochMs: null });
          return;
        }
        if (nextSignal === "connect" || nextSignal === "reconnect") {
          desired = true;
          failureCount = 0;
        }
        continue;
      }

      attempt += 1;
      yield* setState({ phase: "connecting", attempt, retryAtEpochMs: null });

      const attemptScope = yield* Scope.fork(parentScope);
      const attemptFiber = yield* Effect.forkChild(openAttempt(attemptScope));
      const raceResult = yield* Effect.raceFirst(
        Fiber.await(attemptFiber).pipe(Effect.map((exit) => ({ _tag: "Attempt" as const, exit }))),
        Queue.take(signals).pipe(Effect.map((signal) => ({ _tag: "Signal" as const, signal }))),
      );

      if (raceResult._tag === "Signal") {
        yield* Fiber.interrupt(attemptFiber);
        yield* Scope.close(attemptScope, Exit.void);
        if (raceResult.signal === "close") {
          yield* Ref.set(closedRef, true);
          yield* clearSession;
          yield* setState({ phase: "closed", retryAtEpochMs: null });
          return;
        }
        if (raceResult.signal === "disconnect") {
          desired = false;
        } else if (raceResult.signal === "reconnect") {
          failureCount = 0;
        }
        continue;
      }

      if (Exit.isFailure(raceResult.exit)) {
        yield* Scope.close(attemptScope, Exit.void);
        const failure =
          raceResult.exit.cause.reasons.find(Cause.isFailReason)?.error ??
          new SeszatConnectionError({
            reason: "transport",
            detail: `Connection attempt to ${label} failed unexpectedly.`,
          });

        if (isBlockedConnectionReason(failure.reason) || !reconnectEnabled) {
          desired = false;
          yield* clearSession;
          yield* setState({
            phase: isBlockedConnectionReason(failure.reason) ? "blocked" : "disconnected",
            lastError: failure,
            retryAtEpochMs: null,
          });
          const nextSignal = yield* Queue.take(signals);
          if (nextSignal === "close") {
            yield* Ref.set(closedRef, true);
            yield* setState({ phase: "closed", retryAtEpochMs: null });
            return;
          }
          if (nextSignal === "connect" || nextSignal === "reconnect") {
            desired = true;
            failureCount = 0;
          }
          continue;
        }

        const delayMs = computeBackoffDelayMs(
          failureCount,
          yield* Random.next,
          baseDelayMs,
          maxDelayMs,
        );
        failureCount += 1;
        const retryAtEpochMs = (yield* Clock.currentTimeMillis) + delayMs;
        yield* setState({ phase: "backoff", lastError: failure, retryAtEpochMs });

        const waitResult = yield* Effect.raceFirst(
          Effect.sleep(Duration.millis(delayMs)).pipe(Effect.as("timer" as const)),
          Queue.take(signals),
        );
        if (waitResult === "close") {
          yield* Ref.set(closedRef, true);
          yield* setState({ phase: "closed", retryAtEpochMs: null });
          return;
        }
        if (waitResult === "disconnect") {
          desired = false;
        } else if (waitResult === "reconnect") {
          failureCount = 0;
        }
        continue;
      }

      const { rpcSession, config } = raceResult.exit.value;
      const connectedAtMs = yield* Clock.currentTimeMillis;
      generation += 1;
      yield* SubscriptionRef.set(sessionRef, Option.some(rpcSession));
      yield* setState({
        phase: "connected",
        generation,
        lastError: null,
        retryAtEpochMs: null,
        environmentId: config.environment.environmentId,
        serverConfig: config,
      });

      const liveOutcome = yield* Effect.raceFirst(
        rpcSession.closed.pipe(
          Effect.result,
          Effect.map((result) => ({ _tag: "Closed" as const, result })),
        ),
        Queue.take(signals).pipe(Effect.map((signal) => ({ _tag: "Signal" as const, signal }))),
      );

      yield* clearSession;
      yield* Scope.close(attemptScope, Exit.void);

      if (liveOutcome._tag === "Signal") {
        if (liveOutcome.signal === "close") {
          yield* Ref.set(closedRef, true);
          yield* setState({ phase: "closed", retryAtEpochMs: null });
          return;
        }
        if (liveOutcome.signal === "disconnect") {
          desired = false;
          continue;
        }
        if (liveOutcome.signal === "reconnect") {
          failureCount = 0;
          continue;
        }
        continue;
      }

      const closeError = Result.isFailure(liveOutcome.result)
        ? liveOutcome.result.failure
        : new SeszatConnectionError({
            reason: "transport",
            detail: `${label} disconnected.`,
          });

      const stayedUpMs = (yield* Clock.currentTimeMillis) - connectedAtMs;
      if (stayedUpMs >= stableAfterMs) {
        failureCount = 0;
      }

      if (isBlockedConnectionReason(closeError.reason) || !reconnectEnabled) {
        desired = false;
        yield* setState({
          phase: isBlockedConnectionReason(closeError.reason) ? "blocked" : "disconnected",
          lastError: closeError,
          retryAtEpochMs: null,
        });
        const nextSignal = yield* Queue.take(signals);
        if (nextSignal === "close") {
          yield* Ref.set(closedRef, true);
          yield* setState({ phase: "closed", retryAtEpochMs: null });
          return;
        }
        if (nextSignal === "connect" || nextSignal === "reconnect") {
          desired = true;
          failureCount = 0;
        }
        continue;
      }

      const delayMs =
        failureCount === 0
          ? sessionLossDelayMs
          : computeBackoffDelayMs(failureCount, yield* Random.next, baseDelayMs, maxDelayMs);
      failureCount += 1;
      const retryAtEpochMs = (yield* Clock.currentTimeMillis) + delayMs;
      yield* setState({ phase: "backoff", lastError: closeError, retryAtEpochMs });

      const waitResult = yield* Effect.raceFirst(
        Effect.sleep(Duration.millis(delayMs)).pipe(Effect.as("timer" as const)),
        Queue.take(signals),
      );
      if (waitResult === "close") {
        yield* Ref.set(closedRef, true);
        yield* setState({ phase: "closed", retryAtEpochMs: null });
        return;
      }
      if (waitResult === "disconnect") {
        desired = false;
      } else if (waitResult === "reconnect") {
        failureCount = 0;
      }
    }
  });

  yield* Effect.forkScoped(supervisorLoop);
  yield* Effect.addFinalizer(() =>
    Ref.set(closedRef, true).pipe(
      Effect.andThen(sendSignal("close")),
      Effect.andThen(clearSession),
      Effect.ignore,
    ),
  );

  const currentSession: Effect.Effect<SdkRpcSession, SeszatConnectionError> = SubscriptionRef.get(
    sessionRef,
  ).pipe(
    Effect.flatMap(
      Option.match({
        onNone: () =>
          Effect.fail(
            new SeszatConnectionError({
              reason: "not-connected",
              detail: `${label} is not connected.`,
            }),
          ),
        onSome: Effect.succeed,
      }),
    ),
  );

  const waitUntilConnected = Effect.fn("SeszatSdk.waitUntilConnected")(function* (
    timeoutMs?: number,
  ): Effect.fn.Return<SdkRpcSession, SeszatConnectionError> {
    const existing = yield* SubscriptionRef.get(sessionRef);
    if (Option.isSome(existing)) return existing.value;

    type WaitEntry =
      | { readonly _tag: "Connected"; readonly session: SdkRpcSession }
      | { readonly _tag: "Terminal"; readonly state: ConnectionState };

    const waitEffect = SubscriptionRef.changes(state).pipe(
      Stream.mapEffect((current): Effect.Effect<WaitEntry | null> => {
        if (current.phase === "connected") {
          return SubscriptionRef.get(sessionRef).pipe(
            Effect.map((opt): WaitEntry | null =>
              Option.isSome(opt) ? { _tag: "Connected", session: opt.value } : null,
            ),
          );
        }
        if (
          current.phase === "blocked" ||
          current.phase === "closed" ||
          (!reconnectEnabled && current.phase === "disconnected" && current.lastError !== null)
        ) {
          return Effect.succeed<WaitEntry | null>({ _tag: "Terminal", state: current });
        }
        return Effect.succeed<WaitEntry | null>(null);
      }),
      Stream.filter((entry): entry is WaitEntry => entry !== null),
      Stream.runHead,
      Effect.flatMap(
        Option.match({
          onNone: () =>
            Effect.fail(
              new SeszatConnectionError({
                reason: "closed",
                detail: `Connection to ${label} closed.`,
              }),
            ),
          onSome: (entry) => {
            if (entry._tag === "Connected") {
              return Effect.succeed(entry.session);
            }
            return Effect.fail(
              entry.state.lastError ??
                new SeszatConnectionError({
                  reason:
                    entry.state.phase === "closed"
                      ? "closed"
                      : entry.state.phase === "blocked"
                        ? "authentication"
                        : "transport",
                  detail: `Connection to ${label} entered ${entry.state.phase} state.`,
                }),
            );
          },
        }),
      ),
    );

    if (timeoutMs === undefined) {
      return yield* waitEffect;
    }
    return yield* waitEffect.pipe(
      Effect.timeoutOrElse({
        duration: Duration.millis(timeoutMs),
        orElse: () =>
          Effect.fail(
            new SeszatConnectionError({
              reason: "timeout",
              detail: `Timed out after ${timeoutMs}ms waiting to connect to ${label}.`,
            }),
          ),
      }),
    );
  });

  const request: DirectConnection["request"] = Effect.fn("SeszatSdk.request")(function* <
    TTag extends SdkUnaryRpcTag,
  >(tag: TTag, input: SdkRpcInput<TTag>) {
    const active = yield* currentSession;
    const method = active.client[tag] as (
      payload: SdkRpcInput<TTag>,
    ) => Effect.Effect<SdkRpcSuccess<TTag>, SdkRpcFailure<TTag>>;
    return yield* method(input);
  });

  const runStream: DirectConnection["runStream"] = <TTag extends SdkStreamCommandRpcTag>(
    tag: TTag,
    input: SdkRpcInput<TTag>,
  ) =>
    Stream.unwrap(
      currentSession.pipe(
        Effect.map((active) => {
          const method = active.client[tag] as (
            payload: SdkRpcInput<TTag>,
          ) => Stream.Stream<SdkRpcStreamValue<TTag>, SdkRpcStreamFailure<TTag>>;
          return method(input);
        }),
      ),
    );

  const subscribeDynamic: DirectConnection["subscribeDynamic"] = <
    TTag extends SdkSubscriptionRpcTag,
  >(
    tag: TTag,
    makeInput: (session: SdkRpcSession) => Effect.Effect<SdkRpcInput<TTag>>,
    subscriptionOptions?: DurableSubscriptionOptions<TTag>,
  ) =>
    Stream.suspend(() => {
      const sessionChanges = SubscriptionRef.changes(sessionRef);
      const sessions =
        subscriptionOptions?.resubscribe === undefined
          ? sessionChanges
          : Stream.merge(
              sessionChanges,
              subscriptionOptions.resubscribe.pipe(
                Stream.mapEffect(() => SubscriptionRef.get(sessionRef)),
              ),
            );

      return sessions.pipe(
        Stream.switchMap(
          Option.match({
            onNone: () => Stream.empty,
            onSome: (active) => {
              const method = (
                tag === WS_METHODS.subscribeServerConfig
                  ? active.subscribeServerConfig
                  : active.client[tag]
              ) as (
                payload: SdkRpcInput<TTag>,
              ) => Stream.Stream<SdkRpcStreamValue<TTag>, SdkRpcStreamFailure<TTag>>;
              let expectedFailureRetries = 0;
              let streamFailureRetries = 0;

              const subscribeToSession = (): Stream.Stream<
                SdkRpcStreamValue<TTag>,
                SdkRpcStreamFailure<TTag>
              > =>
                Stream.suspend(() =>
                  Stream.unwrap(
                    makeInput(active).pipe(
                      Effect.map((input) =>
                        Stream.suspend(() => method(input)).pipe(
                          Stream.onFirst(() =>
                            Effect.sync(() => {
                              expectedFailureRetries = 0;
                            }),
                          ),
                        ),
                      ),
                    ),
                  ).pipe(
                    Stream.catchCause((cause) => {
                      const retryAfter = (base: Duration.Input, retries: number) =>
                        Stream.fromEffect(Effect.sleep(subscriptionRetryDelay(base, retries))).pipe(
                          Stream.drain,
                          Stream.concat(subscribeToSession()),
                        );
                      const hasOnlyExpectedFailures =
                        cause.reasons.length > 0 &&
                        cause.reasons.every((reason) => reason._tag === "Fail");
                      const isTransportFailure =
                        hasOnlyExpectedFailures &&
                        cause.reasons.every(
                          (reason) => reason._tag === "Fail" && isRpcClientError(reason.error),
                        );
                      const isChunkDecodeDefect =
                        cause.reasons.length > 0 &&
                        cause.reasons.every(
                          (reason) => reason._tag === "Die" && Schema.isSchemaError(reason.defect),
                        );
                      const resubscribesOnSameSession =
                        tag !== ORCHESTRATION_V2_WS_METHODS.searchThreadStream;

                      if (isTransportFailure && !resubscribesOnSameSession) {
                        return Stream.empty;
                      }
                      if (
                        resubscribesOnSameSession &&
                        (isTransportFailure || isChunkDecodeDefect)
                      ) {
                        return retryAfter(
                          subscriptionOptions?.retryExpectedFailureAfter ??
                            STREAM_FAILURE_RETRY_DELAY,
                          streamFailureRetries++,
                        );
                      }
                      if (
                        hasOnlyExpectedFailures &&
                        subscriptionOptions?.onExpectedFailure !== undefined
                      ) {
                        const handled = Stream.fromEffect(
                          subscriptionOptions.onExpectedFailure(cause),
                        ).pipe(Stream.drain);
                        if (
                          subscriptionOptions.retryExpectedFailureAfter === undefined ||
                          isAuthorizationFailure(cause)
                        ) {
                          return handled;
                        }
                        return handled.pipe(
                          Stream.concat(
                            retryAfter(
                              subscriptionOptions.retryExpectedFailureAfter,
                              expectedFailureRetries++,
                            ),
                          ),
                        );
                      }
                      if (Cause.hasInterruptsOnly(cause)) {
                        return Stream.empty;
                      }
                      return Stream.failCause(cause);
                    }),
                  ),
                );

              return subscribeToSession();
            },
          }),
        ),
      );
    });

  const subscribe: DirectConnection["subscribe"] = (tag, input, subscriptionOptions) =>
    subscribeDynamic(tag, () => Effect.succeed(input), subscriptionOptions);

  const subscribeShell: DirectConnection["subscribeShell"] = (shellOptions = {}) =>
    Stream.unwrap(
      Effect.gen(function* () {
        const shellStateRef = yield* Ref.make<ShellStreamState>({
          ...initialShellStreamState,
          sequence: shellOptions.afterSequence ?? 0,
        });
        const forceFullSnapshotRef = yield* Ref.make(false);
        const resubscribeQueue = yield* Queue.sliding<void>(1);

        const makeInput = Effect.fnUntraced(
          function* (): Effect.fn.Return<OrchestrationV2SubscribeShellInput> {
            const current = yield* Ref.get(shellStateRef);
            const forceFull = yield* Ref.getAndSet(forceFullSnapshotRef, false);
            const afterSequence =
              forceFull || (current.snapshot === null && shellOptions.afterSequence === undefined)
                ? undefined
                : current.sequence;
            return {
              requestCompletionMarker: true,
              ...(afterSequence === undefined ? {} : { afterSequence }),
              ...(shellOptions.httpSnapshotFallback === true && afterSequence !== undefined
                ? { httpSnapshotFallback: true as const }
                : {}),
              ...(shellOptions.omitIdleSubagents === true ? { omitIdleSubagents: true } : {}),
              ...(shellOptions.omitOlderSettled === true ? { omitOlderSettled: true } : {}),
            };
          },
        );

        return subscribeDynamic(ORCHESTRATION_V2_WS_METHODS.subscribeShell, makeInput, {
          resubscribe: Stream.fromQueue(resubscribeQueue),
        }).pipe(
          Stream.mapEffect((item) =>
            Effect.gen(function* () {
              if (item.kind === "snapshot-required") {
                const refreshed = yield* fetchShellSnapshot({
                  httpBaseUrl,
                  authState,
                  query: {
                    ...(shellOptions.omitIdleSubagents === true ? { omitIdleSubagents: true } : {}),
                    ...(shellOptions.omitOlderSettled === true ? { omitOlderSettled: true } : {}),
                  },
                }).pipe(Effect.provideService(HttpClient.HttpClient, httpClient), Effect.result);
                if (Result.isSuccess(refreshed) && !("resumable" in refreshed.success)) {
                  const snapshotItem: OrchestrationV2ShellStreamItem = {
                    kind: "snapshot",
                    snapshot: refreshed.success,
                  };
                  const nextState = yield* Ref.updateAndGet(shellStateRef, (current) =>
                    applyShellStreamItem(current, snapshotItem),
                  );
                  yield* Queue.offer(resubscribeQueue, undefined);
                  return { item: snapshotItem, state: nextState } satisfies ResyncingShellUpdate;
                }
                yield* Ref.set(forceFullSnapshotRef, true);
                const nextState = yield* Ref.updateAndGet(shellStateRef, (current) =>
                  applyShellStreamItem(current, item),
                );
                yield* Queue.offer(resubscribeQueue, undefined);
                return { item, state: nextState } satisfies ResyncingShellUpdate;
              }
              const nextState = yield* Ref.updateAndGet(shellStateRef, (current) =>
                applyShellStreamItem(current, item),
              );
              return { item, state: nextState } satisfies ResyncingShellUpdate;
            }),
          ),
        );
      }),
    );

  const subscribeThread: DirectConnection["subscribeThread"] = (threadId, threadOptions = {}) =>
    Stream.suspend(() => {
      let state: ThreadStreamState = {
        ...initialThreadStreamState,
        sequence: threadOptions.afterSequence ?? 0,
      };
      let needsSnapshot = false;
      let mismatches = 0;

      const makeInput = (): Effect.Effect<OrchestrationV2SubscribeThreadInput> =>
        Effect.gen(function* () {
          // A server that keeps sending broken deltas after opt-out must not spin.
          if (needsSnapshot && mismatches > TEXT_DELTA_MISMATCH_LIMIT) {
            yield* Effect.sleep(
              subscriptionRetryDelay(
                STREAM_FAILURE_RETRY_DELAY,
                mismatches - TEXT_DELTA_MISMATCH_LIMIT - 1,
              ),
            );
          }
          const afterSequence =
            needsSnapshot ||
            (state.projection === null && threadOptions.afterSequence === undefined)
              ? undefined
              : state.sequence;
          return {
            threadId,
            requestCompletionMarker: true,
            ...(afterSequence === undefined ? {} : { afterSequence }),
            ...(threadOptions.acceptLocationChanges === true
              ? { acceptLocationChanges: true }
              : {}),
            ...(needsSnapshot || threadOptions.acceptBoundedSnapshot === true
              ? { acceptBoundedSnapshot: true }
              : {}),
            ...(threadOptions.acceptDeferredWork === true ? { acceptDeferredWork: true } : {}),
            ...(threadOptions.acceptCompactTurnItems === true
              ? { acceptCompactTurnItems: true }
              : {}),
            ...(threadOptions.acceptDedupedBodies === true ? { acceptDedupedBodies: true } : {}),
            ...(threadOptions.acceptCompactIds === true ? { acceptCompactIds: true } : {}),
            ...(threadOptions.acceptTextDeltas === true && mismatches < TEXT_DELTA_MISMATCH_LIMIT
              ? { acceptTextDeltas: true }
              : {}),
            ...(threadOptions.acceptCompactItemBodies === true
              ? { acceptCompactItemBodies: true }
              : {}),
            ...(threadOptions.acceptPrunedOffWindowMessages === true
              ? { acceptPrunedOffWindowMessages: true }
              : {}),
          };
        });

      return subscribeDynamic(ORCHESTRATION_V2_WS_METHODS.subscribeThread, makeInput).pipe(
        Stream.mapArray(
          (chunk) =>
            coalesceThreadStreamItems(chunk, state.sequence) as [
              OrchestrationV2ThreadStreamItem,
              ...Array<OrchestrationV2ThreadStreamItem>,
            ],
        ),
        Stream.mapEffect((item) =>
          Effect.sync(() => {
            if (item.kind === "snapshot") needsSnapshot = false;
            if (needsSnapshot && item.kind !== "locations-changed") return null;
            state = applyThreadStreamItem(state, item);
            // Only an unapplied new delta is a mismatch. Coalescing can skip sequences.
            if (item.kind === "text-delta" && item.sequence > state.sequence) {
              if (state.projection === null && threadOptions.afterSequence !== undefined) {
                // A cursor-only consumer applies raw items against its own projection.
                state = { ...state, sequence: item.sequence };
              } else {
                mismatches++;
                needsSnapshot = true;
                state = { ...state, synchronized: false };
              }
            }
            return { item, state };
          }),
        ),
        Stream.filter((update) => update !== null),
        // Close the old RPC before restarting so even the rest of this chunk is discarded.
        Stream.takeUntil(({ item }) => needsSnapshot && item.kind === "text-delta"),
        Stream.repeat(Schedule.while(Schedule.forever, () => needsSnapshot)),
      );
    });

  const probe = currentSession.pipe(Effect.flatMap((active) => active.probe));

  return {
    httpBaseUrl,
    wsBaseUrl,
    authState,
    state,
    session: sessionRef,
    connect: clearTerminalErrorForConnect.pipe(Effect.andThen(sendSignal("connect"))),
    disconnect: sendSignal("disconnect"),
    reconnect: clearTerminalErrorForConnect.pipe(Effect.andThen(sendSignal("reconnect"))),
    close: Ref.set(closedRef, true).pipe(Effect.andThen(sendSignal("close"))),
    probe,
    waitUntilConnected,
    currentSession,
    request,
    runStream,
    subscribeDynamic,
    subscribe,
    subscribeShell,
    subscribeThread,
  } satisfies DirectConnection;
});
