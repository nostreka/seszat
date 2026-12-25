import {
  AuthAccessTokenType,
  type AuthClientPresentationMetadata,
  type AuthCreatePairingCredentialInput,
  AuthEnvironmentBootstrapTokenType,
  type AuthEnvironmentScope,
  AuthTokenExchangeGrantType,
  type AuthWebSocketTicketResult,
  type AuthWebSocketTicketUse,
  type EnvironmentId,
  EnvironmentHttpApi,
  type ExecutionEnvironmentDescriptor,
  ORCHESTRATION_PROTOCOL_HEADER,
  ORCHESTRATION_PROTOCOL_VERSION_TEXT,
  type ThreadId,
} from "@seszat/contracts";
import * as Clock from "effect/Clock";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Redacted from "effect/Redacted";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import { FetchHttpClient, HttpClient, HttpClientError, type HttpMethod } from "effect/http";
import * as HttpApiClient from "effect/http-api/HttpApiClient";

import {
  appendDirectConnectionParams,
  checkProtocolCompatibility,
  type DirectPairingInput,
  endpointUrl,
  normalizeHttpBaseUrl,
  parseDirectPairingTarget,
  rpcSocketUrl,
} from "./endpoint.ts";
import {
  environmentMismatchError,
  isEnvironmentHttpCommonError,
  isSeszatConnectionError,
  isSeszatHttpError,
  SeszatConnectionError,
  SeszatHttpError,
} from "./errors.ts";

const DEFAULT_HTTP_TIMEOUT_MS = 10_000;
export const DPOP_REFRESH_SKEW_MS = 60_000;
const OAUTH_SCOPE_TOKEN = /^[\u0021\u0023-\u005b\u005d-\u007e]+$/u;

export interface DpopProofInput {
  readonly method: HttpMethod.HttpMethod;
  readonly url: string;
  readonly accessToken?: string;
}

export interface DpopSigner {
  readonly createProof: (
    input: DpopProofInput,
  ) => Effect.Effect<string, SeszatConnectionError | SeszatHttpError | Error>;
}

export type DirectCredential =
  | {
      readonly type: "bearer";
      readonly token: string;
    }
  | {
      readonly type: "dpop";
      readonly accessToken: string;
      readonly expiresAtEpochMs: number;
    };

export type DirectAuth =
  | { readonly type: "none" }
  | { readonly type: "cookie" }
  | { readonly type: "bearer"; readonly token: string }
  | {
      readonly type: "dpop";
      readonly accessToken: string;
      readonly expiresAtEpochMs: number;
      readonly signer: DpopSigner;
      readonly onCredentialUpdated?: (credential: {
        readonly accessToken: string;
        readonly expiresAtEpochMs: number;
      }) => Effect.Effect<void> | void;
    };

export interface AuthHeaders {
  readonly authorization?: string;
  readonly dpop?: string;
}

export interface PairedDirectConnection {
  readonly environmentId: EnvironmentId;
  readonly label: string;
  readonly httpBaseUrl: string;
  readonly wsBaseUrl: string;
  readonly descriptor: ExecutionEnvironmentDescriptor;
  readonly credential: DirectCredential;
  readonly scopes: ReadonlyArray<string>;
  readonly expiresInSeconds: number;
}

export interface ShellSnapshotQuery {
  readonly omitIdleSubagents?: boolean;
  readonly omitOlderSettled?: boolean;
  readonly resumeFrom?: string;
}

export interface ThreadBoundedSnapshotQuery {
  readonly deferWork?: boolean;
  readonly compactTurnItems?: boolean;
  readonly dedupeBodies?: boolean;
  readonly compactIds?: boolean;
  readonly compactItemBodies?: boolean;
}

export interface ThreadHistoryPageQuery {
  readonly cursor: string;
  readonly throughEntryId?: string;
  readonly view?: "conversation" | "activity" | "work";
  readonly deferWork?: boolean;
  readonly detach?: boolean;
  readonly compactIds?: boolean;
  readonly compactItemBodies?: boolean;
}

export interface PreparedWebSocketAuth {
  readonly socketUrl: string;
  readonly socketHeaders?: Readonly<Record<string, string>>;
}

export interface DirectAuthState {
  readonly currentAuth: Effect.Effect<DirectAuth>;
  readonly buildHeaders: (
    method: HttpMethod.HttpMethod,
    url: string,
  ) => Effect.Effect<AuthHeaders, SeszatHttpError>;
  readonly refreshDpop: (
    httpBaseUrl: string,
    rejectedAccessToken?: string,
    timeoutMs?: number,
  ) => Effect.Effect<
    Extract<DirectAuth, { readonly type: "dpop" }>,
    SeszatHttpError,
    HttpClient.HttpClient
  >;
  readonly resolveWebSocketAuth: (input: {
    readonly httpBaseUrl: string;
    readonly wsBaseUrl: string;
    readonly directWebSocketHeaders?: boolean;
    readonly clientMetadata?: AuthClientPresentationMetadata;
    readonly timeoutMs?: number;
  }) => Effect.Effect<PreparedWebSocketAuth, SeszatConnectionError, HttpClient.HttpClient>;
}

export function layerHttpClient(
  fetchFn?: typeof globalThis.fetch,
): Layer.Layer<HttpClient.HttpClient> {
  return fetchFn === undefined
    ? FetchHttpClient.layer
    : FetchHttpClient.layer.pipe(Layer.provide(Layer.succeed(FetchHttpClient.Fetch, fetchFn)));
}

function encodeScopes(scopes: ReadonlyArray<AuthEnvironmentScope>): string {
  const unique = [...new Set(scopes)];
  if (unique.length === 0 || unique.some((scope) => !OAUTH_SCOPE_TOKEN.test(scope))) {
    throw new SeszatConnectionError({
      reason: "invalid-pairing",
      detail: "Requested OAuth scopes must be non-empty valid scope tokens.",
    });
  }
  return unique.join(" ");
}

function tokenExchangeClientFields(metadata: AuthClientPresentationMetadata | undefined) {
  const displayOs = metadata?.os;
  return {
    ...(metadata?.label ? { client_label: metadata.label } : {}),
    ...(metadata?.deviceType ? { client_device_type: metadata.deviceType } : {}),
    ...(displayOs && displayOs !== "unknown" && displayOs !== "other"
      ? { client_os: displayOs }
      : {}),
  };
}

type EnvironmentHttpApiGroup = keyof typeof EnvironmentHttpApi.groups;

const buildGroupClient = <Group extends EnvironmentHttpApiGroup>(
  httpClient: HttpClient.HttpClient,
  group: Group,
  baseUrl: string,
) => HttpApiClient.group(EnvironmentHttpApi, { httpClient, group, baseUrl });

const groupClients = new WeakMap<HttpClient.HttpClient, Map<string, unknown>>();
const urlBuilders = new Map<string, HttpApiClient.UrlBuilder<typeof EnvironmentHttpApi>>();

export function makeEnvironmentHttpApiGroupClient<Group extends EnvironmentHttpApiGroup>(
  httpBaseUrl: string,
  group: Group,
) {
  return Effect.flatMap(HttpClient.HttpClient, (httpClient) => {
    const baseUrl = normalizeHttpBaseUrl(httpBaseUrl);
    const key = `${group} ${baseUrl}`;
    let clients = groupClients.get(httpClient);
    if (clients === undefined) {
      clients = new Map();
      groupClients.set(httpClient, clients);
    }
    const cached = clients.get(key) as
      | Effect.Success<ReturnType<typeof buildGroupClient<Group>>>
      | undefined;
    if (cached !== undefined) return Effect.succeed(cached);
    return buildGroupClient(httpClient, group, baseUrl).pipe(
      Effect.map((client) => {
        clients.set(key, client);
        return client;
      }),
    );
  });
}

export function makeEnvironmentHttpApiUrlBuilder(httpBaseUrl: string) {
  const baseUrl = normalizeHttpBaseUrl(httpBaseUrl);
  let builder = urlBuilders.get(baseUrl);
  if (builder === undefined) {
    builder = HttpApiClient.urlBuilder(EnvironmentHttpApi, { baseUrl });
    urlBuilders.set(baseUrl, builder);
  }
  return builder;
}

function mapRawHttpFailure(requestUrl: string, cause: unknown): SeszatHttpError {
  if (isSeszatHttpError(cause)) {
    return cause;
  }
  if (isEnvironmentHttpCommonError(cause)) {
    return new SeszatHttpError({
      requestUrl,
      reason: "api",
      detail: cause.message,
      apiError: cause,
      status:
        cause._tag === "EnvironmentRequestInvalidError"
          ? 400
          : cause._tag === "EnvironmentAuthInvalidError"
            ? 401
            : cause._tag === "EnvironmentResourceNotFoundError"
              ? 404
              : cause._tag === "EnvironmentInternalError"
                ? 500
                : 403,
      cause,
    });
  }
  if (Schema.isSchemaError(cause)) {
    return new SeszatHttpError({
      requestUrl,
      reason: "invalid-response",
      detail: `Host returned an invalid response from ${requestUrl}.`,
      cause,
    });
  }
  if (HttpClientError.isHttpClientError(cause) && cause.response !== undefined) {
    const status = cause.response.status;
    if (status < 200 || status >= 300) {
      return new SeszatHttpError({
        requestUrl,
        reason: "undeclared-status",
        detail: `Host returned HTTP ${status} for ${requestUrl}.`,
        status,
        cause,
      });
    }
    return new SeszatHttpError({
      requestUrl,
      reason: "invalid-response",
      detail: `Host returned an invalid response from ${requestUrl}.`,
      status,
      cause,
    });
  }
  return new SeszatHttpError({
    requestUrl,
    reason: "fetch",
    detail: `Request to ${requestUrl} failed (${String(cause)}).`,
    cause,
  });
}

export function executeHttpRequest<A, E, R>(
  requestUrl: string,
  timeoutMs: number,
  request: Effect.Effect<A, E, R>,
): Effect.Effect<A, SeszatHttpError, R> {
  return request.pipe(
    Effect.timeoutOption(Duration.millis(timeoutMs)),
    Effect.flatMap(
      Option.match({
        onNone: () =>
          Effect.fail(
            new SeszatHttpError({
              requestUrl,
              reason: "timeout",
              detail: `Request to ${requestUrl} timed out after ${timeoutMs}ms.`,
            }),
          ),
        onSome: Effect.succeed,
      }),
    ),
    Effect.mapError((cause) => mapRawHttpFailure(requestUrl, cause)),
  );
}

export function mapHttpErrorToConnectionError(error: SeszatHttpError): SeszatConnectionError {
  if (error.reason === "timeout") {
    return new SeszatConnectionError({
      reason: "timeout",
      detail: error.detail,
      cause: error,
    });
  }
  if (error.reason === "fetch") {
    return new SeszatConnectionError({
      reason: "network",
      detail: error.detail,
      cause: error,
    });
  }
  if (error.apiError !== undefined) {
    switch (error.apiError._tag) {
      case "EnvironmentAuthInvalidError":
        return new SeszatConnectionError({
          reason: "authentication",
          detail: error.apiError.message,
          httpStatus: 401,
          cause: error,
        });
      case "EnvironmentScopeRequiredError":
      case "EnvironmentOperationForbiddenError":
        return new SeszatConnectionError({
          reason: "permission",
          detail: error.apiError.message,
          httpStatus: 403,
          cause: error,
        });
      case "EnvironmentRequestInvalidError":
        return new SeszatConnectionError({
          reason: "protocol",
          detail: error.apiError.message,
          httpStatus: 400,
          cause: error,
        });
      case "EnvironmentResourceNotFoundError":
        return new SeszatConnectionError({
          reason: "remote-unavailable",
          detail: error.apiError.message,
          httpStatus: 404,
          cause: error,
        });
      case "EnvironmentInternalError":
        return new SeszatConnectionError({
          reason: "remote-unavailable",
          detail: error.apiError.message,
          httpStatus: 500,
          cause: error,
        });
    }
  }
  if (error.status === 401) {
    return new SeszatConnectionError({
      reason: "authentication",
      detail: error.detail,
      httpStatus: error.status,
      cause: error,
    });
  }
  if (error.status === 403) {
    return new SeszatConnectionError({
      reason: "permission",
      detail: error.detail,
      httpStatus: error.status,
      cause: error,
    });
  }
  return new SeszatConnectionError({
    reason: error.reason === "invalid-response" ? "protocol" : "remote-unavailable",
    detail: error.detail,
    ...(error.status === undefined ? {} : { httpStatus: error.status }),
    cause: error,
  });
}

function withCookieInit<A, E, R>(
  auth: DirectAuth,
  request: Effect.Effect<A, E, R>,
): Effect.Effect<A, E, R> {
  return auth.type === "cookie"
    ? Effect.provideService(request, FetchHttpClient.RequestInit, { credentials: "include" })
    : request;
}

export function withOrchestrationProtocolHeader(headers: AuthHeaders) {
  return {
    ...headers,
    [ORCHESTRATION_PROTOCOL_HEADER]: ORCHESTRATION_PROTOCOL_VERSION_TEXT,
  } as const;
}

const buildAuthHeadersFor = Effect.fn("SeszatHttp.buildAuthHeadersFor")(function* (
  auth: DirectAuth,
  method: HttpMethod.HttpMethod,
  requestUrl: string,
): Effect.fn.Return<AuthHeaders, SeszatHttpError> {
  if (auth.type === "none" || auth.type === "cookie") {
    return {};
  }
  if (auth.type === "bearer") {
    return { authorization: `Bearer ${auth.token}` };
  }
  const proof = yield* auth.signer
    .createProof({ method, url: requestUrl, accessToken: auth.accessToken })
    .pipe(
      Effect.mapError(
        (cause) =>
          new SeszatHttpError({
            requestUrl,
            reason: "fetch",
            detail: "Could not sign DPoP authorization proof.",
            cause,
          }),
      ),
    );
  return {
    authorization: `DPoP ${auth.accessToken}`,
    dpop: proof,
  };
});

export const fetchEnvironmentDescriptor = Effect.fn("SeszatHttp.fetchEnvironmentDescriptor")(
  function* (input: { readonly httpBaseUrl: string; readonly timeoutMs?: number }) {
    const baseUrl = normalizeHttpBaseUrl(input.httpBaseUrl);
    const client = yield* makeEnvironmentHttpApiGroupClient(baseUrl, "metadata");
    return yield* executeHttpRequest(
      endpointUrl(baseUrl, "/.well-known/seszat/environment"),
      input.timeoutMs ?? DEFAULT_HTTP_TIMEOUT_MS,
      client.descriptor(),
    );
  },
);

export const exchangeBootstrapToken = Effect.fn("SeszatHttp.exchangeBootstrapToken")(
  function* (input: {
    readonly httpBaseUrl: string;
    readonly credential: string;
    readonly credentialType?: typeof AuthEnvironmentBootstrapTokenType | typeof AuthAccessTokenType;
    readonly scopes?: ReadonlyArray<AuthEnvironmentScope>;
    readonly clientMetadata?: AuthClientPresentationMetadata;
    readonly dpopProof?: string;
    readonly timeoutMs?: number;
  }) {
    const baseUrl = normalizeHttpBaseUrl(input.httpBaseUrl);
    const client = yield* makeEnvironmentHttpApiGroupClient(baseUrl, "auth");
    return yield* executeHttpRequest(
      endpointUrl(baseUrl, "/oauth/token"),
      input.timeoutMs ?? DEFAULT_HTTP_TIMEOUT_MS,
      client.token({
        headers: input.dpopProof === undefined ? {} : { dpop: input.dpopProof },
        payload: {
          grant_type: AuthTokenExchangeGrantType,
          subject_token: input.credential,
          subject_token_type: input.credentialType ?? AuthEnvironmentBootstrapTokenType,
          requested_token_type: AuthAccessTokenType,
          ...(input.scopes === undefined ? {} : { scope: encodeScopes(input.scopes) }),
          ...tokenExchangeClientFields(input.clientMetadata),
        },
      }),
    );
  },
);

const webSocketTicketPath = (use: AuthWebSocketTicketUse | undefined) =>
  use === undefined ? "/api/auth/websocket-ticket" : `/api/auth/websocket-ticket/${use}`;

export const issueWebSocketTicket = Effect.fn("SeszatHttp.issueWebSocketTicket")(function* (input: {
  readonly httpBaseUrl: string;
  readonly auth: DirectAuth;
  readonly use?: AuthWebSocketTicketUse;
  readonly timeoutMs?: number;
}): Effect.fn.Return<AuthWebSocketTicketResult, SeszatHttpError, HttpClient.HttpClient> {
  const baseUrl = normalizeHttpBaseUrl(input.httpBaseUrl);
  const client = yield* makeEnvironmentHttpApiGroupClient(baseUrl, "auth");
  const timeoutMs = input.timeoutMs ?? DEFAULT_HTTP_TIMEOUT_MS;
  const issue = Effect.fnUntraced(function* (use: AuthWebSocketTicketUse | undefined) {
    const requestUrl = endpointUrl(baseUrl, webSocketTicketPath(use));
    const headers = yield* buildAuthHeadersFor(input.auth, "POST", requestUrl);
    return yield* withCookieInit(
      input.auth,
      executeHttpRequest(
        requestUrl,
        timeoutMs,
        use === undefined
          ? client.webSocketTicket({ headers })
          : client.webSocketTicketFor({ headers, params: { use } }),
      ),
    );
  });

  if (input.use === undefined) {
    return yield* issue(undefined);
  }
  return yield* issue(input.use).pipe(
    Effect.catchIf(
      (error) => error.reason === "undeclared-status" && error.status === 404,
      () => issue(undefined),
    ),
  );
});

export const pairDirect = Effect.fn("SeszatHttp.pairDirect")(function* (
  input: DirectPairingInput & {
    readonly expectedEnvironmentId?: EnvironmentId;
    readonly scopes?: ReadonlyArray<AuthEnvironmentScope>;
    readonly clientMetadata?: AuthClientPresentationMetadata;
    readonly dpopSigner?: DpopSigner;
    readonly timeoutMs?: number;
  },
): Effect.fn.Return<PairedDirectConnection, SeszatConnectionError, HttpClient.HttpClient> {
  const target = yield* Effect.try({
    try: () => parseDirectPairingTarget(input),
    catch: (cause) =>
      isSeszatConnectionError(cause)
        ? cause
        : new SeszatConnectionError({
            reason: "invalid-pairing",
            detail: "Invalid pairing details.",
            cause,
          }),
  });
  const descriptor = yield* fetchEnvironmentDescriptor({
    httpBaseUrl: target.httpBaseUrl,
    ...(input.timeoutMs === undefined ? {} : { timeoutMs: input.timeoutMs }),
  }).pipe(Effect.mapError(mapHttpErrorToConnectionError));

  if (
    input.expectedEnvironmentId !== undefined &&
    descriptor.environmentId !== input.expectedEnvironmentId
  ) {
    return yield* environmentMismatchError({
      expected: input.expectedEnvironmentId,
      actual: descriptor.environmentId,
    });
  }
  const compatibilityError = checkProtocolCompatibility(descriptor);
  if (compatibilityError !== null) {
    return yield* compatibilityError;
  }

  const dpopProof =
    descriptor.capabilities.accessTokenRenewal === true && input.dpopSigner !== undefined
      ? yield* input.dpopSigner
          .createProof({
            method: "POST",
            url: endpointUrl(target.httpBaseUrl, "/oauth/token"),
          })
          .pipe(Effect.option)
      : Option.none<string>();

  const access = yield* exchangeBootstrapToken({
    httpBaseUrl: target.httpBaseUrl,
    credential: target.credential,
    ...(input.scopes === undefined ? {} : { scopes: input.scopes }),
    ...(input.clientMetadata === undefined ? {} : { clientMetadata: input.clientMetadata }),
    ...(Option.isSome(dpopProof) ? { dpopProof: dpopProof.value } : {}),
    ...(input.timeoutMs === undefined ? {} : { timeoutMs: input.timeoutMs }),
  }).pipe(Effect.mapError(mapHttpErrorToConnectionError));

  const now = yield* Clock.currentTimeMillis;
  const credential: DirectCredential =
    Option.isSome(dpopProof) && access.token_type === "DPoP"
      ? {
          type: "dpop",
          accessToken: access.access_token,
          expiresAtEpochMs: now + access.expires_in * 1_000,
        }
      : {
          type: "bearer",
          token: access.access_token,
        };

  return {
    environmentId: descriptor.environmentId,
    label: descriptor.label,
    httpBaseUrl: target.httpBaseUrl,
    wsBaseUrl: target.wsBaseUrl,
    descriptor,
    credential,
    scopes: access.scope.split(" ").filter((scope) => scope.length > 0),
    expiresInSeconds: access.expires_in,
  };
});

export const makeDirectAuthState = Effect.fn("SeszatHttp.makeDirectAuthState")(function* (
  initialAuth: DirectAuth,
) {
  let current: DirectAuth = initialAuth;
  const renewalLock = yield* Semaphore.make(1);

  const currentAuth = Effect.sync(() => current);

  const refreshDpop = Effect.fn("SeszatHttp.refreshDpop")(function* (
    httpBaseUrl: string,
    rejectedAccessToken?: string,
    timeoutMs?: number,
  ) {
    return yield* renewalLock.withPermits(1)(
      Effect.gen(function* () {
        if (current.type !== "dpop") {
          return yield* new SeszatHttpError({
            requestUrl: endpointUrl(httpBaseUrl, "/oauth/token"),
            reason: "fetch",
            detail: "Cannot renew DPoP token for non-DPoP auth.",
          });
        }
        const active = current;
        const now = yield* Clock.currentTimeMillis;
        if (
          active.accessToken !== rejectedAccessToken &&
          active.expiresAtEpochMs - DPOP_REFRESH_SKEW_MS > now
        ) {
          return active;
        }
        const tokenUrl = endpointUrl(httpBaseUrl, "/oauth/token");
        const proof = yield* active.signer.createProof({ method: "POST", url: tokenUrl }).pipe(
          Effect.mapError(
            (cause) =>
              new SeszatHttpError({
                requestUrl: tokenUrl,
                reason: "fetch",
                detail: "Could not sign DPoP renewal proof.",
                cause,
              }),
          ),
        );
        const access = yield* exchangeBootstrapToken({
          httpBaseUrl,
          credential: active.accessToken,
          credentialType: AuthAccessTokenType,
          dpopProof: proof,
          ...(timeoutMs === undefined ? {} : { timeoutMs }),
        });
        const nextExpiresAt = (yield* Clock.currentTimeMillis) + access.expires_in * 1_000;
        const next: Extract<DirectAuth, { readonly type: "dpop" }> = {
          ...active,
          accessToken: access.access_token,
          expiresAtEpochMs: nextExpiresAt,
        };
        current = next;
        if (active.onCredentialUpdated !== undefined) {
          const callbackResult = active.onCredentialUpdated({
            accessToken: next.accessToken,
            expiresAtEpochMs: next.expiresAtEpochMs,
          });
          if (Effect.isEffect(callbackResult)) {
            yield* callbackResult;
          }
        }
        return next;
      }),
    );
  });

  const buildHeaders = Effect.fn("SeszatHttp.buildHeaders")(function* (
    method: HttpMethod.HttpMethod,
    requestUrl: string,
  ) {
    return yield* buildAuthHeadersFor(current, method, requestUrl);
  });

  const resolveWebSocketAuth = Effect.fn("SeszatHttp.resolveWebSocketAuth")(function* (input: {
    readonly httpBaseUrl: string;
    readonly wsBaseUrl: string;
    readonly directWebSocketHeaders?: boolean;
    readonly clientMetadata?: AuthClientPresentationMetadata;
    readonly timeoutMs?: number;
  }): Effect.fn.Return<PreparedWebSocketAuth, SeszatConnectionError, HttpClient.HttpClient> {
    const url = appendDirectConnectionParams(rpcSocketUrl(input.wsBaseUrl), input.clientMetadata);
    const active = current;

    if (active.type === "none" || active.type === "cookie") {
      return { socketUrl: url.toString() };
    }

    if (active.type === "bearer") {
      if (input.directWebSocketHeaders === true) {
        return {
          socketUrl: url.toString(),
          socketHeaders: { authorization: `Bearer ${active.token}` },
        };
      }
      const issued = yield* issueWebSocketTicket({
        httpBaseUrl: input.httpBaseUrl,
        auth: active,
        use: "rpc",
        ...(input.timeoutMs === undefined ? {} : { timeoutMs: input.timeoutMs }),
      }).pipe(Effect.mapError(mapHttpErrorToConnectionError));
      url.searchParams.set("wsTicket", Redacted.value(issued.ticket));
      return { socketUrl: url.toString() };
    }

    const openDpop = Effect.fnUntraced(function* (
      dpopAuth: Extract<DirectAuth, { readonly type: "dpop" }>,
    ) {
      const issued = yield* issueWebSocketTicket({
        httpBaseUrl: input.httpBaseUrl,
        auth: dpopAuth,
        use: "rpc",
        ...(input.timeoutMs === undefined ? {} : { timeoutMs: input.timeoutMs }),
      });
      const ticket = Redacted.value(issued.ticket);
      const upgradeUrl = `${url.protocol === "wss:" ? "https:" : "http:"}//${url.host}${url.pathname}`;
      const upgradeProof = yield* dpopAuth.signer
        .createProof({ method: "GET", url: upgradeUrl, accessToken: ticket })
        .pipe(
          Effect.mapError(
            (cause) =>
              new SeszatHttpError({
                requestUrl: upgradeUrl,
                reason: "fetch",
                detail: "Could not sign DPoP WebSocket upgrade proof.",
                cause,
              }),
          ),
        );
      const nextUrl = new URL(url.toString());
      nextUrl.searchParams.set("wsTicket", ticket);
      nextUrl.searchParams.set("dpop", upgradeProof);
      return { socketUrl: nextUrl.toString() } satisfies PreparedWebSocketAuth;
    });

    let dpopAuth = yield* refreshDpop(input.httpBaseUrl, undefined, input.timeoutMs).pipe(
      Effect.mapError(mapHttpErrorToConnectionError),
    );
    const first = yield* openDpop(dpopAuth).pipe(Effect.result);
    if (Result.isSuccess(first)) return first.success;
    if (first.failure.apiError?._tag === "EnvironmentAuthInvalidError") {
      dpopAuth = yield* refreshDpop(input.httpBaseUrl, dpopAuth.accessToken, input.timeoutMs).pipe(
        Effect.mapError(mapHttpErrorToConnectionError),
      );
      return yield* openDpop(dpopAuth).pipe(Effect.mapError(mapHttpErrorToConnectionError));
    }
    return yield* mapHttpErrorToConnectionError(first.failure);
  });

  return {
    currentAuth,
    buildHeaders,
    refreshDpop,
    resolveWebSocketAuth,
  } satisfies DirectAuthState;
});

export const executeAuthenticatedHttp = Effect.fn("SeszatHttp.executeAuthenticatedHttp")(function* <
  Group extends EnvironmentHttpApiGroup,
  A,
  E,
  R,
>(input: {
  readonly httpBaseUrl: string;
  readonly authState: DirectAuthState;
  readonly group: Group;
  readonly method: HttpMethod.HttpMethod;
  readonly url: (urls: ReturnType<typeof makeEnvironmentHttpApiUrlBuilder>[Group]) => string;
  readonly timeoutMs?: number;
  readonly request: (args: {
    readonly client: Effect.Success<ReturnType<typeof makeEnvironmentHttpApiGroupClient<Group>>>;
    readonly headers: AuthHeaders;
  }) => Effect.Effect<A, E, R>;
}): Effect.fn.Return<
  A,
  SeszatHttpError,
  Effect.Services<ReturnType<typeof makeEnvironmentHttpApiGroupClient<Group>>> | R
> {
  const baseUrl = normalizeHttpBaseUrl(input.httpBaseUrl);
  const timeoutMs = input.timeoutMs ?? DEFAULT_HTTP_TIMEOUT_MS;
  const requestUrl = input.url(makeEnvironmentHttpApiUrlBuilder(baseUrl)[input.group]);
  const client = yield* makeEnvironmentHttpApiGroupClient(baseUrl, input.group);

  const attempt = Effect.fnUntraced(function* () {
    const active = yield* input.authState.currentAuth;
    if (active.type === "dpop") {
      yield* input.authState.refreshDpop(baseUrl, undefined, timeoutMs);
    }
    const headers = yield* input.authState.buildHeaders(input.method, requestUrl);
    return yield* withCookieInit(
      yield* input.authState.currentAuth,
      executeHttpRequest(requestUrl, timeoutMs, input.request({ client, headers })),
    );
  });

  const first = yield* attempt().pipe(Effect.result);
  if (Result.isSuccess(first)) return first.success;
  const active = yield* input.authState.currentAuth;
  if (active.type === "dpop" && first.failure.apiError?._tag === "EnvironmentAuthInvalidError") {
    yield* input.authState.refreshDpop(baseUrl, active.accessToken, timeoutMs);
    return yield* attempt();
  }
  return yield* first.failure;
});

export const getSessionState = Effect.fn("SeszatHttp.getSessionState")(function* (input: {
  readonly httpBaseUrl: string;
  readonly authState: DirectAuthState;
  readonly timeoutMs?: number;
}) {
  return yield* executeAuthenticatedHttp({
    httpBaseUrl: input.httpBaseUrl,
    authState: input.authState,
    group: "auth",
    method: "GET",
    url: (urls) => urls.session(),
    ...(input.timeoutMs === undefined ? {} : { timeoutMs: input.timeoutMs }),
    request: ({ client, headers }) => client.session({ headers }),
  });
});

export const createPairingCredential = Effect.fn("SeszatHttp.createPairingCredential")(
  function* (input: {
    readonly httpBaseUrl: string;
    readonly authState: DirectAuthState;
    readonly payload?: AuthCreatePairingCredentialInput;
    readonly timeoutMs?: number;
  }) {
    return yield* executeAuthenticatedHttp({
      httpBaseUrl: input.httpBaseUrl,
      authState: input.authState,
      group: "auth",
      method: "POST",
      url: (urls) => urls.pairingCredential(),
      ...(input.timeoutMs === undefined ? {} : { timeoutMs: input.timeoutMs }),
      request: ({ client, headers }) =>
        client.pairingCredential({ headers, payload: input.payload ?? {} }),
    });
  },
);

export const fetchShellSnapshot = Effect.fn("SeszatHttp.fetchShellSnapshot")(function* (input: {
  readonly httpBaseUrl: string;
  readonly authState: DirectAuthState;
  readonly query?: ShellSnapshotQuery;
  readonly timeoutMs?: number;
}) {
  const query = {
    ...(input.query?.omitIdleSubagents === true ? { omitIdleSubagents: "1" } : {}),
    ...(input.query?.omitOlderSettled === true ? { omitOlderSettled: "1" } : {}),
    ...(input.query?.resumeFrom === undefined ? {} : { resumeFrom: input.query.resumeFrom }),
  };
  return yield* executeAuthenticatedHttp({
    httpBaseUrl: input.httpBaseUrl,
    authState: input.authState,
    group: "orchestration",
    method: "GET",
    url: (urls) => urls.shellSnapshot({ query }),
    ...(input.timeoutMs === undefined ? {} : { timeoutMs: input.timeoutMs }),
    request: ({ client, headers }) =>
      client.shellSnapshot({
        headers: withOrchestrationProtocolHeader(headers),
        query,
      }),
  });
});

export const fetchThreadSnapshot = Effect.fn("SeszatHttp.fetchThreadSnapshot")(function* (input: {
  readonly httpBaseUrl: string;
  readonly authState: DirectAuthState;
  readonly threadId: ThreadId;
  readonly timeoutMs?: number;
}) {
  return yield* executeAuthenticatedHttp({
    httpBaseUrl: input.httpBaseUrl,
    authState: input.authState,
    group: "orchestration",
    method: "GET",
    url: (urls) => urls.threadSnapshot({ params: { threadId: input.threadId } }),
    ...(input.timeoutMs === undefined ? {} : { timeoutMs: input.timeoutMs }),
    request: ({ client, headers }) =>
      client.threadSnapshot({
        headers: withOrchestrationProtocolHeader(headers),
        params: { threadId: input.threadId },
      }),
  });
});

export const fetchThreadBoundedSnapshot = Effect.fn("SeszatHttp.fetchThreadBoundedSnapshot")(
  function* (input: {
    readonly httpBaseUrl: string;
    readonly authState: DirectAuthState;
    readonly threadId: ThreadId;
    readonly query?: ThreadBoundedSnapshotQuery;
    readonly timeoutMs?: number;
  }) {
    const query = {
      ...(input.query?.deferWork === true ? { deferWork: "1" } : {}),
      ...(input.query?.compactTurnItems === true ? { compactTurnItems: "1" } : {}),
      ...(input.query?.dedupeBodies === true ? { dedupeBodies: "1" } : {}),
      ...(input.query?.compactIds === true ? { compactIds: "1" } : {}),
      ...(input.query?.compactItemBodies === true ? { compactItemBodies: "1" } : {}),
    };
    return yield* executeAuthenticatedHttp({
      httpBaseUrl: input.httpBaseUrl,
      authState: input.authState,
      group: "orchestration",
      method: "GET",
      url: (urls) => urls.threadBoundedSnapshot({ params: { threadId: input.threadId }, query }),
      ...(input.timeoutMs === undefined ? {} : { timeoutMs: input.timeoutMs }),
      request: ({ client, headers }) =>
        client.threadBoundedSnapshot({
          headers: withOrchestrationProtocolHeader(headers),
          params: { threadId: input.threadId },
          query,
        }),
    });
  },
);

export const fetchThreadHistoryPage = Effect.fn("SeszatHttp.fetchThreadHistoryPage")(
  function* (input: {
    readonly httpBaseUrl: string;
    readonly authState: DirectAuthState;
    readonly threadId: ThreadId;
    readonly query: ThreadHistoryPageQuery;
    readonly timeoutMs?: number;
  }) {
    const query = {
      cursor: input.query.cursor,
      ...(input.query.throughEntryId === undefined
        ? {}
        : { throughEntryId: input.query.throughEntryId }),
      ...(input.query.view === undefined ? {} : { view: input.query.view }),
      ...(input.query.deferWork === true ? { deferWork: "1" } : {}),
      ...(input.query.detach === true ? { detach: "1" } : {}),
      ...(input.query.compactIds === true ? { compactIds: "1" } : {}),
      ...(input.query.compactItemBodies === true ? { compactItemBodies: "1" } : {}),
    };
    return yield* executeAuthenticatedHttp({
      httpBaseUrl: input.httpBaseUrl,
      authState: input.authState,
      group: "orchestration",
      method: "GET",
      url: (urls) => urls.threadHistoryPage({ params: { threadId: input.threadId }, query }),
      ...(input.timeoutMs === undefined ? {} : { timeoutMs: input.timeoutMs }),
      request: ({ client, headers }) =>
        client.threadHistoryPage({
          headers: withOrchestrationProtocolHeader(headers),
          params: { threadId: input.threadId },
          query,
        }),
    });
  },
);

export const fetchThreadTranscript = Effect.fn("SeszatHttp.fetchThreadTranscript")(
  function* (input: {
    readonly httpBaseUrl: string;
    readonly authState: DirectAuthState;
    readonly threadId: ThreadId;
    readonly timeoutMs?: number;
  }) {
    return yield* executeAuthenticatedHttp({
      httpBaseUrl: input.httpBaseUrl,
      authState: input.authState,
      group: "orchestration",
      method: "GET",
      url: (urls) => urls.threadTranscript({ params: { threadId: input.threadId } }),
      ...(input.timeoutMs === undefined ? {} : { timeoutMs: input.timeoutMs }),
      request: ({ client, headers }) =>
        client.threadTranscript({
          headers: withOrchestrationProtocolHeader(headers),
          params: { threadId: input.threadId },
        }),
    });
  },
);
