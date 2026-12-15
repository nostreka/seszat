// @effect-diagnostics-next-line nodeBuiltinImport:off -- Effect's Crypto has no incremental digest or timingSafeEqual.
import * as NodeCrypto from "node:crypto";
import * as NodeNet from "node:net";
import {
  AuthEnvironmentScopes,
  AuthSessionId,
  AuthStandardClientScopes,
  EnvironmentId,
  PeerConnectionAuthorization,
  PeerConnectionError,
  PeerConnections as PeerConnectionsDescriptor,
  TrimmedNonEmptyString,
  type AuthorizePeerConnectionInput,
} from "@seszat/contracts";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import { FetchHttpClient, HttpClient, HttpClientRequest, HttpClientResponse } from "effect/http";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as OidcAuth from "../auth/OidcAuth.ts";
import * as SessionStore from "../auth/SessionStore.ts";
import { ServerConfig } from "../config.ts";
import { ServerEnvironmentIdentity } from "../environment/ServerEnvironment.ts";

export const PEER_SESSION_PATH = "/api/peer-connections/session";
const SESSION_TTL = Duration.hours(24);
const REFRESH_SKEW_MS = 5 * 60_000;

const PeerGroupFile = Schema.Struct({
  ...PeerConnectionsDescriptor.fields,
  tokenFile: TrimmedNonEmptyString,
});

const PeerSessionRequest = Schema.Struct({
  groupId: TrimmedNonEmptyString,
  sourceEnvironmentId: EnvironmentId,
  targetEnvironmentId: EnvironmentId,
  sourceSessionId: AuthSessionId,
  scopes: AuthEnvironmentScopes,
});
type PeerSessionRequest = typeof PeerSessionRequest.Type;
const decodePeerSessionRequest = Schema.decodeUnknownEffect(PeerSessionRequest);
const encodeSessionKey = Schema.encodeSync(
  Schema.fromJsonString(Schema.Tuple([EnvironmentId, AuthSessionId, AuthEnvironmentScopes])),
);

class PeerGroupConfigurationError extends Schema.TaggedError<PeerGroupConfigurationError>()(
  "PeerGroupConfigurationError",
  { message: Schema.String },
) {}

const forbidden = () =>
  new PeerConnectionError({ reason: "forbidden", message: "Peer authorization was denied." });
const unavailable = () =>
  new PeerConnectionError({
    reason: "unavailable",
    message: "Peer authorization is temporarily unavailable.",
  });

function validMemberUrl(value: string, allowLoopbackHttp: boolean): boolean {
  try {
    const url = new URL(value);
    const octets = url.hostname.split(".").map(Number);
    const tailnetLiteral =
      NodeNet.isIP(url.hostname) === 4 &&
      octets[0] === 100 &&
      octets[1]! >= 64 &&
      octets[1]! <= 127;
    return (
      (url.protocol === "https:" ||
        (url.protocol === "http:" && tailnetLiteral) ||
        (allowLoopbackHttp &&
          url.protocol === "http:" &&
          ["127.0.0.1", "localhost", "[::1]"].includes(url.hostname))) &&
      url.username === "" &&
      url.password === "" &&
      url.search === "" &&
      url.hash === ""
    );
  } catch {
    return false;
  }
}

export class PeerConnections extends Context.Service<
  PeerConnections,
  {
    readonly get: Effect.Effect<PeerConnectionsDescriptor | null>;
    readonly authorize: (
      caller: EnvironmentAuth.AuthenticatedSession,
      input: AuthorizePeerConnectionInput,
    ) => Effect.Effect<PeerConnectionAuthorization, PeerConnectionError>;
    readonly exchange: (
      authorization: string | undefined,
      input: unknown,
    ) => Effect.Effect<PeerConnectionAuthorization, PeerConnectionError>;
  }
>()("@seszat/server/peerConnections/PeerConnections") {}

/** Reads stateDir/peer-group.json once. Configuration and token changes apply on the next launch. */
export const make = Effect.fn("PeerConnections.make")(function* (
  options: { readonly allowLoopbackHttp?: boolean } = {},
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const config = yield* ServerConfig;
  const identity = yield* ServerEnvironmentIdentity;
  const auth = yield* EnvironmentAuth.EnvironmentAuth;
  const sessions = yield* SessionStore.SessionStore;
  const http = yield* HttpClient.HttpClient;
  const environmentId = yield* identity.getEnvironmentId;
  const configPath = path.join(config.stateDir, "peer-group.json");
  const configured = yield* fs
    .exists(configPath)
    .pipe(
      Effect.mapError(
        () => new PeerGroupConfigurationError({ message: "Cannot read peer group configuration." }),
      ),
    );
  if (!configured) {
    const missing = () =>
      new PeerConnectionError({
        reason: "not-configured",
        message: "This environment does not have an automatic connection group.",
      });
    return PeerConnections.of({
      get: Effect.succeed(null),
      authorize: Effect.fn("PeerConnections.authorize")(() => Effect.fail(missing())),
      exchange: Effect.fn("PeerConnections.exchange")(() => Effect.fail(forbidden())),
    });
  }
  const file = yield* fs.readFileString(configPath).pipe(
    Effect.flatMap(Schema.decodeUnknownEffect(Schema.fromJsonString(PeerGroupFile))),
    Effect.mapError(
      () => new PeerGroupConfigurationError({ message: "Invalid peer group configuration." }),
    ),
  );
  const memberIds = new Set(file.members.map((member) => member.environmentId));
  if (
    memberIds.size !== file.members.length ||
    !memberIds.has(environmentId) ||
    file.members.some((member) => !validMemberUrl(member.url, options.allowLoopbackHttp === true))
  ) {
    return yield* new PeerGroupConfigurationError({
      message:
        "Peer group requires unique environment IDs, this environment as a member, and HTTPS or literal tailnet HTTP URLs.",
    });
  }
  // Only the test constructor opts into loopback HTTP; the production layer cannot inherit it.
  const token = (yield* fs
    .readFileString(path.resolve(config.stateDir, file.tokenFile))
    .pipe(
      Effect.mapError(
        () => new PeerGroupConfigurationError({ message: "Cannot read peer group credential." }),
      ),
    )).trim();
  if (token.length === 0) {
    return yield* new PeerGroupConfigurationError({ message: "Peer group credential is empty." });
  }
  const tokenDigest = NodeCrypto.createHash("sha256").update(`Bearer ${token}`).digest();
  const descriptor: PeerConnectionsDescriptor = { groupId: file.groupId, members: file.members };
  const lock = yield* Semaphore.make(1);
  const issued = new Map<string, PeerConnectionAuthorization>();

  const issueLocal = Effect.fn("PeerConnections.issueLocal")((request: PeerSessionRequest) =>
    lock.withPermits(1)(
      Effect.gen(function* () {
        const scopes = AuthStandardClientScopes.filter((scope) => request.scopes.includes(scope));
        if (scopes.length === 0) return yield* forbidden();
        const now = yield* DateTime.now;
        for (const [key, cached] of issued) {
          if (cached.expiresAt.epochMilliseconds <= now.epochMilliseconds) issued.delete(key);
        }
        const key = encodeSessionKey([
          request.sourceEnvironmentId,
          request.sourceSessionId,
          scopes,
        ]);
        const cached = issued.get(key);
        if (
          cached !== undefined &&
          cached.expiresAt.epochMilliseconds > now.epochMilliseconds + REFRESH_SKEW_MS
        ) {
          const valid = yield* sessions.verify(cached.bearerToken).pipe(Effect.option);
          if (valid._tag === "Some") return cached;
        }
        const session = yield* auth
          .issueSession({
            subject: `peer:${key}`,
            label: `Automatic connection from ${file.members.find((member) => member.environmentId === request.sourceEnvironmentId)!.name}`,
            scopes,
            ttl: SESSION_TTL,
          })
          .pipe(Effect.mapError(unavailable));
        const result: PeerConnectionAuthorization = {
          environmentId,
          bearerToken: session.token,
          expiresAt: session.expiresAt,
        };
        issued.set(key, result);
        return result;
      }),
    ),
  );

  const exchange = Effect.fn("PeerConnections.exchange")(function* (
    authorization: string | undefined,
    input: unknown,
  ) {
    const suppliedDigest = NodeCrypto.createHash("sha256")
      .update(authorization ?? "")
      .digest();
    if (!NodeCrypto.timingSafeEqual(tokenDigest, suppliedDigest)) return yield* forbidden();
    const request = yield* decodePeerSessionRequest(input).pipe(Effect.mapError(forbidden));
    if (
      request.groupId !== file.groupId ||
      !memberIds.has(request.sourceEnvironmentId) ||
      request.targetEnvironmentId !== environmentId
    )
      return yield* forbidden();
    return yield* issueLocal(request);
  });

  const authorize = Effect.fn("PeerConnections.authorize")(function* (
    caller: EnvironmentAuth.AuthenticatedSession,
    input: AuthorizePeerConnectionInput,
  ) {
    const target = file.members.find((member) => member.environmentId === input.environmentId);
    if (target === undefined) return yield* forbidden();
    // Recheck persisted auth: an RPC connection's captured principal may predate revocation.
    const current = yield* sessions
      .getActiveById(caller.sessionId)
      .pipe(Effect.mapError(unavailable));
    if (Option.isNone(current)) return yield* forbidden();
    // Account access is bounded by its directory and must not mint independent peer access.
    if (OidcAuth.oidcAccountSubject(current.value) !== null) return yield* forbidden();
    const scopes = AuthStandardClientScopes.filter(
      (scope) => caller.scopes.includes(scope) && current.value.scopes.includes(scope),
    );
    if (scopes.length === 0) return yield* forbidden();
    const request: PeerSessionRequest = {
      groupId: file.groupId,
      sourceEnvironmentId: environmentId,
      targetEnvironmentId: target.environmentId,
      sourceSessionId: caller.sessionId,
      scopes,
    };
    if (target.environmentId === environmentId) return yield* issueLocal(request);
    const url = `${target.url.replace(/\/$/, "")}${PEER_SESSION_PATH}`;
    const result = yield* HttpClientRequest.post(url).pipe(
      HttpClientRequest.bearerToken(token),
      HttpClientRequest.bodyJsonUnsafe(request),
      http.execute,
      Effect.flatMap(HttpClientResponse.filterStatusOk),
      Effect.flatMap(HttpClientResponse.schemaBodyJson(PeerConnectionAuthorization)),
      Effect.timeout("10 seconds"),
      // Never follow a redirect carrying the group credential, or return an HTTP error with it.
      Effect.provideService(FetchHttpClient.RequestInit, { redirect: "error" }),
      Effect.mapError(unavailable),
    );
    if (result.environmentId !== target.environmentId) return yield* forbidden();
    return result;
  });

  return PeerConnections.of({ get: Effect.succeed(descriptor), authorize, exchange });
});

export const layer = Layer.effect(PeerConnections, make());
