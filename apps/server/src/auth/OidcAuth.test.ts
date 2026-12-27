// oxlint-disable effecttsgo/node-builtin-import -- The test issuer serves OIDC discovery over loopback HTTP.
import * as NodeHttp from "node:http";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import {
  AuthPersonClientScopes,
  AuthStandardClientScopes,
  EnvironmentHttpApi,
  EnvironmentId,
} from "@seszat/contracts";
import { expect, it } from "@effect/vitest";
import { exportJWK, generateKeyPair, SignJWT, type JWTPayload } from "jose";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as TestClock from "effect/testing/TestClock";
import { FetchHttpClient, HttpServerRequest } from "effect/http";
import * as Etag from "effect/http/Etag";
import * as HttpPlatform from "effect/http/HttpPlatform";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpApi from "effect/http-api/HttpApi";
import * as HttpApiBuilder from "effect/http-api/HttpApiBuilder";

import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import { McpClientAuthenticator } from "../mcp/McpHttpServer.ts";
import * as ManagedPolicy from "../policy/ManagedPolicy.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as EnvironmentAuth from "./EnvironmentAuth.ts";
import * as AuthHttp from "./http.ts";
import * as McpOAuth from "./McpOAuth.ts";
import * as OidcAuth from "./OidcAuth.ts";
import * as ServerSecretStore from "./ServerSecretStore.ts";
import * as SessionStore from "./SessionStore.ts";

const AUDIENCE = "seszat-environments";
const RUNTIME_AUDIENCE = "ai-runtime";
const WEB_CLIENT = "seszat-web";
const PHONE_CLIENT = "seszat-phone";
const OWNER = "owner-subject";
const MEMBER = "member-subject";
const encodeJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
const client = { deviceType: "mobile" as const, os: "iOS" };

const authLayer = EnvironmentAuth.layer.pipe(
  Layer.provide(ManagedPolicy.layerTest()),
  Layer.provideMerge(SqlitePersistence.layerMemory),
  Layer.provideMerge(ServerSecretStore.layer),
  Layer.provideMerge(ServerEnvironment.layerIdentity),
  Layer.provideMerge(ServerConfig.layerTest(process.cwd(), { prefix: "seszat-oidc-auth-" })),
  Layer.provideMerge(FetchHttpClient.layer),
  Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
);

/** A loopback OIDC issuer that signs access tokens the way a real identity provider does. */
const startIssuer = Effect.gen(function* () {
  const keys = yield* Effect.promise(() => generateKeyPair("RS256"));
  const foreignKeys = yield* Effect.promise(() => generateKeyPair("RS256"));
  const jwk = yield* Effect.promise(() => exportJWK(keys.publicKey));
  let issuer = "";
  const server = yield* Effect.acquireRelease(
    Effect.promise(
      () =>
        new Promise<NodeHttp.Server>((resolve) => {
          const server = NodeHttp.createServer((request, response) => {
            response.setHeader("content-type", "application/json");
            if (request.url === "/.well-known/openid-configuration") {
              response.end(JSON.stringify({ issuer, jwks_uri: `${issuer}/oauth/v2/keys` }));
              return;
            }
            if (request.url === "/oauth/v2/keys") {
              response.end(
                JSON.stringify({ keys: [{ ...jwk, kid: "key-1", alg: "RS256", use: "sig" }] }),
              );
              return;
            }
            response.statusCode = 404;
            response.end("{}");
          });
          server.listen(0, "127.0.0.1", () => resolve(server));
        }),
    ),
    (server) =>
      Effect.promise(
        () =>
          new Promise<void>((resolve) => {
            server.closeAllConnections();
            server.close(() => resolve());
          }),
      ),
  );
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("issuer address");
  issuer = `http://127.0.0.1:${address.port}`;
  // jose resolves relative times against the wall clock, as the verifier does.
  const sign = (
    claims: JWTPayload = {},
    options: {
      readonly foreignKey?: boolean;
      readonly notBefore?: string;
      readonly expiresAt?: string | null;
    } = {},
  ) => {
    const jwt = new SignJWT({
      iss: issuer,
      sub: OWNER,
      aud: [AUDIENCE, WEB_CLIENT],
      client_id: WEB_CLIENT,
      jti: "access-token",
      ...claims,
    })
      .setProtectedHeader({ alg: "RS256", kid: "key-1", typ: "JWT" })
      .setIssuedAt()
      .setNotBefore(options.notBefore ?? "0s");
    if (options.expiresAt !== null) jwt.setExpirationTime(options.expiresAt ?? "5 minutes");
    return Effect.promise(() =>
      jwt.sign(options.foreignKey ? foreignKeys.privateKey : keys.privateKey),
    );
  };
  return { issuer, sign };
});

const writeConfigFile = (contents: unknown) =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const config = yield* ServerConfig.ServerConfig;
    yield* fs.writeFileString(
      path.join(config.stateDir, OidcAuth.OIDC_CONFIG_FILE),
      typeof contents === "string" ? contents : encodeJson(contents),
    );
  });

const removeConfigFile = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const config = yield* ServerConfig.ServerConfig;
  yield* fs.remove(path.join(config.stateDir, OidcAuth.OIDC_CONFIG_FILE), { force: true });
});

const settingsFor = (issuer: string, ownerSubjects = [OWNER]) => ({
  issuer,
  audience: AUDIENCE,
  clientIds: [WEB_CLIENT, PHONE_CLIENT],
  ownerSubjects,
});

it.effect("admits a standing MCP grant only on MCP and only while its owner is admitted", () =>
  Effect.gen(function* () {
    yield* writeConfigFile(settingsFor("https://identity.example"));
    const auth = yield* EnvironmentAuth.EnvironmentAuth;
    const issue = (ownerSubject: string) =>
      auth.issueMcpClientSession({
        label: "Assistant",
        access: "auto",
        peerLink: false,
        client,
        ownerSubject,
      });
    const issued = yield* issue(OWNER);
    const unassigned = yield* issue("another-owner");
    const request = (token: string) =>
      HttpServerRequest.fromWeb(
        new Request("https://environment.example/mcp", {
          headers: { authorization: `Bearer ${token}` },
        }),
      );
    yield* Effect.gen(function* () {
      const mcp = yield* McpClientAuthenticator;
      yield* TestClock.adjust("365 days");
      expect((yield* mcp.authenticate(request(issued.token)))?.client?.access).toBe("auto");
      expect(yield* mcp.authenticate(request(unassigned.token))).toBeUndefined();
      expect(
        (yield* auth.authenticateHttpRequest(request(issued.token)).pipe(Effect.flip))._tag,
      ).toBe("ServerAuthInvalidCredentialError");
      expect(yield* auth.revokeSession(issued.sessionId)).toBe(true);
      expect(yield* mcp.authenticate(request(issued.token))).toBeUndefined();
    }).pipe(
      Effect.provide(
        McpOAuth.layerMcpClientAuthenticator.pipe(
          Layer.provide(
            Layer.mock(ServerEnvironment.ServerEnvironment)({
              getEnvironmentId: Effect.succeed(EnvironmentId.make("test-environment")),
            }),
          ),
        ),
      ),
    );
  }).pipe(Effect.provide(authLayer)),
);

it.effect("exchanges the owner's access token for a standard, revocable bearer session", () =>
  Effect.gen(function* () {
    const { issuer, sign } = yield* startIssuer;
    yield* writeConfigFile(settingsFor(issuer));
    const accounts = yield* OidcAuth.make({});
    const sessions = yield* SessionStore.SessionStore;

    const result = yield* accounts.exchangeAccessToken({ accessToken: yield* sign(), client });
    expect(result.token_type).toBe("Bearer");
    const session = yield* sessions.verify(result.access_token);
    expect(session.subject).toBe(`oidc:${OWNER}`);
    expect(session.method).toBe("bearer-access-token");
    expect(session.scopes).toEqual(AuthStandardClientScopes);
    expect((yield* sessions.listActive())[0]?.client).toMatchObject({
      ...client,
      label: "OIDC account",
    });

    // The phone's grant may name its client only through azp.
    const phone = yield* accounts.exchangeAccessToken({
      accessToken: yield* sign({ client_id: undefined, azp: PHONE_CLIENT }),
      client: { ...client, label: "Phone" },
    });
    expect((yield* sessions.verify(phone.access_token)).subject).toBe(`oidc:${OWNER}`);

    // A configured prefix and label preserve prior session subjects across migrations.
    yield* writeConfigFile({
      ...settingsFor(issuer),
      sessionSubjectPrefix: "custom-idp:",
      sessionLabel: "Custom account",
    });
    const customAccounts = yield* OidcAuth.make({});
    const custom = yield* customAccounts.exchangeAccessToken({
      accessToken: yield* sign(),
      client,
    });
    expect((yield* sessions.verify(custom.access_token)).subject).toBe(`custom-idp:${OWNER}`);
    expect(
      (yield* sessions.listActive()).find((entry) => entry.subject === `custom-idp:${OWNER}`)
        ?.client,
    ).toMatchObject({ ...client, label: "Custom account" });

    expect(yield* sessions.revoke(session.sessionId)).toBe(true);
    const revoked = yield* sessions.verify(result.access_token).pipe(Effect.flip);
    expect(SessionStore.isSessionCredentialInvalidError(revoked)).toBe(true);
  }).pipe(Effect.provide(authLayer)),
);

// Catches a non-owner session receiving owner scopes or escalating when OIDC config breaks.
it.effect(
  "limits non-owner people to person scopes and fails closed on missing or invalid config",
  () =>
    Effect.gen(function* () {
      const { issuer, sign } = yield* startIssuer;
      yield* writeConfigFile({
        ...settingsFor(issuer, [OWNER, MEMBER]),
        environmentOwnerSubject: OWNER,
        sessionSubjectPrefix: "custom-idp:",
      });
      const accounts = yield* OidcAuth.make({});
      const sessions = yield* SessionStore.SessionStore;

      const member = yield* accounts.exchangeAccessToken({
        accessToken: yield* sign({ sub: MEMBER }),
        client,
      });
      expect((yield* sessions.verify(member.access_token)).scopes).toEqual(AuthPersonClientScopes);

      // An earlier full-scope session for the member is still narrowed to person scopes.
      const earlierCustom = yield* sessions.issue({
        method: "bearer-access-token",
        subject: `custom-idp:${MEMBER}`,
        scopes: AuthStandardClientScopes,
        client,
      });
      const earlierDefault = yield* sessions.issue({
        method: "bearer-access-token",
        subject: `oidc:${MEMBER}`,
        scopes: AuthStandardClientScopes,
        client,
      });
      const owner = yield* accounts.exchangeAccessToken({ accessToken: yield* sign(), client });
      const bearer = (token: string) =>
        HttpServerRequest.fromWeb(
          new Request("https://environment.example/api", {
            headers: { authorization: `Bearer ${token}` },
          }),
        );

      const configuredAuth = yield* EnvironmentAuth.make.pipe(
        Effect.provide(ManagedPolicy.layerTest()),
      );
      expect(
        (yield* configuredAuth.authenticateHttpRequest(bearer(earlierCustom.token))).scopes,
      ).toEqual(AuthPersonClientScopes);
      expect(
        (yield* configuredAuth.authenticateHttpRequest(bearer(earlierDefault.token))).scopes,
      ).toEqual(AuthPersonClientScopes);
      expect(
        (yield* configuredAuth.authenticateHttpRequest(bearer(owner.access_token))).scopes,
      ).toEqual(AuthStandardClientScopes);

      // Deleting or corrupting oidc.json must never escalate any existing OIDC bearer session.
      for (const breakConfig of [removeConfigFile, writeConfigFile("{ invalid")]) {
        yield* breakConfig;
        const degradedAuth = yield* EnvironmentAuth.make.pipe(
          Effect.provide(ManagedPolicy.layerTest()),
        );
        expect(
          (yield* degradedAuth.authenticateHttpRequest(bearer(earlierCustom.token))).scopes,
        ).toEqual(AuthPersonClientScopes);
        expect(
          (yield* degradedAuth.authenticateHttpRequest(bearer(earlierDefault.token))).scopes,
        ).toEqual(AuthPersonClientScopes);
        expect(
          (yield* degradedAuth.authenticateHttpRequest(bearer(owner.access_token))).scopes,
        ).toEqual(AuthPersonClientScopes);
      }
    }).pipe(Effect.provide(authLayer)),
);

it.effect(
  "refuses tokens that are not an admitted person's access token for this environment",
  () =>
    Effect.gen(function* () {
      const { issuer, sign } = yield* startIssuer;
      yield* writeConfigFile(settingsFor(issuer));
      const accounts = yield* OidcAuth.make({});
      const sessions = yield* SessionStore.SessionStore;

      const cases = [
        ["runtime-only audience", sign({ aud: [RUNTIME_AUDIENCE, WEB_CLIENT] }), "token"],
        ["foreign issuer", sign({ iss: "https://id.example.test" }), "token"],
        ["foreign signing key", sign({}, { foreignKey: true }), "token"],
        ["expired", sign({}, { notBefore: "10 minutes ago", expiresAt: "1 minute ago" }), "token"],
        ["not yet valid", sign({}, { notBefore: "5 minutes from now" }), "token"],
        ["no expiry", sign({}, { expiresAt: null }), "token"],
        ["malformed", Effect.succeed("not-a-jwt"), "token"],
        ["ID token", sign({ azp: WEB_CLIENT, nonce: "nonce", at_hash: "hash" }), "token_type"],
        ["unknown client", sign({ client_id: "other-app" }), "client"],
        ["azp naming another client", sign({ azp: "other-app" }), "client"],
        ["no client", sign({ client_id: undefined }), "client"],
        ["other subject", sign({ sub: "someone-else" }), "subject"],
      ] as const;
      for (const [name, token, check] of cases) {
        const failure = yield* accounts
          .exchangeAccessToken({ accessToken: yield* token, client })
          .pipe(Effect.flip);
        expect({
          name,
          tag: failure._tag,
          check: "check" in failure ? failure.check : undefined,
        }).toEqual({
          name,
          tag: "OidcTokenRejectedError",
          check,
        });
      }
      expect(yield* sessions.listActive()).toEqual([]);
    }).pipe(Effect.provide(authLayer)),
);

it.effect("enables OIDC login only from one complete configuration source", () =>
  Effect.gen(function* () {
    const { issuer, sign } = yield* startIssuer;
    const accessToken = yield* sign();
    const exchange = (env: Record<string, string>) =>
      OidcAuth.make(env).pipe(
        Effect.flatMap((accounts) => accounts.exchangeAccessToken({ accessToken, client })),
      );
    const completeEnv = {
      SESZAT_OIDC_ISSUER: issuer,
      SESZAT_OIDC_AUDIENCE: AUDIENCE,
      SESZAT_OIDC_CLIENT_IDS: encodeJson([WEB_CLIENT]),
      SESZAT_OIDC_OWNER_SUBJECTS: encodeJson([OWNER]),
    };

    expect((yield* exchange({}).pipe(Effect.flip))._tag).toBe("OidcLoginDisabledError");
    yield* writeConfigFile("{ not json");
    expect((yield* exchange({}).pipe(Effect.flip))._tag).toBe("OidcLoginDisabledError");

    yield* writeConfigFile(settingsFor(issuer, ["someone-else"]));
    // Set variables never fall back to the file, and reserved prefixes are rejected.
    for (const env of [
      { SESZAT_OIDC_ISSUER: issuer },
      { SESZAT_OIDC_SESSION_SUBJECT_PREFIX: "custom:" },
      { ...completeEnv, SESZAT_OIDC_AUDIENCE: "" },
      { ...completeEnv, SESZAT_OIDC_CLIENT_IDS: WEB_CLIENT },
      { ...completeEnv, SESZAT_OIDC_OWNER_USERS: encodeJson({ [MEMBER]: "former" }) },
      { ...completeEnv, SESZAT_OIDC_SESSION_SUBJECT_PREFIX: "peer:" },
      Object.fromEntries(Object.keys(completeEnv).map((name) => [name, ""])),
    ]) {
      expect((yield* exchange(env).pipe(Effect.flip))._tag).toBe("OidcLoginDisabledError");
    }
    // A complete environment replaces the file, whose owner list would refuse this token.
    expect((yield* exchange(completeEnv)).token_type).toBe("Bearer");
  }).pipe(Effect.provide(authLayer)),
);

it.effect("a local owner keeps prior session identity but disables issuer login", () =>
  Effect.gen(function* () {
    const { issuer, sign } = yield* startIssuer;
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const config = yield* ServerConfig.ServerConfig;
    const env = {
      SESZAT_OIDC_ISSUER: issuer,
      SESZAT_OIDC_AUDIENCE: AUDIENCE,
      SESZAT_OIDC_CLIENT_IDS: encodeJson([WEB_CLIENT]),
      SESZAT_OIDC_OWNER_SUBJECTS: encodeJson([OWNER]),
      SESZAT_OIDC_SESSION_SUBJECT_PREFIX: "custom:",
    };
    const token = yield* sign();
    const original = yield* OidcAuth.make(env);
    const grant = yield* original.exchangeAccessToken({ accessToken: token, client });
    const owner = {
      environmentId: "test-environment",
      ownerSubjects: [OWNER],
      sessionSubjectPrefix: "custom:",
      ownerNames: { [OWNER]: "Alex" },
      ownerProfiles: { [OWNER]: "alex" },
    };
    yield* fs.writeFileString(config.environmentIdPath, owner.environmentId);
    const file = path.join(config.stateDir, OidcAuth.LOCAL_OWNER_FILE);
    yield* fs.writeFileString(file, encodeJson(owner));
    const session = yield* (yield* SessionStore.SessionStore).verify(grant.access_token);
    for (const source of [{}, env]) {
      const local = yield* OidcAuth.make(source);
      const exchange = local.exchangeAccessToken({ accessToken: token, client });
      expect((yield* exchange.pipe(Effect.flip))._tag).toBe("OidcLoginDisabledError");
      const people = yield* OidcAuth.loadPeople(source);
      expect(people?.people).toEqual([{ subject: OWNER, name: "Alex" }]);
      expect(people?.profiles[OWNER]).toBe("alex");
      expect(OidcAuth.oidcAccountSubject(session, people?.sessionSubjectPrefix)).toBe(OWNER);
    }
    for (const change of [
      { environmentId: "another" },
      { ownerSubjects: [OWNER, MEMBER] },
      { ownerNames: { ...owner.ownerNames, [MEMBER]: "Former member" } },
      { ownerProfiles: { ...owner.ownerProfiles, [MEMBER]: "former" } },
      { sessionSubjectPrefix: "peer:" },
      { issuer },
    ]) {
      yield* fs.writeFileString(file, encodeJson({ ...owner, ...change }));
      expect((yield* Effect.exit(OidcAuth.loadPeople(env)))._tag).toBe("Failure");
    }
  }).pipe(Effect.provide(authLayer)),
);

it.effect("serves /api/auth/oidc/session over HTTP when configured and refuses when disabled", () =>
  Effect.gen(function* () {
    const { issuer, sign } = yield* startIssuer;
    const auth = yield* EnvironmentAuth.EnvironmentAuth;
    const sessions = yield* SessionStore.SessionStore;
    const secretStore = yield* ServerSecretStore.ServerSecretStore;
    class AuthTestApi extends HttpApi.make("environment").add(EnvironmentHttpApi.groups.auth) {}
    const serve = (oidc: OidcAuth.OidcAuth["Service"]) =>
      Effect.gen(function* () {
        const routes = HttpApiBuilder.layer(AuthTestApi).pipe(
          Layer.provide(AuthHttp.layer),
          Layer.provide(AuthHttp.layerAuthenticatedAuth),
          Layer.provide(Layer.succeed(OidcAuth.OidcAuth, oidc)),
          Layer.provide(Layer.succeed(EnvironmentAuth.EnvironmentAuth, auth)),
          Layer.provide(Layer.succeed(SessionStore.SessionStore, sessions)),
          Layer.provideMerge(Layer.succeed(ServerSecretStore.ServerSecretStore, secretStore)),
          Layer.provideMerge(
            HttpPlatform.layer.pipe(
              Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
              Layer.provideMerge(Etag.layerWeak),
            ),
          ),
        );
        const { handler, dispose } = HttpRouter.toWebHandler(routes, { disableLogger: true });
        yield* Effect.addFinalizer(() => Effect.promise(dispose));
        return handler;
      });
    const post = (handler: (request: Request) => Promise<Response>, accessToken: string) =>
      Effect.promise(() =>
        handler(
          new Request("http://127.0.0.1/api/auth/oidc/session", {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: encodeJson({ accessToken }),
          }),
        ),
      );

    const disabledHandler = yield* serve(yield* OidcAuth.make({}));
    const disabledResponse = yield* post(disabledHandler, yield* sign());
    expect(disabledResponse.status).toBe(403);

    yield* writeConfigFile(settingsFor(issuer));
    const enabledHandler = yield* serve(yield* OidcAuth.make({}));
    const enabledResponse = yield* post(enabledHandler, yield* sign());
    expect(enabledResponse.status).toBe(200);
    const body = (yield* Effect.promise(() => enabledResponse.json())) as {
      token_type: string;
      access_token: string;
    };
    expect(body.token_type).toBe("Bearer");
    expect((yield* sessions.verify(body.access_token)).subject).toBe(`oidc:${OWNER}`);
  }).pipe(Effect.provide(authLayer), Effect.scoped),
);
