import {
  AuthPersonClientScopes,
  AuthStandardClientScopes,
  TrimmedNonEmptyString,
  type AuthAccessTokenResult,
  type AuthClientMetadata,
} from "@seszat/contracts";
import {
  createRemoteJWKSet,
  decodeProtectedHeader,
  errors as JoseErrors,
  jwtVerify,
  type JWTVerifyGetKey,
} from "jose";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import { HttpClient, HttpClientResponse } from "effect/http";

import * as ServerConfig from "../config.ts";
import {
  ServerAuthAuthenticatedAccessTokenIssueError,
  toAccessTokenResult,
} from "./EnvironmentAuth.ts";
import * as SessionStore from "./SessionStore.ts";

export const OIDC_CONFIG_FILE = "oidc.json";
export const LOCAL_OWNER_FILE = "local-owner.json";
const DEFAULT_OIDC_SESSION_SUBJECT_PREFIX = "oidc:";
const DEFAULT_SESSION_LABEL = "OIDC account";
const RESERVED_SESSION_SUBJECT_PREFIXES = new Set(["peer:", "mcp-approval:"]);
const SESSION_SUBJECT_PREFIX_PATTERN = /^[a-z][a-z0-9_-]*:$/;
const OIDC_SESSION_SUBJECT_PATTERN = /^([a-z][a-z0-9_-]*:)(.+)$/;
// Asymmetric algorithms only: the keys come from the issuer's public JWKS.
const ALGORITHMS = [
  "RS256",
  "RS384",
  "RS512",
  "PS256",
  "PS384",
  "PS512",
  "ES256",
  "ES384",
  "ES512",
  "EdDSA",
];
// OIDC defines these claims only for ID tokens; an access token never carries them.
const ID_TOKEN_CLAIMS = ["nonce", "at_hash", "c_hash"] as const;
const ACCESS_TOKEN_TYPES = new Set(["jwt", "at+jwt"]);

const IssuerUrl = TrimmedNonEmptyString.pipe(
  Schema.check(
    Schema.makeFilter((value) => URL.canParse(value), { expected: "an absolute issuer URL" }),
  ),
);
const NonEmptyStrings = Schema.NonEmptyArray(TrimmedNonEmptyString);

const OwnerNames = Schema.Record(TrimmedNonEmptyString, TrimmedNonEmptyString);
// Profile names become file names, so they stay plain.
const OwnerProfiles = Schema.Record(
  TrimmedNonEmptyString,
  Schema.String.pipe(
    Schema.check(
      Schema.makeFilter((value) => /^[a-z][a-z0-9-]*$/.test(value), {
        expected: "a lowercase profile name",
      }),
    ),
  ),
);

// Linux login names, as useradd accepts them.
const OwnerUsers = Schema.Record(
  TrimmedNonEmptyString,
  Schema.String.pipe(
    Schema.check(
      Schema.makeFilter((value) => /^[a-z_][a-z0-9_-]{0,31}$/.test(value), {
        expected: "a Linux user name",
      }),
    ),
  ),
);

const SessionSubjectPrefix = Schema.String.pipe(
  Schema.check(
    Schema.makeFilter(
      (value) =>
        SESSION_SUBJECT_PREFIX_PATTERN.test(value) && !RESERVED_SESSION_SUBJECT_PREFIXES.has(value),
      { expected: "a lowercase colon-terminated session subject prefix" },
    ),
  ),
);

/**
 * `environmentOwnerSubject` may be omitted only when one person is admitted; every map key must
 * name an admitted subject in `ownerSubjects`.
 */
const checkPeople = Schema.makeFilter(
  (settings: {
    readonly ownerSubjects: ReadonlyArray<string>;
    readonly environmentOwnerSubject?: string | undefined;
    readonly ownerNames?: Readonly<Record<string, string>> | undefined;
    readonly ownerProfiles?: Readonly<Record<string, string>> | undefined;
    readonly ownerUsers?: Readonly<Record<string, string>> | undefined;
  }) => {
    const admitted = new Set(settings.ownerSubjects);
    if (settings.environmentOwnerSubject === undefined) {
      if (admitted.size !== 1) return "environmentOwnerSubject is required with several owners.";
    } else if (!admitted.has(settings.environmentOwnerSubject)) {
      return "environmentOwnerSubject must be one of ownerSubjects.";
    }
    if (!Object.keys(settings.ownerNames ?? {}).every((subject) => admitted.has(subject)))
      return "ownerNames may only name ownerSubjects.";
    if (!Object.keys(settings.ownerProfiles ?? {}).every((subject) => admitted.has(subject)))
      return "ownerProfiles may only name ownerSubjects.";
    return (
      Object.keys(settings.ownerUsers ?? {}).every((subject) => admitted.has(subject)) ||
      "ownerUsers may only name ownerSubjects."
    );
  },
);

const OidcSettings = Schema.Struct({
  issuer: IssuerUrl,
  audience: TrimmedNonEmptyString,
  clientIds: NonEmptyStrings,
  ownerSubjects: NonEmptyStrings,
  environmentOwnerSubject: Schema.optional(TrimmedNonEmptyString),
  ownerNames: Schema.optional(OwnerNames),
  ownerProfiles: Schema.optional(OwnerProfiles),
  ownerUsers: Schema.optional(OwnerUsers),
  sessionSubjectPrefix: Schema.optional(SessionSubjectPrefix),
  sessionLabel: Schema.optional(TrimmedNonEmptyString),
}).check(checkPeople);
type OidcSettings = typeof OidcSettings.Type;

// Keep the identity on existing sessions and local profiles without trusting an issuer.
const LocalOwner = Schema.Struct({
  environmentId: TrimmedNonEmptyString,
  ownerSubjects: Schema.Tuple([TrimmedNonEmptyString]),
  sessionSubjectPrefix: SessionSubjectPrefix,
  ownerNames: Schema.optional(OwnerNames),
  ownerProfiles: Schema.optional(OwnerProfiles),
}).check(checkPeople);
type LocalOwner = typeof LocalOwner.Type;
const decodeLocalOwner = Schema.decodeUnknownEffect(Schema.fromJsonString(LocalOwner), {
  onExcessProperty: "error",
});

const decodeSettingsFile = Schema.decodeUnknownEffect(Schema.fromJsonString(OidcSettings));
const decodeSettingsEnv = Schema.decodeUnknownEffect(
  Schema.Struct({
    issuer: IssuerUrl,
    audience: TrimmedNonEmptyString,
    clientIds: Schema.fromJsonString(NonEmptyStrings),
    ownerSubjects: Schema.fromJsonString(NonEmptyStrings),
    environmentOwnerSubject: Schema.optional(TrimmedNonEmptyString),
    ownerNames: Schema.optional(Schema.fromJsonString(OwnerNames)),
    ownerProfiles: Schema.optional(Schema.fromJsonString(OwnerProfiles)),
    ownerUsers: Schema.optional(Schema.fromJsonString(OwnerUsers)),
    sessionSubjectPrefix: Schema.optional(SessionSubjectPrefix),
    sessionLabel: Schema.optional(TrimmedNonEmptyString),
  }).check(checkPeople),
);

const OIDC_ENV_KEYS = [
  "SESZAT_OIDC_ISSUER",
  "SESZAT_OIDC_AUDIENCE",
  "SESZAT_OIDC_CLIENT_IDS",
  "SESZAT_OIDC_OWNER_SUBJECTS",
  "SESZAT_OIDC_ENVIRONMENT_OWNER_SUBJECT",
  "SESZAT_OIDC_OWNER_NAMES",
  "SESZAT_OIDC_OWNER_PROFILES",
  "SESZAT_OIDC_OWNER_USERS",
  "SESZAT_OIDC_SESSION_SUBJECT_PREFIX",
  "SESZAT_OIDC_SESSION_LABEL",
] as const;

/** The local owner or the people admitted by the identity provider. */
export interface OidcPeople {
  readonly environmentOwnerSubject: string;
  readonly people: ReadonlyArray<{ readonly subject: string; readonly name: string | null }>;
  /** Local instruction profile name by subject. */
  readonly profiles: Readonly<Record<string, string>>;
  /** Linux user by subject, for the people whose agents do not run as the server's user. */
  readonly users: Readonly<Record<string, string>>;
  /** Subject prefix carried by issued OIDC bearer sessions (default `"oidc:"`). */
  readonly sessionSubjectPrefix: string;
}

/**
 * The OIDC account subject a bearer session was issued to, or null for any other session.
 * When OIDC config is missing, invalid, or uses another prefix, any non-reserved prefixed
 * bearer session still returns its prefixed subject so existing sessions fail closed and never
 * escalate to the environment owner.
 */
export function oidcAccountSubject(
  session: {
    readonly subject: string;
    readonly method: string;
  },
  configuredPrefix?: string | null,
): string | null {
  if (session.method !== "bearer-access-token") return null;
  if (configuredPrefix != null && session.subject.startsWith(configuredPrefix)) {
    return session.subject.slice(configuredPrefix.length) || null;
  }
  const match = OIDC_SESSION_SUBJECT_PATTERN.exec(session.subject);
  if (match === null) return null;
  const [, prefix, subject] = match;
  if (prefix === undefined || subject === undefined) return null;
  if (RESERVED_SESSION_SUBJECT_PREFIXES.has(prefix)) return null;
  return session.subject;
}

type Environment = Readonly<Record<string, string | undefined>>;

const Discovery = Schema.Struct({
  issuer: Schema.String,
  jwks_uri: Schema.URLFromString,
});

export class OidcLoginDisabledError extends Schema.TaggedError<OidcLoginDisabledError>()(
  "OidcLoginDisabledError",
  {},
) {
  override get message(): string {
    return "OIDC login is not configured for this environment.";
  }
}

export class OidcTokenRejectedError extends Schema.TaggedError<OidcTokenRejectedError>()(
  "OidcTokenRejectedError",
  {
    check: Schema.Literals(["token", "token_type", "client", "subject"]),
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return `The OIDC token was rejected (${this.check}).`;
  }
}

export class OidcVerificationError extends Schema.TaggedError<OidcVerificationError>()(
  "OidcVerificationError",
  {
    stage: Schema.Literals(["discovery", "keys"]),
    cause: Schema.Defect(),
  },
) {
  override get message(): string {
    return `Could not verify the OIDC token (${this.stage}).`;
  }
}

export class OidcAuth extends Context.Service<
  OidcAuth,
  {
    /** Verifies an admitted person's OIDC access token and issues a bearer session. */
    readonly exchangeAccessToken: (input: {
      readonly accessToken: string;
      readonly client: AuthClientMetadata;
    }) => Effect.Effect<
      AuthAccessTokenResult,
      | OidcLoginDisabledError
      | OidcTokenRejectedError
      | OidcVerificationError
      | ServerAuthAuthenticatedAccessTokenIssueError
    >;
  }
>()("@seszat/server/auth/OidcAuth") {}

// jose reports these for a token that is malformed, badly signed, or fails a claim check.
// Anything else (fetch failures, an invalid key set, timeouts) means verification was impossible.
const TOKEN_ERRORS = [
  JoseErrors.JWTExpired,
  JoseErrors.JWTClaimValidationFailed,
  JoseErrors.JWTInvalid,
  JoseErrors.JWSInvalid,
  JoseErrors.JWSSignatureVerificationFailed,
  JoseErrors.JOSEAlgNotAllowed,
  JoseErrors.JOSENotSupported,
  JoseErrors.JWKSNoMatchingKey,
  JoseErrors.JWKSMultipleMatchingKeys,
];
const isTokenError = (cause: unknown) => TOKEN_ERRORS.some((type) => cause instanceof type);

/**
 * A local owner disables external login, including stale service environment settings.
 * Otherwise read SESZAT_OIDC_* when any of it is set, even to an empty value, or
 * else stateDir/oidc.json. Changes apply on the next launch. An incomplete or invalid source
 * disables OIDC login rather than falling back, so other authentication keeps working.
 */
const loadSettings = Effect.fnUntraced(function* (env: Environment) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const config = yield* ServerConfig.ServerConfig;
  const localPath = path.join(config.stateDir, LOCAL_OWNER_FILE);
  if (yield* fs.exists(localPath).pipe(Effect.orDie)) {
    const owner = yield* fs.readFileString(localPath).pipe(
      Effect.flatMap(decodeLocalOwner),
      Effect.catch(() => Effect.die(new Error("Invalid local owner configuration."))),
    );
    const id = yield* fs.readFileString(config.environmentIdPath).pipe(Effect.orDie);
    if (owner.environmentId !== id.trim()) {
      return yield* Effect.die(new Error("Local owner belongs to another environment."));
    }
    return Option.some<LocalOwner | OidcSettings>(owner);
  }
  // Read directly: Effect's environment provider treats an empty variable as unset.
  if (OIDC_ENV_KEYS.some((key) => env[key] !== undefined)) {
    return yield* decodeSettingsEnv({
      issuer: env.SESZAT_OIDC_ISSUER,
      audience: env.SESZAT_OIDC_AUDIENCE,
      clientIds: env.SESZAT_OIDC_CLIENT_IDS,
      ownerSubjects: env.SESZAT_OIDC_OWNER_SUBJECTS,
      ...(env.SESZAT_OIDC_ENVIRONMENT_OWNER_SUBJECT === undefined
        ? {}
        : { environmentOwnerSubject: env.SESZAT_OIDC_ENVIRONMENT_OWNER_SUBJECT }),
      ...(env.SESZAT_OIDC_OWNER_NAMES === undefined
        ? {}
        : { ownerNames: env.SESZAT_OIDC_OWNER_NAMES }),
      ...(env.SESZAT_OIDC_OWNER_PROFILES === undefined
        ? {}
        : { ownerProfiles: env.SESZAT_OIDC_OWNER_PROFILES }),
      ...(env.SESZAT_OIDC_OWNER_USERS === undefined
        ? {}
        : { ownerUsers: env.SESZAT_OIDC_OWNER_USERS }),
      ...(env.SESZAT_OIDC_SESSION_SUBJECT_PREFIX === undefined
        ? {}
        : { sessionSubjectPrefix: env.SESZAT_OIDC_SESSION_SUBJECT_PREFIX }),
      ...(env.SESZAT_OIDC_SESSION_LABEL === undefined
        ? {}
        : { sessionLabel: env.SESZAT_OIDC_SESSION_LABEL }),
    }).pipe(
      Effect.asSome,
      Effect.catch(() =>
        Effect.logWarning(
          "OIDC login is disabled: set the SESZAT_OIDC_* variables to valid values.",
        ).pipe(Effect.as(Option.none<OidcSettings>())),
      ),
    );
  }
  const configPath = path.join(config.stateDir, OIDC_CONFIG_FILE);
  const configured = yield* fs.exists(configPath).pipe(Effect.orElseSucceed(() => false));
  if (!configured) return Option.none<OidcSettings>();
  return yield* fs.readFileString(configPath).pipe(
    Effect.flatMap(decodeSettingsFile),
    Effect.asSome,
    Effect.catch(() =>
      Effect.logWarning("OIDC login is disabled: its configuration file is invalid.", {
        path: configPath,
      }).pipe(Effect.as(Option.none<OidcSettings>())),
    ),
  );
});

function peopleOf(settings: Omit<OidcSettings, "issuer" | "audience" | "clientIds">): OidcPeople {
  return {
    // The settings check guarantees a single admitted owner when this is absent.
    environmentOwnerSubject: settings.environmentOwnerSubject ?? settings.ownerSubjects[0],
    people: [...new Set(settings.ownerSubjects)].map((subject) => ({
      subject,
      name: settings.ownerNames?.[subject] ?? null,
    })),
    profiles: settings.ownerProfiles ?? {},
    users: settings.ownerUsers ?? {},
    sessionSubjectPrefix: settings.sessionSubjectPrefix ?? DEFAULT_OIDC_SESSION_SUBJECT_PREFIX,
  };
}

/** Session ownership outlives external login on a converted personal server. */
export const loadPeople = Effect.fn("OidcAuth.loadPeople")(function* (
  env: Environment = process.env,
) {
  const loaded = yield* loadSettings(env);
  return Option.isNone(loaded) ? null : peopleOf(loaded.value);
});

export const make = Effect.fn("OidcAuth.make")(function* (env: Environment = process.env) {
  const sessions = yield* SessionStore.SessionStore;
  const http = yield* HttpClient.HttpClient;
  const loaded = yield* loadSettings(env);
  if (Option.isNone(loaded) || !("issuer" in loaded.value)) {
    return OidcAuth.of({
      exchangeAccessToken: Effect.fn("OidcAuth.exchangeAccessToken")(() =>
        Effect.fail(new OidcLoginDisabledError()),
      ),
    });
  }
  const settings = loaded.value;
  const people = peopleOf(settings);
  const sessionLabel = settings.sessionLabel ?? DEFAULT_SESSION_LABEL;
  const clientIds = new Set(settings.clientIds);
  const ownerSubjects = new Set(settings.ownerSubjects);
  const issuerOrigin = new URL(settings.issuer).origin;
  yield* Effect.logInfo("OIDC login is enabled.", {
    issuer: settings.issuer,
    audience: settings.audience,
  });

  // jose caches the key set and refetches it when the issuer rotates keys.
  let keys: JWTVerifyGetKey | undefined;
  const resolveKeys = Effect.gen(function* () {
    if (keys) return keys;
    const discovery = yield* http
      .get(`${settings.issuer.replace(/\/$/, "")}/.well-known/openid-configuration`)
      .pipe(
        Effect.flatMap(HttpClientResponse.filterStatusOk),
        Effect.flatMap(HttpClientResponse.schemaBodyJson(Discovery)),
        Effect.timeout("10 seconds"),
        Effect.mapError((cause) => new OidcVerificationError({ stage: "discovery", cause })),
      );
    if (discovery.issuer !== settings.issuer || discovery.jwks_uri.origin !== issuerOrigin) {
      return yield* new OidcVerificationError({
        stage: "discovery",
        cause: new Error("Discovery does not match the configured issuer."),
      });
    }
    keys = createRemoteJWKSet(discovery.jwks_uri);
    return keys;
  });

  const verify = Effect.fn("OidcAuth.verify")(function* (accessToken: string) {
    const header = yield* Effect.try({
      try: () => decodeProtectedHeader(accessToken),
      catch: (cause) => new OidcTokenRejectedError({ check: "token", cause }),
    });
    if (
      header.typ !== undefined &&
      !ACCESS_TOKEN_TYPES.has(header.typ.toLowerCase().replace(/^application\//, ""))
    ) {
      return yield* new OidcTokenRejectedError({ check: "token_type" });
    }
    const getKey = yield* resolveKeys;
    const { payload } = yield* Effect.tryPromise({
      try: () =>
        jwtVerify(accessToken, getKey, {
          issuer: settings.issuer,
          audience: settings.audience,
          algorithms: ALGORITHMS,
          requiredClaims: ["exp", "sub"],
          clockTolerance: 5,
        }),
      catch: (cause) =>
        isTokenError(cause)
          ? new OidcTokenRejectedError({ check: "token", cause })
          : new OidcVerificationError({ stage: "keys", cause }),
    });
    if (ID_TOKEN_CLAIMS.some((claim) => claim in payload)) {
      return yield* new OidcTokenRejectedError({ check: "token_type" });
    }
    // RFC 9068 names the client in client_id; some issuers only send azp. Both must agree.
    const azp = typeof payload.azp === "string" ? payload.azp : undefined;
    const clientId = typeof payload.client_id === "string" ? payload.client_id : azp;
    if (
      clientId === undefined ||
      !clientIds.has(clientId) ||
      (payload.azp !== undefined && payload.azp !== clientId)
    ) {
      return yield* new OidcTokenRejectedError({ check: "client" });
    }
    if (payload.sub === undefined || !ownerSubjects.has(payload.sub)) {
      return yield* new OidcTokenRejectedError({ check: "subject" });
    }
    return payload.sub;
  });

  const exchangeAccessToken: OidcAuth["Service"]["exchangeAccessToken"] = Effect.fn(
    "OidcAuth.exchangeAccessToken",
  )(function* (input) {
    const subject = yield* verify(input.accessToken).pipe(
      Effect.tapError((error) =>
        error._tag === "OidcTokenRejectedError"
          ? Effect.logWarning("Rejected OIDC token.", { check: error.check })
          : Effect.void,
      ),
    );
    const session = yield* sessions
      .issue({
        method: "bearer-access-token",
        subject: `${people.sessionSubjectPrefix}${subject}`,
        scopes:
          subject === people.environmentOwnerSubject
            ? AuthStandardClientScopes
            : AuthPersonClientScopes,
        client: { ...input.client, label: input.client.label ?? sessionLabel },
      })
      .pipe(
        Effect.mapError((cause) => new ServerAuthAuthenticatedAccessTokenIssueError({ cause })),
      );
    return toAccessTokenResult(session, yield* DateTime.now);
  });

  return OidcAuth.of({ exchangeAccessToken });
});

export const layer = Layer.effect(OidcAuth, make());
