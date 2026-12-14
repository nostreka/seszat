import { describe, expect, it } from "vite-plus/test";
import * as Schema from "effect/Schema";

import {
  AuthAdministrativeClientScopes,
  AuthEnvironmentScopes,
  AuthEnvironmentScope,
  authScopeRequiredResponse,
  AuthGrantScopes,
  AuthStandardClientScopes,
  authScopeResponse,
  AuthSessionState,
  sessionGrantsScope,
} from "./auth.ts";
import { EnvironmentAuthInvalidError } from "./environmentHttp.ts";

describe("authorization grants", () => {
  it("decodes retired review and relay credentials without offering them in new grants", () => {
    const decodeAuthEnvironmentScopes = Schema.decodeSync(AuthEnvironmentScopes);
    const decodeAuthGrantScopes = Schema.decodeUnknownSync(AuthGrantScopes);

    for (const retired of [
      "review:write",
      "relay:read",
      "relay:write",
      "relay:configure",
    ] as const) {
      expect(decodeAuthEnvironmentScopes([retired])).toEqual([retired]);
      expect(() => decodeAuthGrantScopes([retired])).toThrow();
      expect(AuthStandardClientScopes).not.toContain(retired);
      expect(AuthAdministrativeClientScopes).not.toContain(retired);
    }
  });

  it.each(AuthEnvironmentScope.literals)("identifies the exact required scope %s", (scope) => {
    expect(authScopeRequiredResponse(scope)).toEqual({
      requiredPermission: scope,
      requiredScope: scope,
    });
  });

  it("returns the granted scopes without expanding or hiding them", () => {
    const response = authScopeResponse(AuthStandardClientScopes);
    expect(response.scopes).toEqual(AuthStandardClientScopes);
    expect(response.permissions).toEqual(AuthStandardClientScopes);
  });

  it("ignores unknown response permissions without falling back to broader scopes", () => {
    const decodeAuthSessionState = Schema.decodeUnknownSync(AuthSessionState);

    const session = decodeAuthSessionState({
      authenticated: true,
      auth: {
        policy: "loopback-browser",
        bootstrapMethods: [],
        sessionMethods: [],
        sessionCookieName: "session",
      },
      scopes: ["orchestration:operate"],
      permissions: ["future:permission"],
    });
    expect(session.permissions).toEqual([]);
    expect(sessionGrantsScope(session, "orchestration:operate")).toBe(false);
    expect(sessionGrantsScope(session, "settings:write")).toBe(false);
  });

  it.each([
    {
      label: "exact permissions over the legacy presentation",
      session: {
        authenticated: true,
        scopes: ["orchestration:operate"],
        permissions: ["filesystem:read"],
      },
      scope: "settings:write",
      expected: false,
    },
    {
      label: "a permission absent from the legacy presentation",
      session: { authenticated: true, scopes: [], permissions: ["filesystem:read"] },
      scope: "filesystem:read",
      expected: true,
    },

    {
      label: "no implicit settings access from operating a thread",
      session: { authenticated: true, scopes: ["orchestration:operate"] },
      scope: "settings:write",
      expected: false,
    },
    {
      label: "the exact scope",
      session: { authenticated: true, scopes: ["settings:write"] },
      scope: "settings:write",
      expected: true,
    },
    {
      label: "nothing for an unauthenticated session",
      session: { authenticated: false, scopes: ["orchestration:operate"] },
      scope: "settings:write",
      expected: false,
    },
    {
      label: "no implicit access management",
      session: { authenticated: true, scopes: ["orchestration:operate"] },
      scope: "access:write",
      expected: false,
    },
  ] as const)("sessionGrantsScope accepts $label", ({ session, scope, expected }) => {
    expect(sessionGrantsScope(session, scope)).toBe(expected);
  });

  it("keeps auth invalid credential failure reasons forward- and backward-compatible", () => {
    const codec = Schema.toCodecJson(EnvironmentAuthInvalidError);
    const expired = new EnvironmentAuthInvalidError({
      code: "auth_invalid",
      reason: "invalid_credential",
      credentialFailureReason: "session_expired",
      traceId: "trace-1",
    });
    const encoded = Schema.encodeSync(codec)(expired);
    expect(encoded).toMatchObject({
      code: "auth_invalid",
      reason: "invalid_credential",
      credentialFailureReason: "session_expired",
    });
    expect(Schema.decodeSync(codec)(encoded).credentialFailureReason).toBe("session_expired");
    expect(
      Schema.decodeSync(codec)({
        _tag: "EnvironmentAuthInvalidError",
        code: "auth_invalid",
        reason: "invalid_credential",
        traceId: "trace-old",
      }).credentialFailureReason,
    ).toBeUndefined();
    expect(
      Schema.decodeSync(codec)({
        _tag: "EnvironmentAuthInvalidError",
        code: "auth_invalid",
        reason: "invalid_credential",
        credentialFailureReason: "future_reason",
        traceId: "trace-future",
      }).credentialFailureReason,
    ).toBeUndefined();
  });
});
