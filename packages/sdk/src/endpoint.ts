import {
  type AuthClientPresentationMetadata,
  CLIENT_CAPABILITIES_QUERY_PARAM,
  type ExecutionEnvironmentDescriptor,
  ORCHESTRATION_PROTOCOL_QUERY_PARAM,
  ORCHESTRATION_PROTOCOL_VERSION,
  SETTINGS_SECRET_REFERENCES_CAPABILITY,
} from "@seszat/contracts";

import { SeszatConnectionError } from "./errors.ts";
import { SOCKET_FRAME_PARTS_QUERY_PARAM } from "./socketFrameParts.ts";

const SUPPORTED_PROTOCOLS = new Set(["http:", "https:", "ws:", "wss:"]);
const PAIRING_TOKEN_PARAM = "token";

export interface DirectPairingInput {
  readonly pairingUrl?: string;
  readonly host?: string;
  readonly pairingCode?: string;
}

export interface ResolvedDirectPairingTarget {
  readonly httpBaseUrl: string;
  readonly wsBaseUrl: string;
  readonly credential: string;
}

function parseUrlWithProtocol(rawValue: string): URL {
  const trimmed = rawValue.trim();
  if (trimmed.length === 0) {
    throw new SeszatConnectionError({
      reason: "invalid-url",
      detail: "Environment URL must not be empty.",
    });
  }
  const withoutLeadingSlashes = trimmed.replace(/^\/+/, "");
  const hasScheme = /^[a-zA-Z][a-zA-Z\d+-]*:\/\//.test(withoutLeadingSlashes);
  const candidate = hasScheme ? withoutLeadingSlashes : `http://${withoutLeadingSlashes}`;
  let url: URL;
  try {
    url = new URL(candidate);
  } catch (cause) {
    throw new SeszatConnectionError({
      reason: "invalid-url",
      detail: `Environment URL is invalid: ${rawValue}`,
      cause,
    });
  }
  if (!SUPPORTED_PROTOCOLS.has(url.protocol)) {
    throw new SeszatConnectionError({
      reason: "invalid-url",
      detail: `Environment URL must use http, https, ws, or wss. Received ${url.protocol}`,
    });
  }
  return url;
}

export function normalizeHttpBaseUrl(rawValue: string): string {
  const url = parseUrlWithProtocol(rawValue);
  if (url.protocol === "ws:") {
    url.protocol = "http:";
  } else if (url.protocol === "wss:") {
    url.protocol = "https:";
  }
  url.pathname = "/";
  url.search = "";
  url.hash = "";
  return url.toString();
}

export function deriveWsBaseUrl(httpBaseUrl: string): string {
  const url = new URL(normalizeHttpBaseUrl(httpBaseUrl));
  url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
  return url.toString();
}

export function endpointUrl(httpBaseUrl: string, pathname: string): string {
  const url = new URL(normalizeHttpBaseUrl(httpBaseUrl));
  url.pathname = pathname;
  url.search = "";
  url.hash = "";
  return url.toString();
}

export function rpcSocketUrl(wsBaseUrl: string): URL {
  const url = parseUrlWithProtocol(wsBaseUrl);
  if (url.protocol === "http:") {
    url.protocol = "ws:";
  } else if (url.protocol === "https:") {
    url.protocol = "wss:";
  }
  if (url.pathname === "" || url.pathname === "/") {
    url.pathname = "/ws";
  }
  return url;
}

export function isLoopbackUrl(rawValue: string): boolean {
  try {
    const { hostname } = new URL(normalizeHttpBaseUrl(rawValue));
    const normalized = hostname.toLowerCase();
    return (
      normalized === "localhost" ||
      normalized === "127.0.0.1" ||
      normalized === "::1" ||
      normalized === "[::1]" ||
      normalized.endsWith(".localhost")
    );
  } catch {
    return false;
  }
}

function readPairingTokenFromUrl(url: URL): string | null {
  const hash = url.hash.startsWith("#") ? url.hash.slice(1) : url.hash;
  const hashToken = new URLSearchParams(hash).get(PAIRING_TOKEN_PARAM)?.trim() ?? "";
  if (hashToken.length > 0) return hashToken;
  const searchToken = url.searchParams.get(PAIRING_TOKEN_PARAM)?.trim() ?? "";
  return searchToken.length > 0 ? searchToken : null;
}

export function parseDirectPairingTarget(input: DirectPairingInput): ResolvedDirectPairingTarget {
  const pairingUrl = input.pairingUrl?.trim() ?? "";
  if (pairingUrl.length > 0) {
    const parsed = parseUrlWithProtocol(pairingUrl);
    if (parsed.searchParams.has("host")) {
      throw new SeszatConnectionError({
        reason: "invalid-pairing",
        detail: "Pair directly with the server that issued the code.",
      });
    }
    const credential = readPairingTokenFromUrl(parsed);
    if (credential === null) {
      throw new SeszatConnectionError({
        reason: "invalid-pairing",
        detail: "Pairing URL is missing its token parameter.",
      });
    }
    const httpBaseUrl = normalizeHttpBaseUrl(parsed.toString());
    return {
      httpBaseUrl,
      wsBaseUrl: deriveWsBaseUrl(httpBaseUrl),
      credential,
    };
  }

  const host = input.host?.trim() ?? "";
  const pairingCode = input.pairingCode?.trim() ?? "";
  if (host.length === 0) {
    throw new SeszatConnectionError({
      reason: "invalid-pairing",
      detail: "Provide either pairingUrl or host and pairingCode.",
    });
  }
  if (pairingCode.length === 0) {
    throw new SeszatConnectionError({
      reason: "invalid-pairing",
      detail: "Pairing code must not be empty.",
    });
  }
  const httpBaseUrl = normalizeHttpBaseUrl(host);
  return {
    httpBaseUrl,
    wsBaseUrl: deriveWsBaseUrl(httpBaseUrl),
    credential: pairingCode,
  };
}

export function checkProtocolCompatibility(
  descriptor: ExecutionEnvironmentDescriptor,
): SeszatConnectionError | null {
  const serverVersion = descriptor.orchestrationProtocolVersion ?? 1;
  if (serverVersion === ORCHESTRATION_PROTOCOL_VERSION) {
    return null;
  }
  return new SeszatConnectionError({
    reason: "unsupported-protocol",
    detail:
      serverVersion > ORCHESTRATION_PROTOCOL_VERSION
        ? `Host ${descriptor.label} requires orchestration protocol v${serverVersion}, but this SDK supports v${ORCHESTRATION_PROTOCOL_VERSION}.`
        : `Host ${descriptor.label} uses orchestration protocol v${serverVersion}, but this SDK requires v${ORCHESTRATION_PROTOCOL_VERSION}.`,
  });
}

/**
 * Attaches wire negotiation and optional presentation metadata to a direct RPC socket URL.
 * Never attaches telemetry or account/device usage identifiers.
 */
export function appendDirectConnectionParams(
  url: URL,
  clientMetadata?: AuthClientPresentationMetadata,
): URL {
  url.searchParams.set(ORCHESTRATION_PROTOCOL_QUERY_PARAM, String(ORCHESTRATION_PROTOCOL_VERSION));
  url.searchParams.set(CLIENT_CAPABILITIES_QUERY_PARAM, SETTINGS_SECRET_REFERENCES_CAPABILITY);
  url.searchParams.set(SOCKET_FRAME_PARTS_QUERY_PARAM, "1");
  url.searchParams.set("connectionMethod", "direct");

  if (clientMetadata?.surface) {
    url.searchParams.set("clientSurface", clientMetadata.surface);
  }
  if (clientMetadata?.appVersion) {
    url.searchParams.set("clientAppVersion", clientMetadata.appVersion);
  }
  if (clientMetadata?.deviceType) {
    const deviceType =
      clientMetadata.deviceType === "mobile"
        ? "phone"
        : clientMetadata.deviceType === "desktop" || clientMetadata.deviceType === "tablet"
          ? clientMetadata.deviceType
          : "unknown";
    url.searchParams.set("clientDeviceType", deviceType);
  }
  if (clientMetadata?.os) {
    url.searchParams.set("clientOs", clientMetadata.os);
  }
  if (clientMetadata?.surface === "web") {
    if (clientMetadata.webDeployment) {
      url.searchParams.set("clientWebDeployment", clientMetadata.webDeployment);
    }
    if (clientMetadata.browser) {
      url.searchParams.set("clientBrowser", clientMetadata.browser);
    }
  }
  if (clientMetadata?.surface === "mobile") {
    if (clientMetadata.osMajorVersion !== undefined) {
      url.searchParams.set("clientOsMajorVersion", String(clientMetadata.osMajorVersion));
    }
    if (clientMetadata.deviceModel) {
      url.searchParams.set("clientDeviceModel", clientMetadata.deviceModel);
    }
  }
  return url;
}
