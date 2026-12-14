import { describe, expect, it } from "@effect/vitest";

import {
  appendDirectConnectionParams,
  checkProtocolCompatibility,
  deriveWsBaseUrl,
  isLoopbackUrl,
  normalizeHttpBaseUrl,
  parseDirectPairingTarget,
  rpcSocketUrl,
} from "./endpoint.ts";
import { TEST_DESCRIPTOR } from "./testkit.ts";

describe("endpoint helpers", () => {
  it("normalizes loopback and remote direct URLs", () => {
    expect(normalizeHttpBaseUrl("127.0.0.1:3773")).toBe("http://127.0.0.1:3773/");
    expect(normalizeHttpBaseUrl("wss://host.example/ws?foo=1")).toBe("https://host.example/");
    expect(deriveWsBaseUrl("https://host.example/path")).toBe("wss://host.example/");
    expect(rpcSocketUrl("http://127.0.0.1:3773").toString()).toBe("ws://127.0.0.1:3773/ws");
    expect(isLoopbackUrl("http://127.0.0.1:3773")).toBe(true);
    expect(isLoopbackUrl("https://seszat.example")).toBe(false);
  });

  it("parses direct pairing URLs and host+code inputs", () => {
    expect(
      parseDirectPairingTarget({ pairingUrl: "https://host.example/pair#token=pair-secret" }),
    ).toEqual({
      httpBaseUrl: "https://host.example/",
      wsBaseUrl: "wss://host.example/",
      credential: "pair-secret",
    });

    expect(parseDirectPairingTarget({ host: "127.0.0.1:3773", pairingCode: "CODE-1234" })).toEqual({
      httpBaseUrl: "http://127.0.0.1:3773/",
      wsBaseUrl: "ws://127.0.0.1:3773/",
      credential: "CODE-1234",
    });

    expect(() =>
      parseDirectPairingTarget({
        pairingUrl: "https://example.org/pair?host=other.example.org#token=pair-secret",
      }),
    ).toThrow("Pair directly");
    expect(() => parseDirectPairingTarget({ pairingUrl: "https://host.example/" })).toThrow(
      "Pairing URL is missing its token parameter.",
    );
  });

  it("attaches protocol negotiation without telemetry or usage identifiers", () => {
    const url = appendDirectConnectionParams(new URL("wss://host.example/ws"), {
      surface: "cli",
      os: "Linux",
      appVersion: "0.1.0",
    });

    expect(url.searchParams.get("orchestrationProtocol")).toBe("2");
    expect(url.searchParams.get("frameParts")).toBe("1");
    expect(url.searchParams.get("connectionMethod")).toBe("direct");
    expect(url.searchParams.get("clientSurface")).toBe("cli");
    expect(url.searchParams.has("clientOwner")).toBe(false);
    expect(url.searchParams.has("clientDevice")).toBe(false);
  });

  it("checks orchestration protocol compatibility", () => {
    expect(checkProtocolCompatibility(TEST_DESCRIPTOR)).toBeNull();
    const mismatch = checkProtocolCompatibility({
      ...TEST_DESCRIPTOR,
      orchestrationProtocolVersion: 1,
    });
    expect(mismatch?.reason).toBe("unsupported-protocol");
  });
});
