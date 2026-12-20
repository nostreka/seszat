import { describe, expect, it } from "@effect/vitest";

import { isTailnetUsageClient } from "./http.ts";

describe("isTailnetUsageClient", () => {
  // Catches a loopback engine behind a tailnet proxy refusing its own tailnet clients, or a
  // loopback relay without a proxy-appended tailnet address becoming an anonymous tailnet client.
  it("accepts tailnet clients directly or through a local proxy, and nothing else", () => {
    const direct = { host: "100.64.0.18" };
    const proxied = { host: "127.0.0.1", peer: "127.0.0.1" };
    const client = "100.64.0.9";

    expect(isTailnetUsageClient({ ...direct, peer: client, headers: {} })).toBe(true);
    expect(isTailnetUsageClient({ ...direct, peer: "127.0.0.1", headers: {} })).toBe(false);
    expect(isTailnetUsageClient({ ...proxied, headers: { "x-forwarded-for": client } })).toBe(true);
    expect(
      isTailnetUsageClient({
        ...proxied,
        headers: { "x-forwarded-for": `${client}, 203.0.113.7` },
      }),
    ).toBe(false);
    expect(isTailnetUsageClient({ ...proxied, headers: {} })).toBe(false);
    expect(
      isTailnetUsageClient({ ...proxied, headers: { "x-forwarded-for": client, "cf-ray": "1" } }),
    ).toBe(false);
    expect(
      isTailnetUsageClient({
        ...proxied,
        headers: { "x-forwarded-for": client, origin: "https://example.com" },
      }),
    ).toBe(false);
    expect(
      isTailnetUsageClient({
        host: "0.0.0.0",
        peer: "127.0.0.1",
        headers: { "x-forwarded-for": client },
      }),
    ).toBe(false);
  });
});
