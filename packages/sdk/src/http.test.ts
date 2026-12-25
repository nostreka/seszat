import {
  AuthAccessTokenType,
  EnvironmentId,
  ExecutionEnvironmentDescriptor,
  ORCHESTRATION_PROTOCOL_HEADER,
  ORCHESTRATION_PROTOCOL_VERSION_TEXT,
  OrchestrationV2ShellHttpSnapshot,
  OrchestrationV2ThreadBoundedSnapshot,
  OrchestrationV2ThreadHistoryPage,
  OrchestrationV2ThreadTranscript,
  ThreadId,
} from "@seszat/contracts";
import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";
import * as TestClock from "effect/testing/TestClock";

import {
  fetchShellSnapshot,
  fetchThreadBoundedSnapshot,
  fetchThreadHistoryPage,
  fetchThreadTranscript,
  issueWebSocketTicket,
  layerHttpClient,
  makeDirectAuthState,
  pairDirect,
} from "./http.ts";
import {
  makeShellSnapshot,
  makeThreadProjection,
  TEST_DESCRIPTOR,
  TEST_ENVIRONMENT_ID,
  TEST_TIMESTAMP,
} from "./testkit.ts";

const encodeDescriptor = Schema.encodeSync(ExecutionEnvironmentDescriptor);
const encodeShellHttp = Schema.encodeSync(OrchestrationV2ShellHttpSnapshot);
const encodeBoundedSnapshot = Schema.encodeSync(OrchestrationV2ThreadBoundedSnapshot);
const encodeHistoryPage = Schema.encodeSync(OrchestrationV2ThreadHistoryPage);
const encodeTranscript = Schema.encodeSync(OrchestrationV2ThreadTranscript);

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json" },
  });
}

describe("http auth, pairing, and orchestration reads", () => {
  it.effect("pairs directly with bearer and refuses environment mismatch before redeeming", () =>
    Effect.gen(function* () {
      const seenPaths: Array<string> = [];
      const fakeFetch: typeof globalThis.fetch = async (input, init) => {
        const request = input instanceof Request ? input : new Request(input, init);
        const url = new URL(request.url);
        seenPaths.push(`${request.method} ${url.pathname}`);
        if (url.pathname === "/.well-known/seszat/environment") {
          return jsonResponse(encodeDescriptor(TEST_DESCRIPTOR));
        }
        if (url.pathname === "/oauth/token") {
          return jsonResponse({
            access_token: "bearer-access-1",
            issued_token_type: AuthAccessTokenType,
            token_type: "Bearer",
            expires_in: 3600,
            scope: "orchestration:read orchestration:operate",
          });
        }
        return new Response("not found", { status: 404 });
      };

      const mismatch = yield* pairDirect({
        pairingUrl: "http://127.0.0.1:3773/#token=one-time-code",
        expectedEnvironmentId: EnvironmentId.make("env-different"),
      }).pipe(Effect.provide(layerHttpClient(fakeFetch)), Effect.flip);

      expect(mismatch.reason).toBe("environment-mismatch");
      expect(seenPaths).toEqual(["GET /.well-known/seszat/environment"]);

      const paired = yield* pairDirect({
        pairingUrl: "http://127.0.0.1:3773/#token=one-time-code",
        expectedEnvironmentId: TEST_ENVIRONMENT_ID,
      }).pipe(Effect.provide(layerHttpClient(fakeFetch)));

      expect(paired.environmentId).toBe(TEST_ENVIRONMENT_ID);
      expect(paired.credential).toEqual({ type: "bearer", token: "bearer-access-1" });
      expect(paired.scopes).toEqual(["orchestration:read", "orchestration:operate"]);
    }),
  );

  it.effect("pairs with DPoP and renews expiring or rejected access tokens", () =>
    Effect.gen(function* () {
      let tokenGeneration = 0;
      let rejectedOnce = false;
      const updatedTokens: Array<string> = [];

      const fakeFetch: typeof globalThis.fetch = async (input, init) => {
        const request = input instanceof Request ? input : new Request(input, init);
        const url = new URL(request.url);
        if (url.pathname === "/.well-known/seszat/environment") {
          return jsonResponse(encodeDescriptor(TEST_DESCRIPTOR));
        }
        if (url.pathname === "/oauth/token") {
          tokenGeneration += 1;
          expect(request.headers.get("dpop")).toContain("proof:POST");
          return jsonResponse({
            access_token: `dpop-token-${tokenGeneration}`,
            issued_token_type: AuthAccessTokenType,
            token_type: "DPoP",
            expires_in: 600,
            scope: "orchestration:read orchestration:operate",
          });
        }
        if (url.pathname === "/api/orchestration/shell") {
          expect(request.headers.get(ORCHESTRATION_PROTOCOL_HEADER)).toBe(
            ORCHESTRATION_PROTOCOL_VERSION_TEXT,
          );
          if (!rejectedOnce) {
            rejectedOnce = true;
            return jsonResponse(
              {
                _tag: "EnvironmentAuthInvalidError",
                code: "auth_invalid",
                reason: "invalid_credential",
                traceId: "trace-1",
              },
              401,
            );
          }
          expect(request.headers.get("authorization")).toBe("DPoP dpop-token-2");
          return jsonResponse(encodeShellHttp(makeShellSnapshot()));
        }
        return new Response("not found", { status: 404 });
      };

      const signer = {
        createProof: ({ method, url }: { readonly method: string; readonly url: string }) =>
          Effect.succeed(`proof:${method}:${url}`),
      };

      yield* TestClock.setTime(1_000_000);
      const paired = yield* pairDirect({
        host: "https://remote.example",
        pairingCode: "PAIR-1",
        dpopSigner: signer,
      }).pipe(Effect.provide(layerHttpClient(fakeFetch)));

      expect(paired.credential.type).toBe("dpop");
      if (paired.credential.type !== "dpop") throw new Error("Expected dpop credential");

      const authState = yield* makeDirectAuthState({
        type: "dpop",
        accessToken: paired.credential.accessToken,
        expiresAtEpochMs: paired.credential.expiresAtEpochMs,
        signer,
        onCredentialUpdated: (next) => {
          updatedTokens.push(next.accessToken);
        },
      });

      const shell = yield* fetchShellSnapshot({
        httpBaseUrl: paired.httpBaseUrl,
        authState,
      }).pipe(Effect.provide(layerHttpClient(fakeFetch)));

      expect("resumable" in shell).toBe(false);
      expect(updatedTokens).toEqual(["dpop-token-2"]);
    }),
  );

  it.effect("falls back to bare websocket-ticket path on 404 and reads thread transcript", () =>
    Effect.gen(function* () {
      const paths: Array<string> = [];
      const threadId = ThreadId.make("thread-transcript-1");

      const fakeFetch: typeof globalThis.fetch = async (input, init) => {
        const request = input instanceof Request ? input : new Request(input, init);
        const url = new URL(request.url);
        paths.push(url.pathname);
        if (url.pathname === "/api/auth/websocket-ticket/rpc") {
          return new Response("not found", { status: 404 });
        }
        if (url.pathname === "/api/auth/websocket-ticket") {
          return jsonResponse({
            ticket: "ticket-fallback",
            expiresAt: "2026-12-01T12:05:00.000Z",
          });
        }
        if (url.pathname === `/api/orchestration/threads/${threadId}/transcript`) {
          expect(request.headers.get("authorization")).toBe("Bearer tok-1");
          expect(request.headers.get(ORCHESTRATION_PROTOCOL_HEADER)).toBe(
            ORCHESTRATION_PROTOCOL_VERSION_TEXT,
          );
          return jsonResponse(
            encodeTranscript({
              threadId,
              title: "Saved Transcript",
              updatedAt: TEST_TIMESTAMP,
              items: [],
            }),
          );
        }
        return new Response("not found", { status: 404 });
      };

      const issued = yield* issueWebSocketTicket({
        httpBaseUrl: "http://127.0.0.1:3773",
        auth: { type: "bearer", token: "tok-1" },
        use: "rpc",
      }).pipe(Effect.provide(layerHttpClient(fakeFetch)));

      expect(Redacted.value(issued.ticket)).toBe("ticket-fallback");
      expect(paths).toEqual(["/api/auth/websocket-ticket/rpc", "/api/auth/websocket-ticket"]);

      const authState = yield* makeDirectAuthState({ type: "bearer", token: "tok-1" });
      const transcript = yield* fetchThreadTranscript({
        httpBaseUrl: "http://127.0.0.1:3773",
        authState,
        threadId,
      }).pipe(Effect.provide(layerHttpClient(fakeFetch)));

      expect(transcript.title).toBe("Saved Transcript");
    }),
  );

  it.effect("forwards compactItemBodies=1 on bounded snapshot and history page requests", () =>
    Effect.gen(function* () {
      const seenUrls: Array<string> = [];
      const threadId = ThreadId.make("thread-compact-http");
      const fakeFetch: typeof globalThis.fetch = async (input, init) => {
        const request = input instanceof Request ? input : new Request(input, init);
        const url = new URL(request.url);
        seenUrls.push(`${url.pathname}${url.search}`);
        if (url.pathname === `/api/orchestration/threads/${threadId}/bounded`) {
          return jsonResponse(
            encodeBoundedSnapshot({
              snapshotSequence: 3,
              projection: makeThreadProjection({ threadId }),
              historyCursor: null,
              hasMoreHistory: false,
              latestLocalTurnOrdinal: null,
            }),
          );
        }
        if (url.pathname === `/api/orchestration/threads/${threadId}/history`) {
          return jsonResponse(
            encodeHistoryPage({
              snapshotSequence: 3,
              items: [],
              nextCursor: null,
              hasMoreHistory: false,
            }),
          );
        }
        return new Response("not found", { status: 404 });
      };

      const authState = yield* makeDirectAuthState({ type: "bearer", token: "tok-1" });
      yield* fetchThreadBoundedSnapshot({
        httpBaseUrl: "http://127.0.0.1:3773",
        authState,
        threadId,
        query: { compactItemBodies: true },
      }).pipe(Effect.provide(layerHttpClient(fakeFetch)));
      yield* fetchThreadHistoryPage({
        httpBaseUrl: "http://127.0.0.1:3773",
        authState,
        threadId,
        query: { cursor: "cur-1", compactItemBodies: true },
      }).pipe(Effect.provide(layerHttpClient(fakeFetch)));

      expect(seenUrls).toEqual([
        `/api/orchestration/threads/${threadId}/bounded?compactItemBodies=1`,
        `/api/orchestration/threads/${threadId}/history?cursor=cur-1&compactItemBodies=1`,
      ]);
    }),
  );
});
