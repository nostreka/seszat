import {
  EventId,
  ORCHESTRATION_V2_WS_METHODS,
  OrchestrationV2ShellHttpSnapshot,
  OrchestrationV2ShellStreamItem,
  OrchestrationV2ThreadStreamItem,
  ThreadId,
  WS_METHODS,
} from "@seszat/contracts";
import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as Socket from "effect/socket/Socket";
import * as TestClock from "effect/testing/TestClock";

import { makeDirectConnection } from "./connection.ts";
import { layerHttpClient } from "./http.ts";
import { splitSocketFrame } from "./socketFrameParts.ts";
import {
  adjustTestClockOnceSleeping,
  createSyntheticWsHost,
  encodeServerConfigEvent,
  makeMessage,
  makeServerConfigSnapshotEvent,
  makeShellSnapshot,
  makeThreadProjection,
  makeThreadShell,
  rpcChunkFrame,
  rpcExitSuccessFrame,
  TEST_ENVIRONMENT_ID,
} from "./testkit.ts";

const encodeShellItem = Schema.encodeSync(OrchestrationV2ShellStreamItem);
const encodeShellHttp = Schema.encodeSync(OrchestrationV2ShellHttpSnapshot);
const encodeThreadItem = Schema.encodeSync(OrchestrationV2ThreadStreamItem);

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json" },
  });
}

describe("DirectConnection transport, reconnect, and resync", () => {
  it.effect(
    "reassembles split frames, reconnects with fresh wsTicket, and resyncs shell & thread",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const threadId = ThreadId.make("thread-resync-1");
          let ticketCount = 0;
          let shellSubCalls = 0;
          const threadAfterSequences: Array<number | undefined> = [];

          const host = yield* createSyntheticWsHost((socket, req) => {
            if (req.tag === WS_METHODS.subscribeServerConfig) {
              const frame = rpcChunkFrame(req.id, [
                encodeServerConfigEvent(makeServerConfigSnapshotEvent()),
              ]);
              for (const part of splitSocketFrame(frame, 128)) {
                socket.serverMessage(part);
              }
              return;
            }
            if (req.tag === WS_METHODS.serverProbe) {
              socket.serverMessage(rpcExitSuccessFrame(req.id, {}));
              return;
            }
            if (req.tag === ORCHESTRATION_V2_WS_METHODS.subscribeShell) {
              shellSubCalls += 1;
              const payload = req.payload as { readonly afterSequence?: number };
              if (shellSubCalls === 1) {
                socket.serverMessage(
                  rpcChunkFrame(req.id, [
                    encodeShellItem({
                      kind: "snapshot",
                      snapshot: makeShellSnapshot({
                        snapshotSequence: 5,
                        threads: [makeThreadShell({ id: threadId, title: "Initial" })],
                      }),
                    }),
                    encodeShellItem({ kind: "synchronized" }),
                  ]),
                );
              } else if (payload.afterSequence === 5) {
                socket.serverMessage(
                  rpcChunkFrame(req.id, [encodeShellItem({ kind: "snapshot-required" })]),
                );
              } else {
                socket.serverMessage(
                  rpcChunkFrame(req.id, [encodeShellItem({ kind: "synchronized" })]),
                );
              }
              return;
            }
            if (req.tag === ORCHESTRATION_V2_WS_METHODS.subscribeThread) {
              const payload = req.payload as { readonly afterSequence?: number };
              expect(req.payload).toMatchObject({ acceptLocationChanges: true });
              threadAfterSequences.push(payload.afterSequence);
              if (payload.afterSequence === undefined) {
                socket.serverMessage(
                  rpcChunkFrame(req.id, [
                    encodeThreadItem({
                      kind: "snapshot",
                      snapshotSequence: 10,
                      projection: makeThreadProjection({
                        threadId,
                        title: "Initial",
                        messages: [
                          makeMessage({ id: "m1", threadId, role: "user", text: "Hello" }),
                        ],
                      }),
                    }),
                    encodeThreadItem({ kind: "locations-changed", threadId }),
                    encodeThreadItem({ kind: "synchronized" }),
                  ]),
                );
              } else {
                socket.serverMessage(
                  rpcChunkFrame(req.id, [
                    encodeThreadItem({
                      kind: "event",
                      sequence: 11,
                      event: {
                        id: EventId.make("evt-msg-2"),
                        type: "message.updated",
                        threadId,
                        occurredAt: makeMessage({
                          id: "m2",
                          threadId,
                          role: "assistant",
                          text: "Hi!",
                        }).updatedAt,
                        payload: makeMessage({
                          id: "m2",
                          threadId,
                          role: "assistant",
                          text: "Hi!",
                        }),
                      },
                    }),
                    encodeThreadItem({ kind: "locations-changed", threadId }),
                    encodeThreadItem({ kind: "synchronized" }),
                  ]),
                );
              }
            }
          });

          const fakeFetch: typeof globalThis.fetch = async (input, init) => {
            const request = input instanceof Request ? input : new Request(input, init);
            const url = new URL(request.url);
            if (url.pathname === "/api/auth/websocket-ticket/rpc") {
              ticketCount += 1;
              return jsonResponse({
                ticket: `ticket-${ticketCount}`,
                expiresAt: "2026-12-01T12:05:00.000Z",
              });
            }
            if (url.pathname === "/api/orchestration/shell") {
              return jsonResponse(
                encodeShellHttp(
                  makeShellSnapshot({
                    snapshotSequence: 9,
                    threads: [makeThreadShell({ id: threadId, title: "Resynced via HTTP" })],
                  }),
                ),
              );
            }
            return new Response("not found", { status: 404 });
          };

          const connection = yield* makeDirectConnection({
            httpBaseUrl: "http://127.0.0.1:3773",
            auth: { type: "bearer", token: "secret-bearer" },
            expectedEnvironmentId: TEST_ENVIRONMENT_ID,
            verifyDescriptor: false,
            reconnect: { sessionLossDelayMs: 50, baseDelayMs: 50, maxDelayMs: 200 },
          }).pipe(
            Effect.provide(layerHttpClient(fakeFetch)),
            Effect.provideService(Socket.WebSocketConstructor, host.constructor),
          );

          const shellUpdates = yield* Queue.unbounded<string>();
          const threadUpdates = yield* Queue.unbounded<number>();
          const hints = yield* Queue.unbounded<string>();

          const shellFiber = yield* connection.subscribeShell({ httpSnapshotFallback: true }).pipe(
            Stream.runForEach((update) =>
              update.item.kind === "snapshot"
                ? Queue.offer(shellUpdates, update.state.snapshot?.threads[0]?.title ?? "")
                : Effect.void,
            ),
            Effect.forkScoped,
          );

          // Location hints must survive reconnect without advancing the replay cursor.
          const threadFiber = yield* connection
            .subscribeThread(threadId, { acceptLocationChanges: true })
            .pipe(
              Stream.runForEach((update) =>
                update.item.kind === "locations-changed"
                  ? Queue.offer(hints, update.item.threadId)
                  : update.state.projection !== null
                    ? Queue.offer(threadUpdates, update.state.projection.messages.length)
                    : Effect.void,
              ),
              Effect.forkScoped,
            );

          yield* connection.connect;
          yield* connection.waitUntilConnected();
          yield* connection.probe;

          expect(new URL(host.sockets[0]!.url).searchParams.get("wsTicket")).toBe("ticket-1");
          expect(yield* Queue.take(shellUpdates)).toBe("Initial");
          expect(yield* Queue.take(threadUpdates)).toBe(1);
          expect(yield* Queue.take(hints)).toBe(threadId);

          // Drop the first socket, wait for backoff state, then advance TestClock past reconnect delay.
          host.sockets[0]!.close(1006, "dropped");
          yield* SubscriptionRef.changes(connection.state).pipe(
            Stream.filter((s) => s.phase === "backoff"),
            Stream.runHead,
          );
          yield* adjustTestClockOnceSleeping(100);

          // Wait until the second socket connects and resyncs both streams.
          const resyncedTitle = yield* Queue.take(shellUpdates);
          expect(resyncedTitle).toBe("Resynced via HTTP");

          let messageCount = yield* Queue.take(threadUpdates);
          while (messageCount < 2) {
            messageCount = yield* Queue.take(threadUpdates);
          }
          expect(messageCount).toBe(2);
          expect(yield* Queue.take(hints)).toBe(threadId);
          expect(ticketCount).toBe(2);
          expect(new URL(host.sockets[1]!.url).searchParams.get("wsTicket")).toBe("ticket-2");
          expect(threadAfterSequences).toEqual([undefined, 10]);

          yield* Fiber.interrupt(shellFiber);
          yield* Fiber.interrupt(threadFiber);
          yield* connection.close;
        }),
      ),
  );

  it.effect("parks in blocked state without retrying on authentication failure", () =>
    Effect.scoped(
      Effect.gen(function* () {
        let ticketAttempts = 0;
        const host = yield* createSyntheticWsHost(() => {});

        const fakeFetch: typeof globalThis.fetch = async () => {
          ticketAttempts += 1;
          return jsonResponse(
            {
              _tag: "EnvironmentAuthInvalidError",
              code: "auth_invalid",
              reason: "invalid_credential",
              traceId: "trace-auth",
            },
            401,
          );
        };

        const connection = yield* makeDirectConnection({
          httpBaseUrl: "http://127.0.0.1:3773",
          auth: { type: "bearer", token: "bad-token" },
          verifyDescriptor: false,
          reconnect: { enabled: true, baseDelayMs: 50, maxDelayMs: 100 },
        }).pipe(
          Effect.provide(layerHttpClient(fakeFetch)),
          Effect.provideService(Socket.WebSocketConstructor, host.constructor),
        );

        yield* connection.connect;
        const error = yield* connection.waitUntilConnected().pipe(Effect.flip);
        expect(error.reason).toBe("authentication");

        yield* TestClock.adjust("500 millis");
        const current = yield* SubscriptionRef.get(connection.state);
        expect(current.phase).toBe("blocked");
        expect(ticketAttempts).toBe(1);
      }),
    ),
  );
});
