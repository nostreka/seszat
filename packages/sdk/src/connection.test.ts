import {
  EventId,
  MessageId,
  ORCHESTRATION_V2_WS_METHODS,
  OrchestrationV2ShellHttpSnapshot,
  OrchestrationV2ShellStreamItem,
  OrchestrationV2ThreadStreamItem,
  ProjectId,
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
import { applyShellStreamItem, initialShellStreamState } from "./projection.ts";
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
  TEST_TIMESTAMP,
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
  it("merges repository metadata without losing shell rows or skipping an earlier edit", () => {
    const project = {
      id: ProjectId.make("a"),
      title: "A",
      workspaceRoot: "/a",
      defaultModelSelection: null,
      scripts: [],
      createdAt: "2026-12-01T12:00:00.000Z",
      updatedAt: "2026-12-01T12:00:00.000Z",
    };
    const first = makeThreadShell({ id: ThreadId.make("first") });
    const second = makeThreadShell({ id: ThreadId.make("second") });
    const snapshot = makeShellSnapshot({
      snapshotSequence: 10,
      projects: [project, { ...project, id: ProjectId.make("b"), workspaceRoot: "/b" }],
      threads: [first, second],
    });
    const initial = applyShellStreamItem(initialShellStreamState, { kind: "snapshot", snapshot });
    const repositoryIdentity = {
      canonicalKey: "example.com/a",
      locator: {
        source: "git-remote" as const,
        remoteName: "origin",
        remoteUrl: "https://example.com/a",
      },
    };
    const metadata = {
      kind: "snapshot" as const,
      resolvedRepositoryIdentityRoots: ["/a"],
      snapshot: makeShellSnapshot({
        snapshotSequence: 12,
        projects: [{ ...project, title: "Stale", repositoryIdentity }],
      }),
    };
    expect(applyShellStreamItem(initialShellStreamState, metadata)).toBe(initialShellStreamState);
    const enriched = applyShellStreamItem(initial, metadata);
    expect(enriched.sequence).toBe(10);
    expect(enriched.snapshot?.projects).toEqual([
      { ...project, repositoryIdentity },
      snapshot.projects[1],
    ]);
    const edited = applyShellStreamItem(enriched, {
      kind: "thread.patched",
      sequence: 11,
      location: "active",
      threadId: first.id,
      patch: { title: "Edited" },
    });
    expect(edited.sequence).toBe(11);
    expect(edited.snapshot?.threads).toEqual([{ ...first, title: "Edited" }, second]);
  });

  it.effect("discards a broken delta batch and requests full updates after a second mismatch", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const threadId = ThreadId.make("stream-repair");
        const message = makeMessage({ id: "m", threadId, role: "assistant", text: "A" });
        const snapshot = (snapshotSequence: number, text: string, streaming = true) =>
          encodeThreadItem({
            kind: "snapshot",
            snapshotSequence,
            projection: makeThreadProjection({
              threadId,
              messages: [{ ...message, text, streaming }],
            }),
          });
        const delta = (sequence: number, offset: number, id = message.id) =>
          encodeThreadItem({
            kind: "text-delta",
            sequence,
            target: "message",
            id,
            offset,
            chunk: "B",
            occurredAt: TEST_TIMESTAMP,
          });
        const sync = encodeThreadItem({ kind: "synchronized" });
        const batches = [
          [
            snapshot(1, "A"),
            delta(4, 1),
            delta(4, 1),
            sync,
            delta(6, 3),
            snapshot(99, "stale"),
            sync,
          ],
          [snapshot(7, "ABC"), delta(8, 3, MessageId.make("missing")), sync],
          [snapshot(9, "ABCD", false), sync],
          [delta(11, 4), sync],
        ];
        const requests: unknown[] = [];
        const host = yield* createSyntheticWsHost((socket, req) => {
          if (req.tag === WS_METHODS.subscribeServerConfig) {
            socket.serverMessage(
              rpcChunkFrame(req.id, [encodeServerConfigEvent(makeServerConfigSnapshotEvent())]),
            );
          }
          if (req.tag !== ORCHESTRATION_V2_WS_METHODS.subscribeThread) return;
          requests.push(req.payload);
          socket.serverMessage(rpcChunkFrame(req.id, batches[requests.length - 1]!));
        });
        const connection = yield* makeDirectConnection({
          httpBaseUrl: "http://127.0.0.1:3773",
          auth: { type: "none" },
          verifyDescriptor: false,
        }).pipe(
          Effect.provide(layerHttpClient(async () => new Response(null, { status: 404 }))),
          Effect.provideService(Socket.WebSocketConstructor, host.constructor),
        );
        yield* connection.connect;
        const updates = yield* connection
          .subscribeThread(threadId, { acceptTextDeltas: true, acceptCompactTurnItems: true })
          .pipe(
            Stream.takeUntil(({ state }) => state.synchronized && state.sequence >= 9),
            Stream.runCollect,
          );
        const base = { threadId, requestCompletionMarker: true, acceptCompactTurnItems: true };
        expect(requests).toEqual([
          { ...base, acceptTextDeltas: true },
          { ...base, acceptBoundedSnapshot: true, acceptTextDeltas: true },
          { ...base, acceptBoundedSnapshot: true },
        ]);
        expect(updates.map(({ state }) => [state.sequence, state.synchronized])).toEqual([
          [1, false],
          [4, false],
          [4, false],
          [4, true],
          [4, false],
          [7, false],
          [7, false],
          [9, false],
          [9, true],
        ]);
        expect(updates[3]?.state.projection?.messages[0]?.text).toBe("AB");
        expect(updates.at(-1)?.state.projection?.messages[0]).toMatchObject({
          text: "ABCD",
          streaming: false,
        });
        const raw = yield* connection
          .subscribeThread(threadId, { afterSequence: 9, acceptTextDeltas: true })
          .pipe(Stream.take(2), Stream.runCollect);
        expect(raw.map(({ item }) => item.kind)).toEqual(["text-delta", "synchronized"]);
        expect(raw.at(-1)?.state).toMatchObject({
          projection: null,
          sequence: 11,
          synchronized: true,
        });
        expect(requests[3]).toMatchObject({ afterSequence: 9, acceptTextDeltas: true });
      }),
    ),
  );

  it.effect("forwards acceptCompactItemBodies and coalesces burst text deltas per chunk", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const threadId = ThreadId.make("stream-coalesce");
        const message = makeMessage({ id: "m-c", threadId, role: "assistant", text: "A" });
        const requests: Array<unknown> = [];
        const host = yield* createSyntheticWsHost((socket, req) => {
          if (req.tag === WS_METHODS.subscribeServerConfig) {
            socket.serverMessage(
              rpcChunkFrame(req.id, [encodeServerConfigEvent(makeServerConfigSnapshotEvent())]),
            );
            return;
          }
          if (req.tag === ORCHESTRATION_V2_WS_METHODS.subscribeThread) {
            requests.push(req.payload);
            socket.serverMessage(
              rpcChunkFrame(req.id, [
                encodeThreadItem({
                  kind: "snapshot",
                  snapshotSequence: 1,
                  projection: makeThreadProjection({
                    threadId,
                    messages: [{ ...message, text: "A", streaming: true }],
                  }),
                }),
                encodeThreadItem({
                  kind: "text-delta",
                  sequence: 2,
                  target: "message",
                  id: message.id,
                  offset: 1,
                  chunk: "B",
                  occurredAt: TEST_TIMESTAMP,
                }),
                encodeThreadItem({
                  kind: "text-delta",
                  sequence: 3,
                  target: "message",
                  id: message.id,
                  offset: 2,
                  chunk: "C",
                  occurredAt: TEST_TIMESTAMP,
                  done: true,
                }),
                encodeThreadItem({ kind: "synchronized" }),
              ]),
            );
          }
        });

        const connection = yield* makeDirectConnection({
          httpBaseUrl: "http://127.0.0.1:3773",
          auth: { type: "none" },
          verifyDescriptor: false,
        }).pipe(
          Effect.provide(layerHttpClient(async () => new Response(null, { status: 404 }))),
          Effect.provideService(Socket.WebSocketConstructor, host.constructor),
        );
        yield* connection.connect;
        const updates = yield* connection
          .subscribeThread(threadId, {
            acceptTextDeltas: true,
            acceptCompactItemBodies: true,
          })
          .pipe(
            Stream.takeUntil(({ state }) => state.synchronized),
            Stream.runCollect,
          );
        expect(requests).toEqual([
          {
            threadId,
            requestCompletionMarker: true,
            acceptTextDeltas: true,
            acceptCompactItemBodies: true,
          },
        ]);
        expect(updates.map(({ item }) => item.kind)).toEqual([
          "snapshot",
          "text-delta",
          "synchronized",
        ]);
        expect(updates.at(-1)?.state.projection?.messages[0]).toMatchObject({
          text: "ABC",
          streaming: false,
        });
      }),
    ),
  );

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

  it.effect(
    "fails waitUntilConnected with lastError when reconnect is disabled and allows a later retry",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          let fetchAttempts = 0;
          let failFetch = true;
          const host = yield* createSyntheticWsHost((socket, req) => {
            if (req.tag === WS_METHODS.subscribeServerConfig) {
              socket.serverMessage(
                rpcChunkFrame(req.id, [encodeServerConfigEvent(makeServerConfigSnapshotEvent())]),
              );
            }
          });

          const fakeFetch: typeof globalThis.fetch = async (input, init) => {
            const request = input instanceof Request ? input : new Request(input, init);
            const url = new URL(request.url);
            if (url.pathname === "/api/auth/websocket-ticket/rpc") {
              fetchAttempts += 1;
              if (failFetch) {
                throw new TypeError("connect ECONNREFUSED 127.0.0.1:3773");
              }
              return jsonResponse({
                ticket: `ticket-${fetchAttempts}`,
                expiresAt: "2026-12-01T12:05:00.000Z",
              });
            }
            return new Response("not found", { status: 404 });
          };

          const connection = yield* makeDirectConnection({
            httpBaseUrl: "http://127.0.0.1:3773",
            auth: { type: "bearer", token: "valid-token" },
            verifyDescriptor: false,
            reconnect: { enabled: false },
          }).pipe(
            Effect.provide(layerHttpClient(fakeFetch)),
            Effect.provideService(Socket.WebSocketConstructor, host.constructor),
          );

          yield* connection.connect;
          const error = yield* connection.waitUntilConnected().pipe(Effect.flip);
          const afterFailure = yield* SubscriptionRef.get(connection.state);
          expect(afterFailure.phase).toBe("disconnected");
          expect(afterFailure.lastError).toBe(error);
          expect(error.reason).toBe("network");
          expect(fetchAttempts).toBe(1);

          yield* TestClock.adjust("500 millis");
          expect(fetchAttempts).toBe(1);

          // A subsequent explicit connect() must clear the stale terminal error and succeed.
          failFetch = false;
          yield* connection.connect;
          yield* connection.waitUntilConnected();
          const afterRetry = yield* SubscriptionRef.get(connection.state);
          expect(afterRetry.phase).toBe("connected");
          expect(afterRetry.lastError).toBeNull();
          expect(fetchAttempts).toBe(2);

          yield* connection.close;
        }),
      ),
  );
});
