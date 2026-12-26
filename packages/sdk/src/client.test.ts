import {
  CommandId,
  ConversationLocationsResult,
  EventId,
  MessageId,
  ORCHESTRATION_V2_WS_METHODS,
  OrchestrationV2ArchivedShellSnapshot,
  OrchestrationV2Command,
  OrchestrationV2OlderSettledThreadsPage,
  OrchestrationV2SearchThreadsResult,
  OrchestrationV2ShellHttpSnapshot,
  OrchestrationV2GetMessageContextResult,
  OrchestrationV2ThreadLaunchResult,
  OrchestrationV2ThreadStreamItem,
  ProjectId,
  RunId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
  WS_METHODS,
} from "@seszat/contracts";
import { describe, expect, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Socket from "effect/socket/Socket";

import { createSeszatClient, makeSeszatEffectClient } from "./client.ts";
import { layerHttpClient } from "./http.ts";
import {
  adjustTestClockOnceSleeping,
  createSyntheticWsHost,
  encodeServerConfigEvent,
  type FakeWebSocket,
  makeMessage,
  makeRun,
  makeServerConfigSnapshotEvent,
  makeShellSnapshot,
  makeThreadProjection,
  makeThreadShell,
  rpcChunkFrame,
  rpcExitSuccessFrame,
  TEST_SERVER_CONFIG,
  TEST_TIMESTAMP,
} from "./testkit.ts";

const encodeShellHttp = Schema.encodeSync(OrchestrationV2ShellHttpSnapshot);
const encodeArchivedShell = Schema.encodeSync(OrchestrationV2ArchivedShellSnapshot);
const encodeOlderSettled = Schema.encodeSync(OrchestrationV2OlderSettledThreadsPage);
const encodeLaunch = Schema.encodeSync(OrchestrationV2ThreadLaunchResult);
const encodeContext = Schema.encodeSync(OrchestrationV2GetMessageContextResult);
const encodeThreadItem = Schema.encodeSync(OrchestrationV2ThreadStreamItem);
const encodeSearchResult = Schema.encodeSync(OrchestrationV2SearchThreadsResult);
const encodeLocations = Schema.encodeSync(ConversationLocationsResult);
const decodeCommand = Schema.decodeUnknownSync(OrchestrationV2Command);

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json" },
  });
}

describe("Seszat SDK high-level client", () => {
  it.effect(
    "creates & continues projectless threads, retries lost send ack, waits, and controls runs",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const dispatchedCommands: Array<OrchestrationV2Command> = [];
          let launch: unknown;
          let dropFirstSendAck = true;
          let sequence = 1;
          let threadSubRequestId: string | number | null = null;
          const threadSnapshotAcked = yield* Deferred.make<{
            socket: FakeWebSocket;
            requestId: string | number;
          }>();

          const projectlessId = ThreadId.make("thread-projectless");
          const activeRunId = RunId.make("run-1");
          const firstMsgId = MessageId.make("msg-1");
          const secondMsgId = MessageId.make("msg-2");

          const host = yield* createSyntheticWsHost(
            (socket, req) => {
              if (req.tag === WS_METHODS.subscribeServerConfig) {
                socket.serverMessage(
                  rpcChunkFrame(req.id, [
                    encodeServerConfigEvent(
                      makeServerConfigSnapshotEvent({
                        ...TEST_SERVER_CONFIG,
                        providers: TEST_SERVER_CONFIG.providers.map((provider) => ({
                          ...provider,
                          installed: false,
                          status: "warning",
                          auth: { status: "unknown" },
                          models: [],
                        })),
                      }),
                    ),
                    encodeServerConfigEvent({
                      version: 1,
                      type: "providerStatuses",
                      payload: { providers: TEST_SERVER_CONFIG.providers },
                    }),
                  ]),
                );
                return;
              }
              if (req.tag === ORCHESTRATION_V2_WS_METHODS.launchThread) {
                launch = req.payload;
                socket.serverMessage(
                  rpcExitSuccessFrame(
                    req.id,
                    encodeLaunch({
                      threadId: projectlessId,
                      resumed: false,
                      sequence: ++sequence,
                      projection: makeThreadProjection({ threadId: projectlessId }),
                    }),
                  ),
                );
                return;
              }
              if (req.tag === ORCHESTRATION_V2_WS_METHODS.dispatchCommand) {
                const command = decodeCommand(req.payload);
                dispatchedCommands.push(command);
                if (
                  command.type === "message.dispatch" &&
                  command.messageId === secondMsgId &&
                  dropFirstSendAck
                ) {
                  dropFirstSendAck = false;
                  socket.close(1006, "lost-ack");
                  return;
                }
                sequence += 1;
                socket.serverMessage(rpcExitSuccessFrame(req.id, { sequence }));
                return;
              }
              if (req.tag === ORCHESTRATION_V2_WS_METHODS.subscribeThread) {
                const { threadId } = req.payload as { readonly threadId: ThreadId };
                threadSubRequestId = req.id;
                const projection = makeThreadProjection({
                  threadId,
                  title: "Projectless Chat",
                  messages: [
                    makeMessage({
                      id: firstMsgId,
                      threadId,
                      role: "user",
                      text: "Start",
                      runId: activeRunId,
                    }),
                  ],
                  runs: [
                    makeRun({
                      id: activeRunId,
                      threadId,
                      userMessageId: firstMsgId,
                      status: "running",
                    }),
                  ],
                });
                socket.serverMessage(
                  rpcChunkFrame(req.id, [
                    encodeThreadItem({ kind: "snapshot", snapshotSequence: 10, projection }),
                    encodeThreadItem({ kind: "synchronized" }),
                  ]),
                );
                return;
              }
              if (req.tag === WS_METHODS.conversationLocationsRead) {
                socket.serverMessage(
                  rpcExitSuccessFrame(
                    req.id,
                    encodeLocations({
                      threadId: projectlessId,
                      attachments: [],
                      desiredRevision: null,
                      appliedRevision: null,
                      operations: [],
                    }),
                  ),
                );
              }
            },
            {
              onAck: (socket, requestId) => {
                if (threadSubRequestId !== null && requestId === threadSubRequestId) {
                  Deferred.doneUnsafe(threadSnapshotAcked, Exit.succeed({ socket, requestId }));
                }
              },
            },
          );

          const fakeFetch: typeof globalThis.fetch = async () =>
            new Response("not found", { status: 404 });
          let idCounter = 0;

          const client = yield* makeSeszatEffectClient({
            httpBaseUrl: "http://127.0.0.1:3773",
            auth: { type: "bearer", token: "local-token" },
            directWebSocketHeaders: true,
            verifyDescriptor: false,
            reconnect: { sessionLossDelayMs: 25, baseDelayMs: 25, maxDelayMs: 100 },
            generateId: () => `gen-${++idCounter}`,
          }).pipe(
            Effect.provide(layerHttpClient(fakeFetch)),
            Effect.provideService(Socket.WebSocketConstructor, host.constructor),
            Effect.provideService(
              SecureRandom.SecureRandom,
              SecureRandom.make((size) => new Uint8Array(size).fill(1)),
            ),
          );

          yield* client.connect;
          expect(yield* client.previewManagedStorage()).toBeNull();

          // 1. Create a projectless thread with an initial message (asking the host for its default model).
          const created = yield* client.threads.create({
            threadId: projectlessId,
            title: "Projectless Chat",
            initialMessage: { text: "Start", messageId: firstMsgId },
          });
          // The host chooses on launch, independently of status updates reaching this client.
          yield* client.subscribeConfig().pipe(
            Stream.filter(
              (event) =>
                event.type === "providerStatuses" ||
                (event.type === "snapshot" && event.config.providers[0]?.status === "ready"),
            ),
            Stream.runHead,
          );
          expect((yield* client.getConfig).providers[0]?.status).toBe("ready");
          expect(created.threadId).toBe(projectlessId);
          expect(created.messageId).toBe(firstMsgId);
          expect(launch).toMatchObject({
            projectId: null,
            creationSource: "sdk",
            workspaceStrategy: { type: "root" },
            modelSelection: { complexity: "standard" },
            initialMessage: { messageId: firstMsgId, text: "Start" },
          });
          expect(dispatchedCommands).toEqual([]);

          // 2. Continue the projectless thread; simulate lost socket ack and verify idempotent retry with same commandId.
          const sendFiber = yield* client.threads
            .send(projectlessId, {
              text: "Follow up",
              messageId: secondMsgId,
              commandId: CommandId.make("cmd-followup"),
              delivery: "auto",
            })
            .pipe(Effect.forkChild);

          yield* SubscriptionRef.changes(client.state).pipe(
            Stream.filter((s) => s.phase === "backoff"),
            Stream.runHead,
          );
          yield* adjustTestClockOnceSleeping(50);
          const sent = yield* Fiber.join(sendFiber);
          expect(sent.commandId).toBe(CommandId.make("cmd-followup"));
          const followUpDispatches = dispatchedCommands.filter(
            (cmd) =>
              cmd.type === "message.dispatch" && cmd.commandId === CommandId.make("cmd-followup"),
          );
          expect(followUpDispatches).toHaveLength(2);

          // 3. Wait for run completion over live thread subscription.
          const waitFiber = yield* client.threads
            .wait(projectlessId, { runId: activeRunId, timeoutMs: 5_000 })
            .pipe(Effect.forkChild);

          const sub = yield* Deferred.await(threadSnapshotAcked);
          const replyMsg = makeMessage({
            id: "msg-reply",
            threadId: projectlessId,
            role: "assistant",
            text: "Done!",
            runId: activeRunId,
          });
          sub.socket.serverMessage(
            rpcChunkFrame(sub.requestId, [
              encodeThreadItem({
                kind: "event",
                sequence: 11,
                event: {
                  id: EventId.make("evt-reply"),
                  type: "message.updated",
                  threadId: projectlessId,
                  occurredAt: TEST_TIMESTAMP,
                  payload: replyMsg,
                },
              }),
              encodeThreadItem({
                kind: "event",
                sequence: 12,
                event: {
                  id: EventId.make("evt-run-done"),
                  type: "run.updated",
                  threadId: projectlessId,
                  occurredAt: TEST_TIMESTAMP,
                  payload: makeRun({
                    id: activeRunId,
                    threadId: projectlessId,
                    userMessageId: firstMsgId,
                    status: "completed",
                  }),
                },
              }),
            ]),
          );

          const waited = yield* Fiber.join(waitFiber);
          expect(waited.status).toBe("completed");
          expect(waited.latestAssistantMessage?.text).toBe("Done!");

          // A reaction uses its own RPC command even when an approval is pending.
          yield* client.threads.react(projectlessId, TurnItemId.make("reply"), "👍");
          expect(dispatchedCommands.at(-1)).toMatchObject({
            type: "thread.message.react",
            threadId: projectlessId,
            itemId: "reply",
            reaction: "👍",
          });
          // 4. Thread control + conversation locations without a project.
          yield* client.threads.respondToRequest(projectlessId, {
            requestId: RuntimeRequestId.make("req-1"),
            answers: { card: "This one" },
            freshContext: true,
          });
          // A message answer must carry the caller's session boundary across the SDK.
          expect(dispatchedCommands.at(-1)).toMatchObject({
            type: "runtime-request.respond",
            freshContext: true,
          });
          yield* client.threads.stop(projectlessId, { reason: "user requested" });
          yield* client.threads.archive(projectlessId);
          const locations = yield* client.locations.read(projectlessId);
          expect(locations.attachments).toEqual([]);
          expect(dispatchedCommands.map((cmd) => cmd.type)).toContain("thread.stop");
          expect(dispatchedCommands.map((cmd) => cmd.type)).toContain("thread.archive");
        }),
      ),
  );

  it.effect(
    "discovers threads independently of project, searches, and reads surrounding message context",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const projectId = ProjectId.make("proj-1");
          const activeNoProjectId = ThreadId.make("thread-free-1");
          const activeWithProjectId = ThreadId.make("thread-proj-1");
          const archivedId = ThreadId.make("thread-arch-1");
          const olderSettledId = ThreadId.make("thread-old-1");

          const archivedProjection = makeThreadProjection({
            threadId: archivedId,
            title: "Decision history",
            messages: [
              makeMessage({
                id: "m-1",
                threadId: archivedId,
                role: "user",
                text: "Opening question",
              }),
              makeMessage({
                id: "m-2",
                threadId: archivedId,
                role: "assistant",
                text: "Initial plan",
              }),
              makeMessage({
                id: "m-3",
                threadId: archivedId,
                role: "user",
                text: "Let us switch the transport to MPL 2.0",
              }),
              makeMessage({
                id: "m-4",
                threadId: archivedId,
                role: "assistant",
                text: "Confirmed: MPL 2.0 selected.",
              }),
              makeMessage({ id: "m-5", threadId: archivedId, role: "user", text: "Closing note" }),
            ],
          });

          const host = yield* createSyntheticWsHost((socket, req) => {
            if (req.tag === WS_METHODS.subscribeServerConfig) {
              socket.serverMessage(
                rpcChunkFrame(req.id, [encodeServerConfigEvent(makeServerConfigSnapshotEvent())]),
              );
              return;
            }
            if (req.tag === ORCHESTRATION_V2_WS_METHODS.getArchivedShellSnapshot) {
              socket.serverMessage(
                rpcExitSuccessFrame(
                  req.id,
                  encodeArchivedShell({
                    schemaVersion: 1,
                    snapshotSequence: 20,
                    projects: [],
                    threads: [
                      makeThreadShell({
                        id: archivedId,
                        projectId: null,
                        title: "Decision history",
                        archivedAt: TEST_TIMESTAMP,
                        updatedAt: DateTime.makeUnsafe("2026-11-15T10:00:00.000Z"),
                      }),
                    ],
                  }),
                ),
              );
              return;
            }
            if (req.tag === ORCHESTRATION_V2_WS_METHODS.getOlderSettledThreads) {
              socket.serverMessage(
                rpcExitSuccessFrame(
                  req.id,
                  encodeOlderSettled({
                    snapshotSequence: 20,
                    threads: [
                      makeThreadShell({
                        id: olderSettledId,
                        projectId: null,
                        title: "Older settled",
                        settledOverride: "settled",
                        settledAt: DateTime.makeUnsafe("2026-10-01T10:00:00.000Z"),
                        updatedAt: DateTime.makeUnsafe("2026-10-01T10:00:00.000Z"),
                      }),
                    ],
                    counts: [],
                  }),
                ),
              );
              return;
            }
            if (req.tag === ORCHESTRATION_V2_WS_METHODS.searchThreads) {
              socket.serverMessage(
                rpcExitSuccessFrame(
                  req.id,
                  encodeSearchResult({
                    matches: [
                      {
                        threadId: archivedId,
                        projectId: null,
                        source: "assistant",
                        snippet: "Confirmed: MPL 2.0 selected.",
                        messageCreatedAt: "2026-11-15T10:00:00.000Z",
                        createdAt: "2026-11-15T10:00:00.000Z",
                        messageId: MessageId.make("m-4"),
                        quality: 1,
                        hits: 1,
                      },
                    ],
                  }),
                ),
              );
              return;
            }
            if (req.tag === ORCHESTRATION_V2_WS_METHODS.getMessageContext) {
              const { messageId } = req.payload as { messageId: MessageId };
              if (messageId !== "m-4") {
                socket.serverMessage(rpcExitSuccessFrame(req.id, null));
                return;
              }
              expect(req.payload).toEqual({ threadId: archivedId, messageId, before: 1, after: 1 });
              socket.serverMessage(
                rpcExitSuccessFrame(
                  req.id,
                  encodeContext({
                    thread: archivedProjection.thread,
                    messageId,
                    targetIndex: 3,
                    totalMessages: 5,
                    messages: archivedProjection.messages.slice(2).map((message) => ({
                      ...message,
                      role: message.role === "user" ? "user" : "assistant",
                      messageId: message.id,
                      turnItemId: null,
                    })),
                  }),
                ),
              );
            }
          });

          const fakeFetch: typeof globalThis.fetch = async (input, init) => {
            const request = input instanceof Request ? input : new Request(input, init);
            const url = new URL(request.url);
            if (url.pathname === "/api/orchestration/shell") {
              return jsonResponse(
                encodeShellHttp(
                  makeShellSnapshot({
                    snapshotSequence: 20,
                    threads: [
                      makeThreadShell({
                        id: activeNoProjectId,
                        projectId: null,
                        title: "Projectless Active",
                        updatedAt: DateTime.makeUnsafe("2026-12-02T10:00:00.000Z"),
                      }),
                      makeThreadShell({
                        id: activeWithProjectId,
                        projectId,
                        title: "Project Active",
                        updatedAt: DateTime.makeUnsafe("2026-12-01T10:00:00.000Z"),
                      }),
                    ],
                    olderSettled: {
                      before: "2026-11-01T00:00:00.000Z",
                      asOfSequence: 20,
                      counts: [],
                    },
                  }),
                ),
              );
            }
            return new Response("not found", { status: 404 });
          };

          const client = yield* makeSeszatEffectClient({
            httpBaseUrl: "http://127.0.0.1:3773",
            auth: { type: "none" },
            verifyDescriptor: false,
          }).pipe(
            Effect.provide(layerHttpClient(fakeFetch)),
            Effect.provideService(Socket.WebSocketConstructor, host.constructor),
            Effect.provideService(
              SecureRandom.SecureRandom,
              SecureRandom.make((size) => new Uint8Array(size).fill(2)),
            ),
          );

          yield* client.connect;

          // Project-independent discovery across active, archived, and older settled threads.
          const allThreads = yield* client.threads.list({
            includeArchived: true,
            includeOlderSettled: true,
          });
          expect(allThreads.map((t) => t.id)).toEqual([
            activeNoProjectId,
            activeWithProjectId,
            archivedId,
            olderSettledId,
          ]);

          const projectlessOnly = yield* client.threads.list({
            projectId: null,
            includeArchived: true,
          });
          expect(projectlessOnly.map((t) => t.id)).toEqual([activeNoProjectId, archivedId]);

          // Search -> read message context around hit messageId.
          const search = yield* client.threads.search({ query: "MPL 2.0" });
          expect(search.matches).toHaveLength(1);
          const hit = search.matches[0]!;
          expect(hit.messageId).toBe(MessageId.make("m-4"));

          const context = yield* client.threads.readMessageContext({
            threadId: hit.threadId,
            messageId: hit.messageId,
            before: 1,
            after: 1,
          });
          expect(context.target.messageId).toBe(MessageId.make("m-4"));
          expect(context.before.map((m) => m.messageId)).toEqual([MessageId.make("m-3")]);
          expect(context.after.map((m) => m.messageId)).toEqual([MessageId.make("m-5")]);
          expect(context.messages).toHaveLength(3);
          expect(context.totalMessages).toBe(5);
          expect(context.targetIndex).toBe(3);

          // Missing message fails with SeszatMessageNotFoundError.
          const missing = yield* client.threads
            .readMessageContext({
              threadId: hit.threadId,
              messageId: MessageId.make("nonexistent"),
            })
            .pipe(Effect.flip);
          expect(missing._tag).toBe("SeszatMessageNotFoundError");
        }),
      ),
  );

  it.effect("times out cleanly when waiting for an unfinished run", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const threadId = ThreadId.make("thread-timeout");
        const runId = RunId.make("run-slow");
        const msgId = MessageId.make("msg-slow");
        const subscribed = yield* Deferred.make<void>();

        const host = yield* createSyntheticWsHost((socket, req) => {
          if (req.tag === WS_METHODS.subscribeServerConfig) {
            socket.serverMessage(
              rpcChunkFrame(req.id, [encodeServerConfigEvent(makeServerConfigSnapshotEvent())]),
            );
            return;
          }
          if (req.tag === ORCHESTRATION_V2_WS_METHODS.subscribeThread) {
            Deferred.doneUnsafe(subscribed, Exit.void);
            socket.serverMessage(
              rpcChunkFrame(req.id, [
                encodeThreadItem({
                  kind: "snapshot",
                  snapshotSequence: 1,
                  projection: makeThreadProjection({
                    threadId,
                    runs: [
                      makeRun({ id: runId, threadId, userMessageId: msgId, status: "running" }),
                    ],
                  }),
                }),
                encodeThreadItem({ kind: "synchronized" }),
              ]),
            );
          }
        });

        const client = yield* makeSeszatEffectClient({
          httpBaseUrl: "http://127.0.0.1:3773",
          auth: { type: "none" },
          verifyDescriptor: false,
        }).pipe(
          Effect.provide(layerHttpClient(async () => new Response("not found", { status: 404 }))),
          Effect.provideService(Socket.WebSocketConstructor, host.constructor),
          Effect.provideService(
            SecureRandom.SecureRandom,
            SecureRandom.make((size) => new Uint8Array(size).fill(3)),
          ),
        );

        yield* client.connect;

        const waitFiber = yield* client.threads
          .wait(threadId, { runId, timeoutMs: 200 })
          .pipe(Effect.flip, Effect.forkChild);

        yield* Deferred.await(subscribed);
        yield* adjustTestClockOnceSleeping(250);
        const timeoutError = yield* Fiber.join(waitFiber);
        expect(timeoutError._tag).toBe("SeszatWaitTimeoutError");
      }),
    ),
  );

  it.live(
    "supports ergonomic Promise + AsyncIterable facade with text-delta projection streaming",
    () =>
      Effect.gen(function* () {
        const threadId = ThreadId.make("thread-promise");
        const msgId = MessageId.make("msg-stream");

        const host = yield* createSyntheticWsHost((socket, req) => {
          if (req.tag === WS_METHODS.subscribeServerConfig) {
            socket.serverMessage(
              rpcChunkFrame(req.id, [encodeServerConfigEvent(makeServerConfigSnapshotEvent())]),
            );
            return;
          }
          if (req.tag === ORCHESTRATION_V2_WS_METHODS.subscribeThread) {
            const initialMsg = {
              ...makeMessage({
                id: msgId,
                threadId,
                role: "assistant",
                text: "Hel",
              }),
              streaming: true,
            };
            socket.serverMessage(
              rpcChunkFrame(req.id, [
                encodeThreadItem({
                  kind: "snapshot",
                  snapshotSequence: 1,
                  projection: makeThreadProjection({ threadId, messages: [initialMsg] }),
                }),
                encodeThreadItem({
                  kind: "text-delta",
                  sequence: 2,
                  target: "message",
                  id: msgId,
                  offset: 3,
                  chunk: "lo world",
                  occurredAt: TEST_TIMESTAMP,
                  done: true,
                }),
                encodeThreadItem({ kind: "synchronized" }),
              ]),
            );
          }
        });

        const texts = yield* Effect.promise(async () => {
          const client = createSeszatClient({
            url: "http://127.0.0.1:3773",
            auth: { type: "none" },
            verifyDescriptor: false,
            fetch: async () => new Response("not found", { status: 404 }),
            webSocketConstructor: host.constructor,
          });

          const collected: Array<string> = [];
          try {
            await client.connect();
            for await (const update of client.threads.subscribe(threadId)) {
              const text = update.state.projection?.messages[0]?.text;
              if (text !== undefined) {
                collected.push(text);
              }
              if (update.state.synchronized) {
                break;
              }
            }
          } finally {
            await client.close();
          }
          return collected;
        });

        expect(texts).toContain("Hel");
        expect(texts[texts.length - 1]).toBe("Hello world");
      }),
  );

  it.effect(
    "passes server-side shell filters in listThreads and bounded/delta flags in waitForThread",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const threadId = ThreadId.make("thread-wait-bounded");
          const runId = RunId.make("run-wait-bounded");
          const userMsgId = MessageId.make("msg-user-bounded");
          const replyMsgId = MessageId.make("msg-reply-bounded");
          const shellQueries: Array<string> = [];
          const subscribePayloads: Array<unknown> = [];

          const host = yield* createSyntheticWsHost((socket, req) => {
            if (req.tag === WS_METHODS.subscribeServerConfig) {
              socket.serverMessage(
                rpcChunkFrame(req.id, [encodeServerConfigEvent(makeServerConfigSnapshotEvent())]),
              );
              return;
            }
            if (req.tag === ORCHESTRATION_V2_WS_METHODS.subscribeThread) {
              subscribePayloads.push(req.payload);
              const runningRun = makeRun({
                id: runId,
                threadId,
                userMessageId: userMsgId,
                status: "running",
              });
              const streamingReply = {
                ...makeMessage({
                  id: replyMsgId,
                  threadId,
                  runId,
                  role: "assistant",
                  text: "Par",
                }),
                streaming: true,
              };
              socket.serverMessage(
                rpcChunkFrame(req.id, [
                  encodeThreadItem({
                    kind: "snapshot",
                    snapshotSequence: 1,
                    projection: makeThreadProjection({
                      threadId,
                      runs: [runningRun],
                      messages: [streamingReply],
                    }),
                  }),
                  encodeThreadItem({
                    kind: "text-delta",
                    sequence: 2,
                    target: "message",
                    id: replyMsgId,
                    offset: 3,
                    chunk: "tial -> final",
                    occurredAt: TEST_TIMESTAMP,
                    done: true,
                  }),
                  encodeThreadItem({
                    kind: "event",
                    sequence: 3,
                    event: {
                      id: EventId.make("evt-run-done-bounded"),
                      type: "run.updated",
                      threadId,
                      occurredAt: TEST_TIMESTAMP,
                      payload: { ...runningRun, status: "completed" },
                    },
                  }),
                  encodeThreadItem({ kind: "synchronized" }),
                ]),
              );
            }
          });

          const fakeFetch: typeof globalThis.fetch = async (input, init) => {
            const request = input instanceof Request ? input : new Request(input, init);
            const url = new URL(request.url);
            if (url.pathname === "/api/orchestration/shell") {
              shellQueries.push(url.search);
              return jsonResponse(
                encodeShellHttp(makeShellSnapshot({ snapshotSequence: 1, threads: [] })),
              );
            }
            return new Response("not found", { status: 404 });
          };

          const client = yield* makeSeszatEffectClient({
            httpBaseUrl: "http://127.0.0.1:3773",
            auth: { type: "none" },
            verifyDescriptor: false,
          }).pipe(
            Effect.provide(layerHttpClient(fakeFetch)),
            Effect.provideService(Socket.WebSocketConstructor, host.constructor),
            Effect.provideService(
              SecureRandom.SecureRandom,
              SecureRandom.make((size) => new Uint8Array(size).fill(3)),
            ),
          );

          yield* client.connect;

          yield* client.threads.list();
          yield* client.threads.list({ includeSubagents: true, includeOlderSettled: true });

          const defaultParams = new URLSearchParams(shellQueries[0]);
          expect(defaultParams.get("omitIdleSubagents")).toBe("1");
          expect(defaultParams.get("omitOlderSettled")).toBe("1");

          const fullParams = new URLSearchParams(shellQueries[1]);
          expect(fullParams.get("omitIdleSubagents")).toBeNull();
          expect(fullParams.get("omitOlderSettled")).toBeNull();

          const waited = yield* client.threads.wait(threadId, { runId, timeoutMs: 5_000 });
          expect(waited.status).toBe("completed");
          expect(waited.latestAssistantMessage?.text).toBe("Partial -> final");
          expect(subscribePayloads).toHaveLength(1);
          expect(subscribePayloads[0]).toMatchObject({
            threadId,
            acceptBoundedSnapshot: true,
            acceptDeferredWork: true,
            acceptCompactTurnItems: true,
            acceptDedupedBodies: true,
            acceptTextDeltas: true,
            acceptPrunedOffWindowMessages: true,
          });
        }),
      ),
  );

  // Catches threads.create dropping generateTitle so SDK-created threads never trigger title generation.
  it.effect("forwards generateTitle when creating a thread", () =>
    Effect.scoped(
      Effect.gen(function* () {
        const launches: Array<Record<string, unknown>> = [];
        const host = yield* createSyntheticWsHost((socket, req) => {
          if (req.tag === WS_METHODS.subscribeServerConfig) {
            socket.serverMessage(
              rpcChunkFrame(req.id, [
                encodeServerConfigEvent(makeServerConfigSnapshotEvent(TEST_SERVER_CONFIG)),
              ]),
            );
            return;
          }
          if (req.tag === ORCHESTRATION_V2_WS_METHODS.launchThread) {
            const payload = req.payload as Record<string, unknown>;
            launches.push(payload);
            const threadId = payload.threadId as ThreadId;
            socket.serverMessage(
              rpcExitSuccessFrame(
                req.id,
                encodeLaunch({
                  threadId,
                  resumed: false,
                  sequence: launches.length,
                  projection: makeThreadProjection({ threadId }),
                }),
              ),
            );
          }
        });

        const client = yield* makeSeszatEffectClient({
          httpBaseUrl: "http://127.0.0.1:3773",
          auth: { type: "none" },
          verifyDescriptor: false,
        }).pipe(
          Effect.provide(layerHttpClient(async () => new Response("not found", { status: 404 }))),
          Effect.provideService(Socket.WebSocketConstructor, host.constructor),
          Effect.provideService(
            SecureRandom.SecureRandom,
            SecureRandom.make((size) => new Uint8Array(size).fill(4)),
          ),
        );

        yield* client.connect;

        yield* client.threads.create({
          title: "Seed from prompt",
          generateTitle: true,
          initialMessage: { text: "Seed from prompt" },
        });
        yield* client.threads.create({
          title: "Fixed title",
          initialMessage: { text: "Hello" },
        });

        expect(launches).toHaveLength(2);
        expect(launches[0]?.generateTitle).toBe(true);
        expect(launches[1]?.generateTitle).toBeUndefined();
      }),
    ),
  );

  it.live("rejects client.connect() with lastError when reconnect is disabled", () =>
    Effect.promise(async () => {
      const client = createSeszatClient({
        url: "http://127.0.0.1:3773",
        auth: { type: "none" },
        verifyDescriptor: true,
        reconnect: { enabled: false },
        fetch: async () => {
          throw new TypeError("connect ECONNREFUSED 127.0.0.1:3773");
        },
      });
      try {
        let caught: unknown;
        try {
          await client.connect();
        } catch (error) {
          caught = error;
        }
        const state = await client.getState();
        expect(state.phase).toBe("disconnected");
        expect(state.lastError).not.toBeNull();
        expect(caught).toBe(state.lastError);
      } finally {
        await client.close();
      }
    }),
  );
});
