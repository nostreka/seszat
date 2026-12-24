import { assert, it } from "@effect/vitest";
import {
  type McpStartupReason,
  ProviderInstanceId,
  ProviderThreadId,
  ThreadId,
} from "@seszat/contracts";
import * as Effect from "effect/Effect";

import * as McpProviderSessions from "@seszat/provider-core/server/McpProviderSessions";

const threadId = ThreadId.make("thread");
const instanceId = ProviderInstanceId.make("agent");
const codex = (detail: string) =>
  `MCP client for \`x\` failed to start: MCP startup failed: ${detail}`;
const handshake = (detail: string) => codex(`handshaking with MCP server failed: ${detail}`);

// Codex 0.180.0 and Claude Code 2.1.358 sent these for synthetic servers. Several repeat a secret.
const reported: ReadonlyArray<readonly [string, McpStartupReason | undefined]> = [
  [codex("No such file or directory (os error 2)"), { code: "not-found" }],
  [
    codex("Environment variable EXAMPLE_TOKEN for MCP server 'x' is not set"),
    { code: "variable-not-set", value: "EXAMPLE_TOKEN" },
  ],
  [
    handshake(
      "Client error: unexpected server response: HTTP 500: password=hunter2 failed, when send",
    ),
    { code: "http-status", value: "500" },
  ],
  [
    handshake("error sending request for url (http://me:hunter2@127.0.0.1/x?token=hunter2)"),
    { code: "unreachable" },
  ],
  [
    handshake("JSON-RPC error: -32000: Bad API key hunter2"),
    { code: "server-error", value: "-32000" },
  ],
  [handshake("connection closed: initialize response"), { code: "connection-closed" }],
  [
    "MCP client for `x` timed out after 5 seconds. Add or adjust `startup_timeout_sec`",
    { code: "timeout", value: "5" },
  ],
  ['MCP server "x" connection timed out after 6000ms', { code: "timeout", value: "6" }],
  ["ENOENT: no such file or directory, posix_spawn 'hunter2'", { code: "not-found" }],
  [
    "TypeError dialing http://127.0.0.1/x?token=REDACTED (ECONNREFUSED)",
    { code: "connection-refused" },
  ],
  [
    "SdkHttpError dialing http://127.0.0.1/x?key=REDACTED (CLIENT_HTTP_NOT_IMPLEMENTED)",
    { code: "unreachable" },
  ],
  ["Your plan has ended. Password hunter2 is wrong", undefined],
];
const server = { instanceId, name: "x", definedBy: "agent", projectId: null } as const;

it.effect("sends clients a recognized cause and keeps the whole message for the owner's read", () =>
  Effect.gen(function* () {
    const sessions = yield* McpProviderSessions.McpProviderSessions;
    for (const [error, reason] of reported) {
      yield* sessions.reportStartup(threadId, instanceId, "x", { canDisable: true, error });
      const failures = yield* sessions.startupFailures;
      // An unrecognized message has no reason at all: null would claim that the agent gave none.
      assert.deepEqual(failures, [
        { ...server, canDisable: true, hasMessage: true, ...(reason && { reason }) },
      ]);
      assert.notInclude(JSON.stringify(failures), "hunter2");
      assert.equal(yield* sessions.startupMessage(server), error);
    }
  }).pipe(Effect.provide(McpProviderSessions.layer)),
);

it.effect("cleans and bounds the message, and drops it with its failure", () =>
  Effect.gen(function* () {
    const sessions = yield* McpProviderSessions.McpProviderSessions;
    const report = (error: string | null) =>
      sessions.reportStartup(threadId, instanceId, "x", { canDisable: true, error });
    yield* report("\u001b[31mfirst\u001b[0m\u0007\r\n\u202esecond\u200b ");
    assert.equal(yield* sessions.startupMessage(server), "first\nsecond");
    yield* report("\u{1f600}".repeat(50_000));
    assert.isAtMost((yield* sessions.startupMessage(server))!.length, 8_001);

    for (const silent of [null, " \u0007"]) {
      yield* report(silent);
      assert.deepEqual(yield* sessions.startupFailures, [
        { ...server, canDisable: true, reason: null },
      ]);
      assert.isNull(yield* sessions.startupMessage(server));
    }

    yield* report("hunter2");
    yield* sessions.clearStartupFailures(() => true);
    assert.isNull(yield* sessions.startupMessage(server));
    yield* report("hunter2");
    yield* sessions.reportStartup(threadId, instanceId, "x", null);
    assert.isNull(yield* sessions.startupMessage(server));
  }).pipe(Effect.provide(McpProviderSessions.layer)),
);

// A sign-in that later expires is reported by the same thread, so the state alone must update it.
it.effect("updates a server when its sign-in turns out to have expired", () =>
  Effect.gen(function* () {
    const sessions = yield* McpProviderSessions.McpProviderSessions;
    const signIn = { threadId, providerThreadId: ProviderThreadId.make("provider-thread") };
    const report = (signInExpired: boolean) =>
      sessions.reportStartup(threadId, instanceId, "x", {
        canDisable: true,
        signIn,
        signInExpired,
        error: "hunter2",
      });
    yield* report(false);
    yield* report(true);
    assert.deepEqual(yield* sessions.startupFailures, [
      {
        instanceId,
        name: "x",
        definedBy: "agent",
        projectId: null,
        canDisable: true,
        signIn,
        signInExpired: true,
      },
    ]);
    assert.isNull(yield* sessions.startupMessage(server));
  }).pipe(Effect.provide(McpProviderSessions.layer)),
);
