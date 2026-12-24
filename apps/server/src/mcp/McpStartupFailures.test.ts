import { assert, it } from "@effect/vitest";
import { ProviderInstanceId, ProviderThreadId, ThreadId } from "@seszat/contracts";
import * as Effect from "effect/Effect";

import * as McpProviderSessions from "@seszat/provider-core/server/McpProviderSessions";

const threadId = ThreadId.make("thread");
const withheld = "The full message is not shown, because it may contain private data.";
const instanceId = ProviderInstanceId.make("agent");
const codex = (detail: string) =>
  `MCP client for \`x\` failed to start: MCP startup failed: ${detail}`;
const handshake = (detail: string) => codex(`handshaking with MCP server failed: ${detail}`);

// Codex 0.180.0 and Claude Code 2.1.358 sent these for synthetic servers. Several repeat a secret.
const reported: ReadonlyArray<readonly [string | undefined, string | null]> = [
  [codex("No such file or directory (os error 2)"), "No such file or directory"],
  [
    codex("Environment variable EXAMPLE_TOKEN for MCP server 'x' is not set"),
    "Environment variable EXAMPLE_TOKEN is not set",
  ],
  [
    handshake(
      "Client error: unexpected server response: HTTP 500: password=hunter2 failed, when send",
    ),
    "HTTP 500",
  ],
  [
    handshake("error sending request for url (http://me:hunter2@127.0.0.1/x?token=hunter2)"),
    "Could not connect to the server",
  ],
  [
    handshake("JSON-RPC error: -32000: Bad API key hunter2"),
    "The server answered with an error (-32000)",
  ],
  [handshake("connection closed: initialize response"), "The server closed the connection"],
  [
    "MCP client for `x` timed out after 5 seconds. Add or adjust `startup_timeout_sec`",
    "Timed out after 5 seconds",
  ],
  ["ENOENT: no such file or directory, posix_spawn 'hunter2'", "No such file or directory"],
  ["TypeError dialing http://127.0.0.1/x?token=REDACTED (ECONNREFUSED)", "Connection refused"],
  [
    "SdkHttpError dialing http://127.0.0.1/x?key=REDACTED (CLIENT_HTTP_NOT_IMPLEMENTED)",
    "Could not connect to the server",
  ],
  ['MCP server "x" connection timed out after 6000ms', "Timed out after 6000 ms"],
  ["password hunter2 is wrong\u001b[31m\u0007", withheld],
  ["hunter2 ".repeat(5_000), withheld],
  [" ", null],
  [undefined, null],
];

it.effect("keeps why a server failed without anything the server wrote", () =>
  Effect.gen(function* () {
    const sessions = yield* McpProviderSessions.McpProviderSessions;
    for (const [error, reason] of reported) {
      yield* sessions.reportStartup(threadId, instanceId, "x", { canDisable: true, error });
      const failures = yield* sessions.startupFailures;
      assert.lengthOf(failures, 1);
      assert.strictEqual(failures[0]?.reason, reason);
      assert.notInclude(JSON.stringify(failures), "hunter2");
    }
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
  }).pipe(Effect.provide(McpProviderSessions.layer)),
);
