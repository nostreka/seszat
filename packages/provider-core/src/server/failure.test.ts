import { assert, describe, it } from "vite-plus/test";
import {
  ProviderDriverKind,
  ProviderSessionId,
  ProviderThreadId,
  RunId,
  ThreadId,
} from "@seszat/contracts";

import {
  ProviderAdapterProtocolError,
  ProviderAdapterResumeThreadError,
  ProviderAdapterSessionStoppedError,
  ProviderAdapterTurnStartError,
  ProviderResumeUnsupportedError,
} from "./ProviderAdapter.ts";
import { knownProviderFailureMessage, makeProviderFailure } from "./failure.ts";

const threadId = ThreadId.make("thread:failure-test");
const providerSessionId = ProviderSessionId.make("psession:failure-test");
const providerThreadId = ProviderThreadId.make("pthread:failure-test");
const runId = RunId.make("run:failure-test");
const codexDriver = ProviderDriverKind.make("codex");
const antigravityDriver = ProviderDriverKind.make("antigravity");

const wrapTurnStart = (cause: unknown, driver = codexDriver) =>
  new ProviderAdapterTurnStartError({
    driver,
    threadId,
    providerThreadId,
    runId,
    cause,
  });

describe("makeProviderFailure", () => {
  it("surfaces CodexAppServerRequestError method, code, and message on turn start", () => {
    const cause = wrapTurnStart({
      _tag: "CodexAppServerRequestError",
      code: -32600,
      errorMessage: "thread not found: thr_123",
      message: "thread not found: thr_123",
      method: "turn/start",
    });

    const failure = makeProviderFailure({ cause, class: "provider_error" });
    assert.equal(
      failure.message,
      "The provider could not start this turn (Codex `turn/start`, code -32600): thread not found: thr_123.",
    );
    assert.equal(knownProviderFailureMessage(cause), failure.message);
  });

  it("avoids double punctuation and handles overloaded CodexAppServerRequestError", () => {
    const cause = wrapTurnStart({
      _tag: "CodexAppServerRequestError",
      code: -32001,
      errorMessage: "Server overloaded; retry later.",
      message: "Server overloaded; retry later.",
      method: "turn/start",
    });

    const failure = makeProviderFailure({ cause, class: "provider_error" });
    assert.equal(
      failure.message,
      "The provider could not start this turn (Codex `turn/start`, code -32001): Server overloaded; retry later.",
    );
  });

  it("redacts secrets and URL credentials inside CodexAppServerRequestError", () => {
    const cause = wrapTurnStart({
      _tag: "CodexAppServerRequestError",
      code: -32603,
      errorMessage:
        "Upstream https://alice:secret@api.example.com/v1?api_key=abc failed with Bearer sk-1234567890abcdef1234",
      method: "turn/start",
    });

    const failure = makeProviderFailure({ cause, class: "provider_error" });
    assert.notInclude(failure.message, "secret");
    assert.notInclude(failure.message, "api_key=abc");
    assert.notInclude(failure.message, "sk-1234567890abcdef1234");
    assert.include(failure.message, "https://api.example.com/v1");
    assert.include(failure.message, "Bearer [REDACTED]");
  });

  it("keeps specialized Codex goal and managed-requirements messages", () => {
    const goalCause = wrapTurnStart({
      _tag: "CodexAppServerRequestError",
      code: -32602,
      errorMessage: "goal objective must not be empty",
      message: "goal objective must not be empty",
      method: "thread/goal/set",
    });
    assert.equal(
      makeProviderFailure({ cause: goalCause }).message,
      "Codex rejected the goal: goal objective must not be empty.",
    );

    const accessCause = wrapTurnStart({
      _tag: "CodexAppServerRequestError",
      code: -32600,
      errorMessage:
        "invalid value for `sandbox_mode`: `dangerFullAccess` is not in the allowed set [readOnly]",
      message:
        "invalid value for `sandbox_mode`: `dangerFullAccess` is not in the allowed set [readOnly]",
      method: "turn/start",
    });
    assert.include(
      makeProviderFailure({ cause: accessCause }).message,
      "Codex's managed requirements do not allow `sandbox_mode` `dangerFullAccess`",
    );
  });

  it("surfaces CodexAppServerRequestError on thread resume", () => {
    const cause = new ProviderAdapterResumeThreadError({
      driver: codexDriver,
      providerSessionId,
      providerThreadId,
      cause: {
        _tag: "CodexAppServerRequestError",
        code: -32600,
        errorMessage: "rollout file missing",
        method: "thread/resume",
      },
    });

    const failure = makeProviderFailure({ cause, class: "provider_error" });
    assert.equal(
      failure.message,
      "The provider conversation could not be resumed (Codex `thread/resume`, code -32600): rollout file missing.",
    );
  });

  it("keeps ACP -32000 sign-in guidance and surfaces other AcpRequestError details", () => {
    const authCause = wrapTurnStart(
      {
        _tag: "AcpRequestError",
        code: -32000,
        errorMessage: "raw auth details",
        method: "session/prompt",
      },
      antigravityDriver,
    );
    assert.include(
      makeProviderFailure({ cause: authCause }).message,
      "The provider needs you to sign in.",
    );

    const rpcCause = wrapTurnStart(
      {
        _tag: "AcpRequestError",
        code: -32603,
        errorMessage: "Model quota exhausted",
        method: "session/prompt",
      },
      antigravityDriver,
    );
    assert.equal(
      makeProviderFailure({ cause: rpcCause }).message,
      "The provider could not start this turn (ACP `session/prompt`, code -32603): Model quota exhausted.",
    );
  });

  it("surfaces structured transport, spawn, parse, and session lifecycle errors", () => {
    const cases: ReadonlyArray<{ readonly cause: unknown; readonly expected: string }> = [
      {
        cause: wrapTurnStart({
          _tag: "CodexAppServerSpawnError",
          message: "Failed to spawn Codex App Server process for command: codex",
        }),
        expected: "Failed to spawn Codex App Server process for command: codex",
      },
      {
        cause: wrapTurnStart({
          _tag: "CodexAppServerTransportError",
          message: "Codex App Server transport operation 'write-output-stream' failed.",
        }),
        expected: "Codex App Server transport operation 'write-output-stream' failed.",
      },
      {
        cause: wrapTurnStart({
          _tag: "CodexAppServerInputStreamEndedError",
          message: "Codex App Server input stream ended.",
        }),
        expected: "Codex App Server input stream ended.",
      },
      {
        cause: wrapTurnStart(
          new ProviderAdapterSessionStoppedError({ driver: codexDriver }),
        ),
        expected: "No running codex session owns this thread.",
      },
      {
        cause: wrapTurnStart(
          new ProviderResumeUnsupportedError({ driver: codexDriver, providerThreadId }),
        ),
        expected: "This provider cannot resume without a new message. Send a message to continue.",
      },
      {
        cause: wrapTurnStart(
          new ProviderAdapterProtocolError({
            driver: codexDriver,
            detail: "Codex returned a turn belonging to an earlier run.",
            reason: "previous_turn_active",
          }),
        ),
        expected:
          "The provider could not start this turn: the previous turn is still running. Retry the turn; if it keeps failing, check the provider setup and server logs.",
      },
    ];

    for (const testCase of cases) {
      assert.equal(makeProviderFailure({ cause: testCase.cause }).message, testCase.expected);
    }
  });

  it("still falls back to the generic category message for arbitrary uncurated defects", () => {
    const cause = wrapTurnStart(new Error("internal stack detail"));
    assert.equal(
      makeProviderFailure({ cause }).message,
      "The provider could not start this turn. Retry the turn; if it keeps failing, check the provider setup and server logs.",
    );
  });
});
