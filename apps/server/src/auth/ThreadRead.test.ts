// @effect-diagnostics-next-line nodeBuiltinImport:off - Sign a synthetic operator connection.
import { createHmac, randomBytes } from "node:crypto";
import { expect, it } from "@effect/vitest";
import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  AuthSessionId,
  EnvironmentId,
  ThreadId,
  type OrchestrationV2ThreadShell,
} from "@seszat/contracts";
import { DateTime, Effect, Option } from "effect";
import { liveThreadShell } from "../mcp/McpToolAccess.testkit.ts";
import { makeThreadReadVerifier, threadReadAuthorization } from "./ThreadRead.ts";

// A raw SDK socket, replay, shared thread or ended session must not inherit a bound read.
it.effect("checks the live operator, person and thread again before returning data", () =>
  Effect.gen(function* () {
    const key = randomBytes(32);
    const device = randomBytes(32).toString("base64url");
    const env = EnvironmentId.make("host");
    const expires = Date.now() + 30_000;
    const signature = createHmac("sha256", key)
      .update(JSON.stringify(["thread.readResource", "ticket", device, expires, env, "alice"]))
      .digest("hex");
    const header = [device, expires, signature].join(".");
    const verify = makeThreadReadVerifier(key);
    expect(verify(undefined, ["ticket"])).toBeUndefined();
    expect(verify(header, ["ticket", "other"])).toBeUndefined();
    expect(verify(header, ["other"])?.(env, "alice")).toBe(false);
    expect(verify(header, ["ticket"])?.(EnvironmentId.make("other"), "alice")).toBe(false);
    expect(verify(header, ["ticket"])?.(env, "bob")).toBe(false);
    expect(verify(header.replace(device, "x".repeat(43)), ["ticket"])?.(env, "alice")).toBe(false);
    const approved = verify(header, ["ticket"])?.(env, "alice") === true;
    expect(approved).toBe(true);
    expect(verify(header, ["ticket"])?.(env, "alice")).toBe(false);

    const threadId = ThreadId.make("conversation");
    const original = { ...liveThreadShell(threadId, { activeRunId: null }), ownerSubject: "alice" };
    let shell: OrchestrationV2ThreadShell = original;
    const now = yield* DateTime.now;
    let live = true;
    const session = {
      sessionId: AuthSessionId.make("one"),
      subject: "oidc:alice",
      method: "bearer-access-token" as const,
      scopes: [AuthOrchestrationReadScope, AuthOrchestrationOperateScope],
    };
    const active = {
      ...session,
      issuedAt: now,
      expiresAt: DateTime.add(now, { minutes: 1 }),
      client: { deviceType: "bot" as const },
      connected: true,
      current: true,
      lastConnectedAt: now,
    };
    const check = (bound: boolean) =>
      threadReadAuthorization(
        session,
        bound,
        "alice",
        "owner",
        () => Effect.succeed(live ? Option.some(active) : Option.none()),
        () => Effect.succeed(shell),
      )(threadId);
    expect(yield* Effect.isFailure(check(false))).toBe(true);
    yield* check(approved);
    shell = { ...original, ownerSubject: "bob", sharedWith: ["alice"] };
    expect(yield* Effect.isFailure(check(approved))).toBe(true);
    shell = {
      ...original,
      handoff: {
        state: "departed",
        handoffId: "move",
        environmentId: env,
        label: "destination",
        threadId,
      },
    };
    expect(yield* Effect.isFailure(check(approved))).toBe(true);
    shell = original;
    live = false;
    expect(yield* Effect.isFailure(check(approved))).toBe(true);
    live = true;
    active.expiresAt = now;
    expect(yield* Effect.isFailure(check(approved))).toBe(true);
  }),
);
