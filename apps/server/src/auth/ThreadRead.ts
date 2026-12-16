// @effect-diagnostics-next-line nodeBuiltinImport:off - Verify the local operator's socket upgrade.
import { createHmac, timingSafeEqual } from "node:crypto";
import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  EnvironmentAuthorizationError,
  type EnvironmentId,
  type ThreadId,
} from "@seszat/contracts";
import { DateTime, Effect, Option } from "effect";
import type { ThreadManagementService } from "../orchestration-v2/ThreadManagementService.ts";
import type { AuthenticatedSession } from "./EnvironmentAuth.ts";
import type { SessionStore } from "./SessionStore.ts";

// Only the private operator socket carries this header. A second SDK socket with
// the same bearer, including one relayed for this very device, has no proof.
export type ThreadReadProof = (environmentId: EnvironmentId, person: string | null) => boolean;

export function makeThreadReadVerifier(key: Uint8Array) {
  const used = new Map<string, number>();
  return (header: string | undefined, tickets: string[]): ThreadReadProof | undefined => {
    if (!header || key.length !== 32 || tickets.length !== 1 || !tickets[0]?.trim()) return;
    const fields = /^([\w-]{43})\.(\d{13})\.([a-f0-9]{64})$/.exec(header);
    if (!fields?.[3]) return;
    const [, device, deadline, signature] = fields;
    const expires = Number(deadline);
    return (environmentId, person) => {
      const now = Date.now();
      if (expires <= now || expires > now + 60_000 || used.has(signature)) return false;
      const expected = createHmac("sha256", key)
        .update(
          JSON.stringify([
            "thread.readResource",
            tickets[0],
            device,
            expires,
            environmentId,
            person,
          ]),
        )
        .digest();
      if (!timingSafeEqual(expected, Buffer.from(signature, "hex"))) return false;
      for (const [id, until] of used) if (until <= now) used.delete(id);
      used.set(signature, expires);
      return true;
    };
  };
}

export function threadReadAuthorization(
  session: AuthenticatedSession,
  approved: boolean,
  selfSubject: string | null,
  environmentOwnerSubject: string | null,
  getActive: SessionStore["Service"]["getActiveById"],
  getThread: ThreadManagementService["Service"]["getThreadShell"],
) {
  const denied = () =>
    new EnvironmentAuthorizationError({
      message: "Thread file access is unavailable.",
      requiredScope: AuthOrchestrationOperateScope,
    });
  return (threadId: ThreadId) =>
    Effect.gen(function* () {
      if (
        !approved ||
        session.method !== "bearer-access-token" ||
        !session.scopes.includes(AuthOrchestrationReadScope) ||
        !session.scopes.includes(AuthOrchestrationOperateScope)
      )
        return yield* denied();
      const active = yield* getActive(session.sessionId).pipe(Effect.mapError(denied));
      // SessionStore retains a connected session past its deadline for reporting.
      if (
        Option.isNone(active) ||
        active.value.subject !== session.subject ||
        active.value.expiresAt.epochMilliseconds <= (yield* DateTime.now).epochMilliseconds
      )
        return yield* denied();
      const thread = yield* getThread(threadId).pipe(Effect.mapError(denied));
      // Sharing a conversation does not grant the other person's filesystem.
      if (
        !thread ||
        thread.id !== threadId ||
        thread.deletedAt !== null ||
        (thread.ownerSubject ?? environmentOwnerSubject) !== selfSubject ||
        (thread.linkOrigin && !thread.linkOrigin.adopted) ||
        (thread.handoff && thread.handoff.state !== "pending")
      )
        return yield* denied();
    });
}
