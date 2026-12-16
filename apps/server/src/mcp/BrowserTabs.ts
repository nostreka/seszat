// @effect-diagnostics-next-line nodeBuiltinImport:off - Hash the browser's one-use challenge.
import { createHash } from "node:crypto";
import {
  AuthOrchestrationOperateScope,
  EnvironmentAuthorizationError,
  type AuthSessionId,
  type BrowserTabScope,
  type EnvironmentId,
  type PreviewAutomationResponse,
} from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import type { AuthenticatedSession } from "../auth/EnvironmentAuth.ts";
import type { ThreadManagementService } from "../orchestration-v2/ThreadManagementService.ts";
import type { PreviewAutomationBroker } from "./PreviewAutomationBroker.ts";
import { isLiveCallerShell } from "./threadAccess.ts";

export interface BrowserApproval extends BrowserTabScope {
  readonly browserId: string;
  readonly environmentId: EnvironmentId;
  readonly sessionId: AuthSessionId;
  readonly person: string | null;
  readonly channel?: Pick<BrowserChannel, "id" | "device">;
}

// Supplied by the trusted operator for this socket, never by the RPC payload.
export interface BrowserChannel {
  readonly id: string;
  readonly device: string;
  readonly environmentId: EnvironmentId;
  readonly person: string | null;
  readonly signal: AbortSignal;
  readonly current: () => boolean;
}

const digest = (value: string) => createHash("sha256").update(value).digest("hex");
const sameScope = (a: BrowserTabScope, b: BrowserTabScope) =>
  a.threadId === b.threadId && a.runId === b.runId && a.access === b.access;

// Host authority only. Neither an RPC nor an authenticated session can issue an approval.
export function makeBrowserApprovals() {
  const pending = new Map<string, BrowserApproval & { expires: number }>();
  return {
    approveBrowser: (grant: BrowserApproval) =>
      Effect.sync(() => {
        const now = Date.now();
        for (const [id, entry] of pending) if (entry.expires <= now) pending.delete(id);
        const channel = grant.channel;
        pending.set(grant.threadId, {
          ...grant,
          ...(channel && { channel: { id: channel.id, device: channel.device } }),
          expires: now + 60_000,
        });
      }),
    consumeBrowserApproval: (claim: BrowserApproval) =>
      Effect.sync(() => {
        const grant = pending.get(claim.threadId);
        if (
          !grant ||
          grant.expires <= Date.now() ||
          grant.browserId !== claim.browserId ||
          grant.environmentId !== claim.environmentId ||
          grant.sessionId !== claim.sessionId ||
          grant.person !== claim.person ||
          grant.channel?.id !== claim.channel?.id ||
          grant.channel?.device !== claim.channel?.device ||
          !sameScope(grant, claim)
        )
          return false;
        pending.delete(claim.threadId);
        return true;
      }),
  };
}

const denied = () =>
  new EnvironmentAuthorizationError({
    message: "Authorize this browser for the current thread and run.",
    requiredScope: AuthOrchestrationOperateScope,
  });

export const browserOperations = [
  "status",
  "open",
  "navigate",
  "snapshot",
  "click",
  "type",
  "press",
  "scroll",
  "select",
  "close",
] as const;

// One instance per authenticated RPC socket. A reconnect can't answer or replay a prior stream.
export function browserTabSession(
  broker: PreviewAutomationBroker["Service"],
  session: AuthenticatedSession,
  person: string | null,
  environmentId: EnvironmentId,
  getThread: ThreadManagementService["Service"]["getThreadShell"],
  channel?: BrowserChannel,
) {
  const active = new Map<string, BrowserTabScope>();
  const connected = () =>
    channel === undefined ||
    (channel.environmentId === environmentId &&
      channel.person === person &&
      !channel.signal.aborted &&
      channel.current());
  const clientId = (scope: BrowserTabScope) =>
    "thread-browser:" + digest(JSON.stringify([environmentId, scope.threadId]));
  const current = (scope: BrowserTabScope) =>
    getThread(scope.threadId).pipe(
      Effect.map((shell) =>
        connected() &&
        shell &&
        shell.activeRunId === scope.runId &&
        shell.deletedAt === null &&
        shell.archivedAt === null &&
        shell.settledAt === null &&
        shell.linkOrigin === undefined &&
        (shell.ownerSubject ?? null) === person
          ? shell
          : null,
      ),
      Effect.orElseSucceed(() => null),
    );
  return {
    subscribe: (proof: string, scope: BrowserTabScope) =>
      Stream.unwrap(
        Effect.gen(function* () {
          if (
            session.method !== "bearer-access-token" ||
            !connected() ||
            !/^[0-9a-f]{64}$/.test(proof) ||
            !(yield* broker.consumeBrowserApproval({
              threadId: scope.threadId,
              runId: scope.runId,
              access: scope.access,
              ...(channel && { channel }),
              environmentId,
              person,
              sessionId: session.sessionId,
              browserId: digest(proof),
            })) ||
            !(yield* current(scope))
          )
            return yield* denied();
          const events = yield* broker.connect(
            {
              clientId: clientId(scope),
              environmentId,
              supportedOperations:
                scope.access === "control" ? browserOperations : ["status", "snapshot"],
            },
            {
              threadId: scope.threadId,
              authorize: ({ thread, client, capabilities }) =>
                current(scope).pipe(
                  Effect.map(
                    (shell) =>
                      client === undefined &&
                      thread.threadId === scope.threadId &&
                      capabilities.has("preview") &&
                      isLiveCallerShell(shell, thread.providerInstanceId),
                  ),
                ),
            },
          );
          active.set(proof, scope);
          const stream = events.pipe(Stream.ensuring(Effect.sync(() => active.delete(proof))));
          if (!channel) return stream;
          return stream.pipe(
            Stream.interruptWhen(
              Effect.callback<void>((resume) => {
                const stop = () => resume(Effect.void);
                if (!connected()) return stop();
                channel.signal.addEventListener("abort", stop, { once: true });
                return Effect.sync(() => channel.signal.removeEventListener("abort", stop));
              }),
            ),
          );
        }),
      ),
    respond: (
      proof: string,
      scope: BrowserTabScope,
      response: Omit<PreviewAutomationResponse, "clientId">,
    ) =>
      Effect.gen(function* () {
        const grant = active.get(proof);
        if (!grant || !sameScope(grant, scope) || !(yield* current(scope))) return yield* denied();
        return yield* broker.respond({ ...response, clientId: clientId(scope) });
      }),
  };
}
