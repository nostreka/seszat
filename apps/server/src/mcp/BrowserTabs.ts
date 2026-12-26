// @effect-diagnostics-next-line nodeBuiltinImport:off - Hash the browser's one-use challenge.
import { createHash, createHmac, timingSafeEqual } from "node:crypto";
import {
  AuthOrchestrationOperateScope,
  EnvironmentAuthorizationError,
  type BrowserTabScope,
  type EnvironmentId,
  type EnvironmentPeople,
  PREVIEW_AUTOMATION_DESKTOP_OPERATIONS,
  type PreviewAutomationOperation,
  type PreviewAutomationResponse,
  PreviewAutomationStatus,
} from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import type { AuthenticatedSession } from "../auth/EnvironmentAuth.ts";
import type { ThreadManagementService } from "../orchestration-v2/ThreadManagementService.ts";
import type {
  PreviewAutomationBroker,
  PreviewAutomationConnectOptions,
} from "./PreviewAutomationBroker.ts";
import { isLiveCallerShell } from "./threadAccess.ts";
import type { McpThreadInvocationScope } from "./McpInvocationContext.ts";

/** Give the new turn tab handles and access only. Page content, URLs and profiles stay on demand. */
export const previewTurnContext = Effect.fn("BrowserTabs.previewTurnContext")(function* (
  broker: PreviewAutomationBroker["Service"],
  scope: McpThreadInvocationScope,
) {
  if (!scope.thread.previewExecutor || scope.thread.subagent || !scope.capabilities.has("preview"))
    return [];
  const status = yield* broker
    .invoke({
      scope,
      operation: "status",
      input: {},
      updateCurrentTab: false,
      timeoutMs: 500,
    })
    .pipe(
      Effect.flatMap(Schema.decodeUnknownEffect(PreviewAutomationStatus)),
      Effect.timeout(600),
      Effect.orElseSucceed(() => undefined),
    );
  if (!status?.tabs?.length) return [];
  const tabs = status.tabs.slice(0, 32).map(({ tabId, browserAccess, owner, ownedByCaller }) => ({
    tabId,
    browserAccess,
    owner,
    ownedByCaller,
  }));
  return [{ key: "preview_tabs", text: JSON.stringify(tabs) }];
});

interface BrowserClaim extends BrowserTabScope {
  readonly browserId: string;
  readonly environmentId: EnvironmentId;
  readonly person: string | null;
}

export interface BrowserApproval {
  (claim: BrowserClaim): boolean;
  /** The desktop that the operator names. Trust it only after the claim is approved. */
  readonly device?: string;
}

// The local operator alone knows the key and the real session ticket. Connect
// carries a one-use ticket handle. Nothing on the RPC socket can set this header.
export function makeBrowserVerifier(key: Uint8Array) {
  const used = new Map<string, number>();
  return (header: string | undefined, tickets: string[]): BrowserApproval | undefined => {
    if (!header || key.length !== 32 || tickets.length !== 1 || !tickets[0]?.trim()) return;
    const fields = /^([\w-]{43})\.([\w-]{43})\.(\d{13})\.([a-f0-9]{64})$/.exec(header);
    if (!fields?.[4]) return;
    const [, opening, device = "", deadline, signature] = fields;
    const expires = Number(deadline);
    const approve = ({
      environmentId,
      person,
      browserId,
      threadId,
      runId,
      access,
    }: BrowserClaim) => {
      const now = Date.now();
      if (expires <= now || expires > now + 60_000 || used.has(signature)) return false;
      const expected = createHmac("sha256", key)
        .update(
          JSON.stringify([
            tickets[0],
            opening,
            device,
            expires,
            environmentId,
            person,
            browserId,
            threadId,
            runId,
            access,
          ]),
        )
        .digest();
      if (!timingSafeEqual(expected, Buffer.from(signature, "hex"))) return false;
      for (const [id, until] of used) if (until <= now) used.delete(id);
      used.set(signature, expires);
      return true;
    };
    return Object.assign(approve, { device });
  };
}

const digest = (value: string) => createHash("sha256").update(value).digest("hex");
const sameScope = (a: BrowserTabScope, b: BrowserTabScope) =>
  a.threadId === b.threadId && a.runId === b.runId && a.access === b.access;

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
  "waitFor",
  "hover",
  "setColorScheme",
  "evaluate",
  "click",
  "type",
  "press",
  "scroll",
  "select",
  "close",
] as const;

const watchOperations = ["status", "snapshot", "waitFor"] as const;

/** An older desktop does not say what it serves, and it drops input that it does not know. */
export const desktopHost = (operations: readonly string[] | undefined, watch = false) => {
  const allowed: readonly PreviewAutomationOperation[] = watch
    ? watchOperations
    : operations
      ? PREVIEW_AUTOMATION_DESKTOP_OPERATIONS
      : browserOperations;
  return {
    supportedOperations: operations
      ? allowed.filter((name) => operations.includes(name))
      : [...allowed],
    explainsRefusals: operations !== undefined,
  };
};

// Both unscoped browsers can reach the environment owner's persistent profiles.
// A scoped browser instead verifies its own user's grant for every request.
export const authorizeOwnerBrowser =
  (
    getThread: ThreadManagementService["Service"]["getThreadShell"],
    host: "server" | "native" | "browser" = "server",
  ): NonNullable<PreviewAutomationConnectOptions["authorize"]> =>
  ({ thread, client, capabilities }) =>
    getThread(thread.threadId).pipe(
      Effect.map(
        (shell) =>
          client === undefined &&
          capabilities.has("preview") &&
          shell !== null &&
          (host === "server" ||
            (thread.previewExecutor?.runId === shell.activeRunId &&
              shell.settledAt === null &&
              (host === "browser" ||
                (thread.subagent !== true &&
                  shell.lineage.relationshipToParent !== "subagent")))) &&
          shell.ownerSubject == null &&
          shell.linkOrigin === undefined &&
          shell.deletedAt === null &&
          isLiveCallerShell(shell, thread.providerInstanceId),
      ),
      Effect.orElseSucceed(() => false),
    );

// One instance per authenticated RPC socket. A reconnect can't answer or replay a prior stream.
export function browserTabSession(
  broker: PreviewAutomationBroker["Service"],
  session: AuthenticatedSession,
  {
    selfSubject: person,
    environmentOwnerSubject,
  }: Pick<EnvironmentPeople, "selfSubject" | "environmentOwnerSubject">,
  environmentId: EnvironmentId,
  getThread: ThreadManagementService["Service"]["getThreadShell"],
  approve?: BrowserApproval,
) {
  const active = new Map<
    string,
    { scope: BrowserTabScope; clientId: string; connectionId: string }
  >();
  const current = (scope: BrowserTabScope) =>
    getThread(scope.threadId).pipe(
      Effect.map((shell) =>
        shell &&
        shell.activeRunId === scope.runId &&
        shell.deletedAt === null &&
        shell.archivedAt === null &&
        shell.settledAt === null &&
        shell.linkOrigin === undefined &&
        (shell.ownerSubject ?? environmentOwnerSubject) === person
          ? shell
          : null,
      ),
      Effect.orElseSucceed(() => null),
    );
  return {
    subscribe: (
      proof: string,
      scope: BrowserTabScope,
      operations?: readonly string[],
      standing?: { readonly claimedAt: number },
    ) =>
      Stream.unwrap(
        Effect.gen(function* () {
          if (
            session.method !== "bearer-access-token" ||
            !/^[0-9a-f]{64}$/.test(proof) ||
            (standing && (scope.access !== "control" || !approve?.device)) ||
            !approve?.({
              threadId: scope.threadId,
              runId: scope.runId,
              access: scope.access,
              environmentId,
              person,
              browserId: digest(proof),
            }) ||
            !(yield* current(scope))
          )
            return yield* denied();
          const { supportedOperations, explainsRefusals } = desktopHost(
            operations,
            scope.access === "watch",
          );
          // Desktops with a standing choice wait side by side. A grant for one run replaces the last.
          const clientId =
            "thread-browser:" +
            digest(
              JSON.stringify([
                environmentId,
                scope.threadId,
                ...(standing ? [approve.device] : []),
              ]),
            );
          const events = yield* broker.connect(
            { clientId, environmentId, supportedOperations },
            {
              explainsRefusals,
              // A desktop clock that runs ahead must not hold the thread.
              ...(standing && {
                standing: { claimedAt: Math.min(standing.claimedAt, Date.now()) },
              }),
              threadId: scope.threadId,
              runId: scope.runId,
              isScopeActive: () => current(scope).pipe(Effect.map((shell) => shell !== null)),
              authorize: ({ thread, client, capabilities }) =>
                current(scope).pipe(
                  Effect.map(
                    (shell) =>
                      client === undefined &&
                      thread.threadId === scope.threadId &&
                      thread.previewExecutor?.runId === scope.runId &&
                      thread.subagent !== true &&
                      shell?.lineage.relationshipToParent !== "subagent" &&
                      capabilities.has("preview") &&
                      isLiveCallerShell(shell, thread.providerInstanceId),
                  ),
                ),
            },
          );
          return events.pipe(
            Stream.map((event) => {
              if (event.type === "connected")
                active.set(proof, { scope, clientId, connectionId: event.connectionId });
              return event;
            }),
            Stream.ensuring(Effect.sync(() => active.delete(proof))),
          );
        }),
      ),
    checkpoint: (
      proof: string,
      connectionId: string,
      threadId: string | undefined,
      runId: string | undefined,
    ) =>
      Effect.gen(function* () {
        const grant = active.get(proof);
        if (
          !grant ||
          grant.connectionId !== connectionId ||
          grant.scope.threadId !== threadId ||
          grant.scope.runId !== runId ||
          !(yield* current(grant.scope))
        )
          return yield* denied();
        return yield* broker.checkpoint(grant.clientId, connectionId, grant.scope);
      }),
    respond: (
      proof: string,
      scope: BrowserTabScope,
      response: Omit<PreviewAutomationResponse, "clientId">,
    ) =>
      Effect.gen(function* () {
        const grant = active.get(proof);
        if (
          !grant ||
          grant.connectionId !== response.connectionId ||
          !sameScope(grant.scope, scope) ||
          !(yield* current(scope))
        )
          return yield* denied();
        return yield* broker.respond({ ...response, clientId: grant.clientId });
      }),
  };
}
