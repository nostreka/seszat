import { AuthSessionId, managedCapabilityDenial, PeerLinkError } from "@seszat/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { EnvironmentAuth } from "../auth/EnvironmentAuth.ts";
import type { HostLayers } from "../HostExtension.ts";
import { OrchestratorV2 } from "../orchestration-v2/Orchestrator.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import { LINK_CLIENT_NAME_PREFIX } from "./PeerLinks.ts";

/** The receiving host alone redeems the code and holds the resulting bearer. */
export const issue = Effect.fn("HostPeerSessions.issue")(function* (label: string) {
  const settings = yield* ServerSettingsService;
  const disabled = managedCapabilityDenial(settings.managedPolicy, "linkedEnvironments");
  if (disabled !== undefined)
    return yield* new PeerLinkError({ reason: "disabled", message: disabled });
  const auth = yield* EnvironmentAuth;
  const approvedAtRevocationCount = yield* auth.otherSessionRevocationCount;
  const pairing = yield* auth.issuePairingCredential({ purpose: "peer-link", access: "auto" });
  yield* auth.consumeMcpApprovalCode(pairing.credential, "auto", true);
  const session = yield* auth.issueMcpClientSession({
    label: LINK_CLIENT_NAME_PREFIX + label,
    client: { deviceType: "bot" },
    access: "auto",
    peerLink: true,
    approvedAtRevocationCount,
  });
  return { ...session, expiresAt: DateTime.toEpochMillis(session.expiresAt) };
});

export const revoke = Effect.fn("HostPeerSessions.revoke")(function* (sessionId: string) {
  const auth = yield* EnvironmentAuth;
  const orchestrator = yield* OrchestratorV2;
  yield* auth.revokeSession(AuthSessionId.make(sessionId));
  // Retry the sweep even if a restart happened after the credential was revoked.
  yield* orchestrator.stopLinkWork(sessionId);
});

export const layer = (attach: NonNullable<HostLayers["peerSessions"]>) =>
  Layer.effectDiscard(
    Effect.gen(function* () {
      const run = Effect.runPromiseWith(
        yield* Effect.context<EnvironmentAuth | ServerSettingsService | OrchestratorV2>(),
      );
      yield* Effect.acquireRelease(
        Effect.promise(() =>
          attach({
            issue: (label) => run(issue(label)),
            revoke: (sessionId) => run(revoke(sessionId)),
          }),
        ),
        (detach) => Effect.sync(detach),
      );
    }),
  );
