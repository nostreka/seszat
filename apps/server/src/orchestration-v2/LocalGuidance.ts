import {
  AuthPersonClientScopes,
  AuthStandardClientScopes,
  type GuidanceEdit,
  type GuidanceEntry,
  GuidanceError,
  isDelegatedAppThread,
  type OrchestrationV2AppThread,
  type ProviderInstanceId,
  type ServerProvider,
} from "@seszat/contracts";
import { T3_MCP_SERVER_NAME } from "@seszat/contracts/t3McpNaming";
import { isMaintenanceThread } from "@seszat/shared/maintenanceThread";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import type * as SqlClient from "effect/sql/SqlClient";
import type { AuthenticatedSession } from "../auth/EnvironmentAuth.ts";
import type { ProviderInstanceRegistry } from "../provider/ProviderInstanceRegistry.ts";

/** Undefined for grants, null for the local owner, otherwise an admitted account. */
export const GuidanceOwner = Context.Reference<string | null | undefined>(
  "@seszat/server/GuidanceOwner",
  { defaultValue: () => undefined },
);

export function sessionOwner(
  session: Pick<AuthenticatedSession, "method" | "subject" | "scopes">,
  person: string | null,
  admitted: boolean,
) {
  if (!AuthPersonClientScopes.every((scope) => session.scopes.includes(scope))) return undefined;
  if (person !== null) return admitted ? person : undefined;
  // A local app can hold just the two conversation scopes. Generic scoped tokens,
  // including MCP service grants, also have those scopes but do not represent the user.
  if (session.method === "bearer-access-token" && session.subject === "local-owner") return null;
  return AuthStandardClientScopes.every((scope) => session.scopes.includes(scope))
    ? null
    : undefined;
}

export const privateThread = (thread: OrchestrationV2AppThread) =>
  !isMaintenanceThread(thread) &&
  !thread.applicationAgent &&
  !thread.guestShare &&
  !thread.sharedWith?.length &&
  !thread.linkOrigin &&
  !thread.workflowRun &&
  !isDelegatedAppThread(thread) &&
  thread.deletedAt === null &&
  thread.archivedAt === null;

export const supported = (provider: ServerProvider | undefined) =>
  provider?.driver === "codex" &&
  provider.enabled &&
  provider.installed &&
  provider.availability !== "unavailable";

export const available = Effect.fnUntraced(function* (
  providers: ProviderInstanceRegistry["Service"],
  instanceId: ProviderInstanceId,
) {
  const instance = yield* providers.getInstance(instanceId);
  return instance !== undefined && supported(yield* instance.snapshot.getSnapshot);
});

function render(entries: readonly GuidanceEntry[], skillIds?: readonly string[]) {
  if (entries.length === 0) return "";
  const lines = ["Personal guidance for this turn replaces earlier personal guidance."];
  for (const entry of entries) {
    if (entry.kind === "instruction") lines.push(`## ${entry.name}\n${entry.instructions}`);
  }
  const skills = entries.filter((entry) => entry.kind === "skill");
  if (skills.length) {
    lines.push(
      `For a matching skill, call read_mcp_resource with server "${T3_MCP_SERVER_NAME}" and the listed URI to read its Markdown steps.`,
      skills
        .map(
          ({ name, purpose }, index) =>
            `- ${name} — ${purpose} (seszat://guidance/${skillIds?.[index] ?? index + 1})`,
        )
        .join("\n"),
    );
  }
  return lines.join("\n\n");
}

const storageError = () => new GuidanceError({ message: "Could not access local guidance." });

const readEntries = Effect.fn("LocalGuidance.readEntries")(function* (
  sql: SqlClient.SqlClient,
  person: string | null,
  instanceId: ProviderInstanceId,
) {
  // An admitted account always has a non-empty subject. Empty identifies the local owner.
  return yield* sql<GuidanceEntry>`
    SELECT kind, name, purpose, instructions FROM local_guidance
    WHERE owner = ${person ?? ""} AND instance_id = ${instanceId} ORDER BY kind, name
  `.pipe(Effect.mapError(storageError));
});

export const read = Effect.fn("LocalGuidance.read")(function* (
  sql: SqlClient.SqlClient,
  person: string | null,
  instanceId: ProviderInstanceId,
) {
  const entries = yield* readEntries(sql, person, instanceId);
  return { entries, preview: render(entries) };
});

export const forTurn = Effect.fn("LocalGuidance.forTurn")(function* (
  sql: SqlClient.SqlClient,
  owner: string | null,
  instanceId: ProviderInstanceId,
) {
  const entries = yield* readEntries(sql, owner, instanceId);
  if (!entries.length) return undefined;
  // A URI retained in provider history must never name a skill in a later turn.
  const skills = new Map<string, string>();
  for (const entry of entries) {
    if (entry.kind === "skill") skills.set(crypto.randomUUID(), entry.instructions);
  }
  return {
    preview: render(entries, [...skills.keys()]),
    readSkill: (id: string) => skills.get(id),
  };
});

export const edit = Effect.fn("LocalGuidance.edit")(function* (
  sql: SqlClient.SqlClient,
  person: string | null,
  { action, instanceId, kind, name, purpose = "", instructions }: GuidanceEdit,
) {
  if (action === "save" && (!instructions || (kind === "skill" && !purpose))) {
    return yield* new GuidanceError({
      message: "Enter instructions and a purpose for each skill.",
    });
  }
  const write =
    action === "remove"
      ? sql`DELETE FROM local_guidance WHERE owner = ${person ?? ""} AND instance_id = ${instanceId}
          AND kind = ${kind} AND name = ${name}`
      : sql`INSERT INTO local_guidance (owner, instance_id, kind, name, purpose, instructions)
          VALUES (${person ?? ""}, ${instanceId}, ${kind}, ${name}, ${purpose}, ${instructions})
          ON CONFLICT(owner, instance_id, kind, name) DO UPDATE SET
            purpose = excluded.purpose, instructions = excluded.instructions`;
  return yield* sql
    .withTransaction(write.pipe(Effect.andThen(read(sql, person, instanceId))))
    .pipe(Effect.mapError(storageError));
});
