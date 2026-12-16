import { DatabaseSync } from "node:sqlite";
import {
  AuthPersonClientScopes,
  AuthStandardClientScopes,
  type GuidanceEdit,
  GuidanceEntry,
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
import * as Schema from "effect/Schema";
import type * as SqlClient from "effect/sql/SqlClient";
import type { AuthenticatedSession } from "../auth/EnvironmentAuth.ts";
import type { ProviderInstanceRegistry } from "../provider/ProviderInstanceRegistry.ts";

// An embedding application may scope local guidance to a host-owned set of personal threads.
// No cache: moves and removals must also affect later resource reads within the same turn.
const personalThreadsDb = process.env.SESZAT_PERSONAL_THREADS_DB;
export const requiresThread = personalThreadsDb !== undefined;

export function personalThread(environmentId: string, threadId: string, path = personalThreadsDb) {
  if (path === undefined) return true;
  try {
    const db = new DatabaseSync(path, { readOnly: true });
    try {
      return !!db
        .prepare(
          "SELECT 1 FROM seszat_personal_threads WHERE environment_id = ? AND thread_id = ? LIMIT 1",
        )
        .get(environmentId, threadId);
    } finally {
      db.close();
    }
  } catch {
    return false;
  }
}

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
  if (requiresThread) {
    return person === null &&
      session.method === "bearer-access-token" &&
      session.subject === "local-home-owner"
      ? null
      : undefined;
  }
  if (person !== null) return admitted ? person : undefined;
  // A local app can hold just the two conversation scopes. Generic scoped tokens,
  // including MCP service grants, also have those scopes but do not represent the user.
  if (session.method === "bearer-access-token" && session.subject === "local-owner") return null;
  return AuthStandardClientScopes.every((scope) => session.scopes.includes(scope))
    ? null
    : undefined;
}

export const privateConversation = (thread: OrchestrationV2AppThread) =>
  (!requiresThread || thread.ownerSubject == null) &&
  !isMaintenanceThread(thread) &&
  !thread.applicationAgent &&
  !thread.guestShare &&
  !thread.sharedWith?.length &&
  !thread.linkOrigin &&
  !thread.workflowRun &&
  !isDelegatedAppThread(thread) &&
  !thread.lineage.sideChat &&
  !thread.lineage.workflowStep &&
  thread.deletedAt === null &&
  thread.archivedAt === null;

export const privateThread = (thread: OrchestrationV2AppThread, environmentId: string) =>
  privateConversation(thread) && personalThread(environmentId, thread.id);

export const supportsDriver = (driver: string | undefined) =>
  driver === "codex" || driver === "claudeAgent";

export const supported = (provider: ServerProvider) =>
  supportsDriver(provider.driver) &&
  !provider.applicationOnly &&
  provider.enabled &&
  provider.installed &&
  provider.availability !== "unavailable";

export const availableDriver = Effect.fnUntraced(function* (
  providers: ProviderInstanceRegistry["Service"],
  instanceId: ProviderInstanceId,
) {
  const instance = yield* providers.getInstance(instanceId);
  const provider = instance && (yield* instance.snapshot.getSnapshot);
  return provider && supported(provider) ? provider.driver : undefined;
});

type Preview = Pick<GuidanceEntry, "kind" | "name"> &
  Partial<Pick<GuidanceEntry, "instructions" | "purpose">>;
function render(driver: string, entries: readonly Preview[], skillIds?: readonly string[]) {
  if (entries.length === 0) return "";
  const lines = ["Personal guidance for this turn replaces earlier personal guidance."];
  for (const entry of entries) {
    if (entry.kind === "instruction") lines.push(`## ${entry.name}\n${entry.instructions}`);
  }
  const skills = entries.filter((entry) => entry.kind === "skill");
  if (skills.length) {
    const tool = driver === "claudeAgent" ? "ReadMcpResourceTool" : "read_mcp_resource";
    lines.push(
      `For a matching skill, call ${tool} with server "${T3_MCP_SERVER_NAME}" and the listed URI to read its Markdown steps.`,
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

const sharedEntries = Schema.is(
  Schema.Array(
    Schema.Union([
      Schema.Struct({
        kind: Schema.Literal("instruction"),
        name: GuidanceEntry.fields.name,
        instructions: GuidanceEntry.fields.instructions,
      }),
      Schema.Struct({
        kind: Schema.Literal("skill"),
        name: GuidanceEntry.fields.name,
        purpose: GuidanceEntry.fields.purpose,
        id: Schema.String,
      }),
    ]),
  ).check(Schema.isMaxLength(80)),
);

// Resolve only when the adapter is about to send this turn. A lost connection or a
// changed grant must never fall back to a previous run's preview or procedure.
export const privateContext = Effect.fnUntraced(function* (
  mode: "application" | "work",
  driver: string,
  revision: string,
  request: (driver: string, entryId?: string) => Effect.Effect<Schema.Json, string>,
) {
  const result = yield* request(driver);
  if (mode === "application" && typeof result === "string" && result.length <= 64000)
    return { revision, preview: result, readSkill: () => undefined };
  if (mode !== "work" || !sharedEntries(result)) return yield* Effect.fail("Invalid turn context.");
  if (!result.length) return undefined;
  if (!supportsDriver(driver)) return yield* Effect.fail("Unsupported recipient.");
  const skills = new Map<string, string>();
  for (const entry of result)
    if (entry.kind === "skill") skills.set(`${revision}-${skills.size + 1}`, entry.id);
  return {
    revision,
    remote: true as const,
    preview: render(driver, result, [...skills.keys()]),
    readSkill: (id: string) => {
      const key = skills.get(id);
      if (!key) return undefined;
      return request(driver, key).pipe(
        Effect.flatMap((value) =>
          typeof value === "string" && value.length <= 4000
            ? Effect.succeed(value)
            : Effect.fail("Skill unavailable."),
        ),
      );
    },
  };
});

const storageError = () => new GuidanceError({ message: "Could not access local guidance." });

// Codex accepts multiple spellings of the same UUID on resume.
function sessionKey(id: string) {
  const compact = id.replace(/^urn:uuid:/i, "").replace(/[{}-]/g, "");
  return /^[\da-f]{32}$/i.test(compact)
    ? `${compact.slice(0, 8)}-${compact.slice(8, 12)}-${compact.slice(12, 16)}-${compact.slice(16, 20)}-${compact.slice(20)}`.toLowerCase()
    : id;
}

// Filter a scanner batch before its files contribute project names, dates or session counts.
export const privateSessions = Effect.fnUntraced(function* (
  sql: SqlClient.SqlClient,
  ids: readonly string[],
) {
  const rows = yield* sql<{ native_id: string }>`
    SELECT native_id FROM guidance_sessions WHERE native_id IN ${sql.in(ids.map(sessionKey))}
  `.pipe(Effect.mapError(storageError));
  const keys = new Set(rows.map((row) => row.native_id));
  return (id: string) => keys.has(sessionKey(id));
});

export const nativeRevision = Effect.fn("LocalGuidance.nativeRevision")(function* (
  sql: SqlClient.SqlClient,
  nativeId: string,
) {
  const [row] = yield* sql<{ revision: string }>`
    SELECT revision FROM guidance_sessions WHERE native_id = ${sessionKey(nativeId)}
  `.pipe(Effect.mapError(storageError));
  return row?.revision;
});

// Before delivering anything, verify the ID the provider actually returned. A previously marked
// session cannot be reassigned to another revision or used without authorization.
export const bindNative = Effect.fn("LocalGuidance.bindNative")(function* (
  sql: SqlClient.SqlClient,
  nativeId: string | null | undefined,
  revision: string | undefined,
) {
  if (!nativeId) return yield* storageError();
  if (revision !== undefined) {
    yield* sql`INSERT INTO guidance_sessions (native_id, revision) VALUES (${sessionKey(nativeId)}, ${revision})
      ON CONFLICT(native_id) DO NOTHING`.pipe(Effect.mapError(storageError));
  }
  if ((yield* nativeRevision(sql, nativeId)) !== revision) {
    return yield* new GuidanceError({ message: "Cannot reuse a private provider history." });
  }
});

const decodeEntries = Schema.decodeUnknownEffect(
  Schema.fromJsonString(Schema.Array(GuidanceEntry)),
);

const readEntries = Effect.fn("LocalGuidance.readEntries")(function* (
  sql: SqlClient.SqlClient,
  person: string | null,
  instanceId: ProviderInstanceId,
  driver: string,
) {
  // An admitted account always has a non-empty subject. Empty identifies the local owner.
  const [row] = yield* sql<{ revision: string; entries_json: string }>`
    SELECT revision, entries_json FROM local_guidance
    WHERE owner = ${person ?? ""} AND driver = ${driver} AND instance_id = ${instanceId}
  `.pipe(Effect.mapError(storageError));
  if (!row) return undefined;
  const entries = yield* decodeEntries(row.entries_json).pipe(Effect.mapError(storageError));
  return { entries, revision: row.revision };
});

export const read = Effect.fn("LocalGuidance.read")(function* (
  sql: SqlClient.SqlClient,
  person: string | null,
  instanceId: ProviderInstanceId,
  driver: string,
) {
  const entries = (yield* readEntries(sql, person, instanceId, driver))?.entries ?? [];
  return { entries, preview: render(driver, entries) };
});

export const forTurn = Effect.fn("LocalGuidance.forTurn")(function* (
  sql: SqlClient.SqlClient,
  owner: string | null,
  instanceId: ProviderInstanceId,
  driver: string,
) {
  const saved = yield* readEntries(sql, owner, instanceId, driver);
  if (!saved) return undefined;
  const { entries, revision } = saved;
  // Stable URIs let providers reuse unchanged context. A URI grants no access on its own.
  const skills = new Map<string, string>();
  for (const entry of entries) {
    if (entry.kind === "skill") skills.set(`${revision}-${skills.size + 1}`, entry.instructions);
  }
  return {
    revision,
    preview: render(driver, entries, [...skills.keys()]),
    readSkill: (id: string) => skills.get(id),
  };
});

export const edit = Effect.fn("LocalGuidance.edit")(function* (
  sql: SqlClient.SqlClient,
  person: string | null,
  { action, instanceId, kind, name, purpose = "", instructions }: GuidanceEdit,
  driver: string,
) {
  const update = Effect.gen(function* () {
    const current = yield* read(sql, person, instanceId, driver);
    const entries = current.entries.filter((entry) => entry.kind !== kind || entry.name !== name);
    if (action === "save") {
      if (!instructions || (kind === "skill" && !purpose)) {
        return yield* new GuidanceError({
          message: "Enter instructions and a purpose for each skill.",
        });
      }
      entries.push({ kind, name, purpose, instructions });
      if (
        current.entries.some(
          (entry) =>
            entry.kind === kind &&
            entry.name === name &&
            entry.purpose === purpose &&
            entry.instructions === instructions,
        )
      )
        return current;
      const group = entries.filter((entry) => entry.kind === kind);
      const size = group.reduce(
        (sum, entry) => sum + entry.name.length + entry.purpose.length + entry.instructions.length,
        0,
      );
      if (group.length > 40 || size > 12_000) {
        return yield* new GuidanceError({
          message:
            "Each kind of guidance allows up to 40 entries and 12,000 characters per instance.",
        });
      }
      entries.sort((a, b) => a.kind.localeCompare(b.kind) || a.name.localeCompare(b.name));
    } else if (current.entries.length === entries.length) return current;
    if (entries.length === 0) {
      yield* sql`DELETE FROM local_guidance WHERE owner = ${person ?? ""} AND driver = ${driver} AND instance_id = ${instanceId}`;
    } else {
      yield* sql`INSERT INTO local_guidance (owner, driver, instance_id, revision, entries_json)
        VALUES (${person ?? ""}, ${driver}, ${instanceId}, ${crypto.randomUUID()}, ${JSON.stringify(entries)})
        ON CONFLICT(owner, driver, instance_id) DO UPDATE SET revision = excluded.revision, entries_json = excluded.entries_json`;
    }
    return { entries, preview: render(driver, entries) };
  });
  return yield* sql
    .withTransaction(update)
    .pipe(Effect.catchTag("SqlError", () => Effect.fail(storageError())));
});
