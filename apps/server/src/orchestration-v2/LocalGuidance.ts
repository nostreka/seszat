// @effect-diagnostics-next-line nodeBuiltinImport:off - A synchronous digest keys native histories.
import * as NodeCrypto from "node:crypto";
import { DatabaseSync } from "node:sqlite";
import {
  AuthPersonClientScopes,
  AuthStandardClientScopes,
  type GuidanceEdit,
  GuidanceEntry,
  GuidanceError,
  isDelegatedAppThread,
  type OrchestrationV2AppThread,
  type OrchestrationV2ConversationMessage,
  type ProviderInstanceId,
  type ServerProvider,
  type ThreadId,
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

/**
 * A full-access link's agents already run as this environment's user. A fenced link keeps its
 * session and access after the user adopts its thread and can still send there, so its work,
 * adopted or not, never gets the owner's library.
 */
const ownerLink = (thread: Pick<OrchestrationV2AppThread, "linkOrigin">) =>
  thread.linkOrigin?.access === "full-access";

/**
 * Eligible for the owner's unified Rules & Skills library (ordinary turns, wakes, schedules,
 * same-owner subagents, full-access link work).
 */
export const eligibleForOwnerLibrary = (thread: OrchestrationV2AppThread) =>
  (!requiresThread || thread.ownerSubject == null) &&
  !isMaintenanceThread(thread) &&
  !thread.applicationAgent &&
  !thread.guestShare &&
  !thread.sharedWith?.length &&
  (thread.linkOrigin === undefined ? thread.delegatedFrom == null : ownerLink(thread)) &&
  thread.deletedAt === null &&
  thread.archivedAt === null;

/**
 * A subagent whose parent runs here. A task delegated from a linked environment has no parent
 * here and stands on its own link.
 */
export const localSubagent = (thread: Pick<OrchestrationV2AppThread, "lineage">) =>
  thread.lineage.relationshipToParent === "subagent";

/** Delegated subagents inherit the owner's library only when their parent has the same owner and is eligible. */
export const eligibleParentForOwnerLibrary = (
  thread: OrchestrationV2AppThread,
  parent: OrchestrationV2AppThread | undefined,
) =>
  !localSubagent(thread) ||
  (parent !== undefined &&
    eligibleForOwnerLibrary(parent) &&
    (parent.ownerSubject ?? null) === (thread.ownerSubject ?? null));

/** Live thread eligibility including SESZAT_PERSONAL_THREADS_DB membership (inherited from parent for subagents). */
export const eligibleOwnerThread = (
  thread: OrchestrationV2AppThread,
  environmentId: string | undefined,
  parent?: OrchestrationV2AppThread,
  path = personalThreadsDb,
) => {
  if (!eligibleForOwnerLibrary(thread)) return false;
  const needsMembership = path !== undefined;
  if (needsMembership && thread.ownerSubject != null) return false;
  if (localSubagent(thread)) {
    if (!eligibleParentForOwnerLibrary(thread, parent) || parent === undefined) return false;
    if (
      needsMembership &&
      (parent.ownerSubject != null ||
        environmentId === undefined ||
        !personalThread(environmentId, parent.id, path))
    ) {
      return false;
    }
    return true;
  }
  if (
    needsMembership &&
    (environmentId === undefined || !personalThread(environmentId, thread.id, path))
  ) {
    return false;
  }
  return true;
};

/** Shared sender-thread gate used by both Orchestrator propagation and ProviderTurnStartService. */
export const eligibleSenderThread = Effect.fnUntraced(function* (input: {
  readonly getThread: (
    threadId: ThreadId,
  ) => Effect.Effect<OrchestrationV2AppThread | undefined>;
  readonly targetThread: OrchestrationV2AppThread;
  readonly senderThreadId: ThreadId;
  readonly environmentId?: string | undefined;
  readonly forAuthority?: true;
  readonly path?: string | undefined;
}) {
  if (input.senderThreadId === input.targetThread.id) return true;
  const sender = yield* input.getThread(input.senderThreadId);
  if (
    sender === undefined ||
    (sender.ownerSubject ?? null) !== (input.targetThread.ownerSubject ?? null)
  ) {
    return false;
  }
  let senderParent: OrchestrationV2AppThread | undefined;
  if (localSubagent(sender)) {
    const senderParentId = sender.lineage.parentThreadId;
    if (senderParentId === null) return false;
    senderParent =
      senderParentId === input.targetThread.id
        ? input.targetThread
        : yield* input.getThread(senderParentId);
  }
  if (input.forAuthority) {
    return eligibleForOwnerLibrary(sender) && eligibleParentForOwnerLibrary(sender, senderParent);
  }
  return eligibleOwnerThread(sender, input.environmentId, senderParent, input.path);
});

/** Returns true when a triggering message must withhold the thread owner's library. */
export function messageExcludesOwnerLibrary(
  thread: Pick<OrchestrationV2AppThread, "ownerSubject" | "linkOrigin">,
  message: Pick<
    OrchestrationV2ConversationMessage,
    | "createdBy"
    | "linkedSender"
    | "senderSubject"
    | "senderThreadId"
    | "scheduledTaskId"
    | "notification"
    | "workContext"
    | "context"
  >,
): boolean {
  if (
    message.context?.guest !== undefined ||
    message.workContext !== undefined ||
    message.context?.excludePersonalGuidance === true
  ) {
    return true;
  }
  // A local sender thread is gated by `eligibleSenderThread`. Without one, the message came from
  // a linked environment, which speaks for this user only in a full-access link's work.
  if (
    (message.linkedSender !== undefined || message.context?.senderLinkId !== undefined) &&
    message.senderThreadId === undefined &&
    (!ownerLink(thread) ||
      (message.context?.senderLinkId !== undefined &&
        message.context.senderLinkId !== thread.linkOrigin?.sessionId))
  ) {
    return true;
  }
  if (message.senderSubject !== undefined && message.senderSubject !== thread.ownerSubject) {
    return true;
  }
  // On an OIDC person's thread, a direct human message from the environment owner carries no
  // senderSubject; never pull another person's library for a message they didn't send.
  if (
    thread.ownerSubject != null &&
    message.createdBy === "user" &&
    message.senderThreadId === undefined &&
    message.scheduledTaskId === undefined &&
    message.notification === undefined &&
    message.senderSubject !== thread.ownerSubject
  ) {
    return true;
  }
  return false;
}

/** Space membership controls guidance, independently of who may join the running turn. */
export interface TurnAuthority {
  readonly ownerSubject: string | null;
  readonly sender: string;
  readonly privateOwner: boolean;
}

export const turnAuthority = Effect.fnUntraced(function* (
  thread: OrchestrationV2AppThread,
  message: Parameters<typeof messageExcludesOwnerLibrary>[1],
  getThread: (id: ThreadId) => Effect.Effect<OrchestrationV2AppThread | undefined>,
) {
  if (thread.applicationAgent || message.context?.guest) return;
  const { senderThreadId, linkedSender, workContext, senderSubject } = message;
  const ownerSubject = thread.ownerSubject ?? null;
  const linkId = message.context?.senderLinkId;
  let privateOwner =
    eligibleForOwnerLibrary(thread) && !messageExcludesOwnerLibrary(thread, message);
  if (privateOwner && localSubagent(thread)) {
    const parentId = thread.lineage.parentThreadId;
    privateOwner =
      parentId !== null && eligibleParentForOwnerLibrary(thread, yield* getThread(parentId));
  }
  let sender: string;
  if (workContext) {
    sender = JSON.stringify(["work", workContext.agentId, workContext.sessionId]);
  } else if (senderThreadId !== undefined) {
    if (privateOwner) {
      privateOwner = yield* eligibleSenderThread({
        getThread,
        targetThread: thread,
        senderThreadId,
        forAuthority: true,
      });
    }
    sender = privateOwner ? "owner" : JSON.stringify(["thread", senderThreadId]);
  } else if (linkId !== undefined || linkedSender !== undefined) {
    // Peer-supplied names are scoped to the authenticated link. Titles can change mid-turn.
    sender = JSON.stringify(["link", linkId, linkedSender?.environmentId, linkedSender?.threadId]);
  } else if (senderSubject !== undefined && senderSubject !== ownerSubject) {
    sender = JSON.stringify(["person", senderSubject]);
  } else if (message.context?.excludePersonalGuidance && message.createdBy !== "user") {
    return;
  } else {
    sender =
      message.createdBy === "user" &&
      ownerSubject !== null &&
      !senderSubject &&
      !message.scheduledTaskId &&
      !message.notification
        ? "environment-owner"
        : "owner";
  }
  return { ownerSubject, sender, privateOwner } satisfies TurnAuthority;
});

export const privateConversation = (thread: OrchestrationV2AppThread) =>
  (!requiresThread || thread.ownerSubject == null) &&
  !isMaintenanceThread(thread) &&
  !thread.applicationAgent &&
  !thread.guestShare &&
  !thread.sharedWith?.length &&
  !thread.linkOrigin &&
  thread.delegatedFrom == null &&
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

/**
 * Antigravity carries the owner's instructions in its session system prompt. agy keeps the one a
 * session opened with and appends a different one on resume, so its native sessions are keyed by
 * their digest: other instructions open a fresh session instead of resuming one.
 */
export const keysHistoryByOwnerInstructions = (driver: string | undefined) =>
  driver === "antigravity";

export const ownerInstructionsRevision = (ownerInstructions: string | undefined) =>
  ownerInstructions
    ? `owner-instructions:${NodeCrypto.createHash("sha256").update(ownerInstructions).digest("base64url")}`
    : undefined;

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

export const OWNER_SKILL_READ_MAX_BYTES = 64 * 1024;
export const OWNER_SKILL_TURN_MAX_BYTES = 256 * 1024;
export const OWNER_LIBRARY_CATALOG_MAX_SKILLS = 200;
export const OWNER_LIBRARY_CATALOG_MAX_BYTES = 32 * 1024;
export const OWNER_LIBRARY_RULES_MAX_BYTES = 128 * 1024;
export const OWNER_LIBRARY_NAME_MAX_CHARS = 160;
export const OWNER_LIBRARY_PURPOSE_MAX_CHARS = 1_024;

export interface OwnerLibrarySkillSummary {
  readonly name: string;
  readonly purpose: string;
  readonly invocation?: "auto" | "explicit" | undefined;
}

export interface OwnerLibrarySnapshotPayload {
  readonly revision: string;
  readonly rules: string;
  readonly skills: ReadonlyArray<OwnerLibrarySkillSummary>;
}

function truncateUtf8(text: string, maxBytes: number): string {
  if (Buffer.byteLength(text, "utf8") <= maxBytes) return text;
  let out = "";
  let bytes = 0;
  for (const char of text) {
    const size = Buffer.byteLength(char, "utf8");
    if (bytes + size > maxBytes) break;
    out += char;
    bytes += size;
  }
  return out;
}

/** Sanitize an owner library snapshot so one malformed entry never drops the whole library. */
export function parseOwnerLibrarySnapshot(raw: unknown): {
  readonly snapshot?: OwnerLibrarySnapshotPayload;
  readonly warnings: ReadonlyArray<string>;
} {
  const warnings: string[] = [];
  if (raw === null || typeof raw !== "object" || Array.isArray(raw)) {
    return { warnings: ["Owner library snapshot must be an object."] };
  }
  const record = raw as Record<string, unknown>;
  const revision = typeof record.revision === "string" ? record.revision.trim() : "";
  if (revision.length === 0 || revision.length > 256) {
    return { warnings: ["Owner library snapshot has an invalid revision."] };
  }
  if (typeof record.rules !== "string") {
    return { warnings: ["Owner library snapshot has non-string rules."] };
  }
  let rules = record.rules;
  if (Buffer.byteLength(rules, "utf8") > OWNER_LIBRARY_RULES_MAX_BYTES) {
    rules = truncateUtf8(rules, OWNER_LIBRARY_RULES_MAX_BYTES);
    warnings.push(
      `Owner library rules exceeded ${OWNER_LIBRARY_RULES_MAX_BYTES} bytes and were truncated.`,
    );
  }
  if (!Array.isArray(record.skills)) {
    return { warnings: ["Owner library snapshot has non-array skills."] };
  }
  const skills: OwnerLibrarySkillSummary[] = [];
  const seen = new Set<string>();
  for (let index = 0; index < record.skills.length; index++) {
    if (skills.length >= OWNER_LIBRARY_CATALOG_MAX_SKILLS) {
      warnings.push(
        `Owner library skill catalog exceeded ${OWNER_LIBRARY_CATALOG_MAX_SKILLS} skills; ${record.skills.length - index} omitted.`,
      );
      break;
    }
    const item = record.skills[index];
    if (item === null || typeof item !== "object" || Array.isArray(item)) {
      warnings.push(`Dropped malformed owner library skill entry at index ${index}.`);
      continue;
    }
    const candidate = item as Record<string, unknown>;
    const name = typeof candidate.name === "string" ? candidate.name.trim() : "";
    if (name.length === 0 || name.length > OWNER_LIBRARY_NAME_MAX_CHARS) {
      warnings.push(`Dropped owner library skill at index ${index} with invalid name.`);
      continue;
    }
    if (seen.has(name)) {
      warnings.push(`Dropped duplicate owner library skill "${name}".`);
      continue;
    }
    const rawPurpose = typeof candidate.purpose === "string" ? candidate.purpose.trim() : "";
    if (rawPurpose.length === 0) {
      warnings.push(`Dropped owner library skill "${name}" with empty purpose.`);
      continue;
    }
    let purpose = rawPurpose;
    if (purpose.length > OWNER_LIBRARY_PURPOSE_MAX_CHARS) {
      purpose = purpose.slice(0, OWNER_LIBRARY_PURPOSE_MAX_CHARS);
      warnings.push(
        `Truncated purpose for owner library skill "${name}" to ${OWNER_LIBRARY_PURPOSE_MAX_CHARS} characters.`,
      );
    }
    let invocation: "auto" | "explicit" | undefined;
    if (candidate.invocation === "auto" || candidate.invocation === "explicit") {
      invocation = candidate.invocation;
    } else if (candidate.invocation !== undefined) {
      warnings.push(
        `Ignored invalid invocation mode on owner library skill "${name}"; defaulting to auto.`,
      );
    }
    seen.add(name);
    skills.push({
      name,
      purpose,
      ...(invocation === undefined ? {} : { invocation }),
    });
  }
  return {
    snapshot: { revision, rules, skills },
    warnings,
  };
}

export function renderOwnerLibrary(snapshot: OwnerLibrarySnapshotPayload): {
  readonly text: string | undefined;
  readonly skills: ReadonlyArray<string>;
  readonly truncatedSkills: number;
} {
  const sections: string[] = [];
  const rules = snapshot.rules.trim();
  if (rules.length > 0) sections.push(rules);
  const listedSkills: string[] = [];
  let truncatedSkills = 0;
  if (snapshot.skills.length > 0) {
    const header =
      "## Available Skills\n" +
      'Call the `read_skill` tool with `{ "skill": "<name>" }` (and optional `"path"` for files inside the skill directory) when a task matches a skill. Skills marked `[explicit]` should only be used when the user explicitly requests them.';
    const lines: string[] = [header];
    let catalogBytes = Buffer.byteLength(header, "utf8");
    const uniqueSkills = new Set<string>();
    for (const skill of snapshot.skills) {
      if (uniqueSkills.has(skill.name)) continue;
      uniqueSkills.add(skill.name);
      const tag = skill.invocation === "explicit" ? " [explicit]" : "";
      const line = `- \`${skill.name}\`${tag} — ${skill.purpose}`;
      const lineBytes = Buffer.byteLength(line, "utf8") + 1;
      if (catalogBytes + lineBytes > OWNER_LIBRARY_CATALOG_MAX_BYTES) {
        truncatedSkills++;
        continue;
      }
      catalogBytes += lineBytes;
      lines.push(line);
      listedSkills.push(skill.name);
    }
    if (listedSkills.length > 0) sections.push(lines.join("\n"));
  }
  const text = sections.join("\n\n").trim();
  return {
    text: text.length > 0 ? text : undefined,
    skills: listedSkills,
    truncatedSkills,
  };
}

type Preview = Pick<GuidanceEntry, "kind" | "name"> &
  Partial<Pick<GuidanceEntry, "instructions" | "purpose">>;
function render(_driver: string, entries: readonly Preview[]) {
  if (entries.length === 0) return "";
  const lines = ["Personal guidance for this turn replaces earlier personal guidance."];
  for (const entry of entries) {
    if (entry.kind === "instruction") lines.push(`## ${entry.name}\n${entry.instructions}`);
  }
  const skills = entries.filter((entry) => entry.kind === "skill");
  if (skills.length) {
    lines.push(
      `For a matching skill, call the \`read_skill\` tool on server "${T3_MCP_SERVER_NAME}" with \`{ "skill": "<name>" }\` to read its Markdown steps.`,
      skills.map(({ name, purpose }) => `- ${name} — ${purpose}`).join("\n"),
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

export const APPLICATION_FRESH_CONTEXT_MAX_BYTES = 64_000;
export const APPLICATION_WARM_TAIL_MAX_BYTES = 2_048;

// Resolve only when the adapter is about to send this turn. A lost connection or a
// changed grant must never fall back to a previous run's preview or procedure.
export const privateContext = Effect.fnUntraced(function* (
  mode: "application" | "work",
  driver: string,
  revision: string,
  request: (
    driver: string,
    entryId?: string,
    path?: string,
    sessionState?: "fresh" | "warm",
  ) => Effect.Effect<Schema.Json, string>,
  sessionState?: "fresh" | "warm",
) {
  const result = yield* request(driver, undefined, undefined, sessionState);
  if (mode === "application") {
    let context: string;
    let messageTail = "";
    if (typeof result === "string") {
      context = result;
    } else if (result !== null && typeof result === "object" && !Array.isArray(result)) {
      const record = result as Record<string, unknown>;
      if (
        (record.context !== undefined && typeof record.context !== "string") ||
        (record.messageTail !== undefined && typeof record.messageTail !== "string")
      ) {
        return yield* Effect.fail("Invalid turn context.");
      }
      context = typeof record.context === "string" ? record.context : "";
      messageTail = typeof record.messageTail === "string" ? record.messageTail : "";
    } else {
      return yield* Effect.fail("Invalid turn context.");
    }
    if (sessionState === "warm") {
      messageTail = truncateUtf8(messageTail, APPLICATION_WARM_TAIL_MAX_BYTES);
      const remaining = Math.max(
        0,
        APPLICATION_WARM_TAIL_MAX_BYTES - Buffer.byteLength(messageTail, "utf8"),
      );
      context = truncateUtf8(context, remaining);
    } else if (
      Buffer.byteLength(context, "utf8") > APPLICATION_FRESH_CONTEXT_MAX_BYTES ||
      Buffer.byteLength(messageTail, "utf8") > APPLICATION_WARM_TAIL_MAX_BYTES
    ) {
      return yield* Effect.fail("Invalid turn context.");
    }
    return {
      revision,
      preview: context,
      ...(messageTail ? { messageTail } : {}),
      ...(sessionState === "warm" ? { warmTail: true as const } : {}),
      skills: [] as string[],
      readSkill: () => undefined,
    };
  }
  if (mode !== "work" || !sharedEntries(result)) return yield* Effect.fail("Invalid turn context.");
  if (!result.length) return undefined;
  if (!supportsDriver(driver)) return yield* Effect.fail("Unsupported recipient.");
  const skills = new Map<string, string>();
  for (const entry of result) {
    if (entry.kind !== "skill") continue;
    if (skills.has(entry.name)) {
      yield* Effect.logWarning("Ignored duplicate skill name in remote work context.", {
        name: entry.name,
      });
      continue;
    }
    skills.set(entry.name, entry.id);
  }
  return {
    revision,
    remote: true as const,
    preview: render(driver, result),
    skills: [...skills.keys()],
    readSkill: (skill: string, path?: string) => {
      if (path !== undefined && path !== "SKILL.md") {
        return Effect.fail("Skill sub-paths are not supported for remote lending.");
      }
      const key = skills.get(skill);
      if (!key) return undefined;
      return request(driver, key).pipe(
        Effect.flatMap((value) =>
          typeof value === "string" && Buffer.byteLength(value, "utf8") <= OWNER_SKILL_READ_MAX_BYTES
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

export const isOwnLocalRevision = Effect.fn("LocalGuidance.isOwnLocalRevision")(function* (
  sql: SqlClient.SqlClient,
  owner: string | null,
  instanceId: ProviderInstanceId,
  driver: string,
  revision: string,
) {
  const [row] = yield* sql<{ ok: number }>`
    SELECT 1 AS ok FROM local_guidance
    WHERE owner = ${owner ?? ""} AND driver = ${driver} AND instance_id = ${instanceId} AND revision = ${revision}
    LIMIT 1
  `.pipe(Effect.mapError(storageError));
  return row !== undefined;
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
  const skills = new Map<string, string>();
  for (const entry of entries) {
    if (entry.kind === "skill" && !skills.has(entry.name)) skills.set(entry.name, entry.instructions);
  }
  return {
    revision,
    preview: render(driver, entries),
    skills: [...skills.keys()],
    readSkill: (skill: string) => skills.get(skill),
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
