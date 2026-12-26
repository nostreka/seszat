import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { assert, it } from "@effect/vitest";
import {
  AuthPersonClientScopes,
  AuthStandardClientScopes,
  EnvironmentId,
  ProviderInstanceId,
  ScheduledTaskId,
  ThreadId,
  type OrchestrationV2AppThread,
} from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ApplicationAgents from "./ApplicationAgents.ts";
import * as Guidance from "./LocalGuidance.ts";
import {
  claudeEffectiveQueryPolicyKey,
  makeClaudeQueryOptions,
} from "./Adapters/ClaudeAdapter.ts";
import {
  CODEX_ADDITIONAL_CONTEXT_VALUE_MAX_BYTES,
  codexOwnerInstructionsContext,
  OWNER_INSTRUCTIONS_SUPERSEDE_HEADER,
} from "../provider/CodexDeveloperInstructions.ts";

// Conversation scopes alone must never expose an owner’s guidance to a paired device or service.
it("distinguishes an owner session from a grant with the same conversation scopes", () => {
  const local = {
    method: "bearer-access-token",
    subject: "local-owner",
    scopes: AuthPersonClientScopes,
  } as const;
  assert.isNull(Guidance.sessionOwner(local, null, false));
  assert.isUndefined(
    Guidance.sessionOwner({ ...local, scopes: ["orchestration:read"] }, null, false),
  );
  for (const subject of ["one-time-token", "cli-issued-session", "mcp-client"]) {
    assert.isUndefined(Guidance.sessionOwner({ ...local, subject }, null, false));
  }
  const account = { ...local, subject: "oidc:member" };
  assert.equal(Guidance.sessionOwner(account, "member", true), "member");
  assert.isUndefined(Guidance.sessionOwner(account, "member", false));
  assert.isNull(
    Guidance.sessionOwner(
      { ...local, subject: "oidc:owner", scopes: AuthStandardClientScopes },
      null,
      false,
    ),
  );
});

// A moved thread must immediately lose access, even if a stale client keeps using the same ID.
it("checks personal thread membership against the current host and fails closed", () => {
  const dir = mkdtempSync(join(tmpdir(), "guidance-"));
  const path = join(dir, "scope.sqlite");
  const eligible = () => Guidance.personalThread("home", "thread", path);
  try {
    assert.isFalse(eligible());
    const db = new DatabaseSync(path);
    try {
      assert.isFalse(eligible());
      db.exec(`CREATE TABLE seszat_personal_threads(environment_id, thread_id);
        INSERT INTO seszat_personal_threads VALUES ('other','thread'), ('home','unrelated')`);
      assert.isFalse(eligible());
      db.exec(`INSERT INTO seszat_personal_threads VALUES ('home','thread')`);
      assert.isTrue(eligible());
      db.exec(`DELETE FROM seszat_personal_threads WHERE environment_id='home'`);
      assert.isFalse(eligible());
    } finally {
      db.close();
    }
  } finally {
    rmSync(dir, { recursive: true });
  }
});

// A saved procedure must not leak into previews, another library or a different turn via a stale URI.
it.effect("keeps a skill private to its owner, instance and requesting turn", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const instanceId = ProviderInstanceId.make("codex");
    assert.isUndefined(yield* Guidance.forTurn(sql, null, instanceId, "codex"));
    const skill = {
      instanceId,
      kind: "skill",
      name: "check",
      purpose: "Verify a draft",
      action: "save",
      instructions: "First version",
    } as const;
    const saved = yield* Guidance.edit(sql, null, skill, "codex");
    assert.include(saved.preview, skill.purpose);
    assert.notInclude(saved.preview, skill.instructions);
    assert.deepEqual((yield* Guidance.read(sql, "member", instanceId, "codex")).entries, []);
    assert.deepEqual(
      (yield* Guidance.read(sql, null, ProviderInstanceId.make("second"), "codex")).entries,
      [],
    );
    const first = yield* Guidance.forTurn(sql, null, instanceId, "codex");
    yield* Guidance.edit(sql, null, skill, "codex");
    assert.equal(
      (yield* Guidance.forTurn(sql, null, instanceId, "codex"))?.preview,
      first?.preview,
    );
    yield* Guidance.edit(sql, null, { ...skill, instructions: "Second version" }, "codex");
    const second = yield* Guidance.forTurn(sql, null, instanceId, "codex");
    if (!first || !second) throw new Error("Missing guidance");
    assert.include(first.preview, "read_skill");
    assert.notInclude(first.preview, "seszat://guidance/");
    assert.equal(first.readSkill(skill.name), skill.instructions);
    assert.equal(second.readSkill(skill.name), "Second version");
    assert.isUndefined(first.readSkill("unknown"));
    const nativeId = crypto.randomUUID();
    yield* Guidance.bindNative(sql, nativeId, first.revision);
    yield* Guidance.edit(sql, null, { ...skill, action: "remove" }, "codex");
    assert.isUndefined(yield* Guidance.forTurn(sql, null, instanceId, "codex"));
    assert.equal(yield* Guidance.nativeRevision(sql, nativeId), first.revision);
    assert.isTrue(
      yield* Effect.isFailure(Guidance.bindNative(sql, nativeId.toUpperCase(), undefined)),
    );
    assert.isTrue(
      yield* Effect.isFailure(
        Guidance.bindNative(sql, nativeId.replaceAll("-", ""), second.revision),
      ),
    );
  }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

// Reusing an instance name or resuming after revocation must never disclose Claude’s private context.
it.effect("offers Claude only the selected instructions and an on-demand skill for this turn", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const instanceId = ProviderInstanceId.make("office");
    const driver = "claudeAgent";
    const instruction = {
      instanceId,
      action: "save",
      kind: "instruction",
      name: "Unit",
      instructions: "Use EUR",
    } as const;
    const skill = {
      instanceId,
      action: "save",
      kind: "skill",
      name: "Quote",
      purpose: "Compare offers",
      instructions: "**Check VAT**",
    } as const;
    yield* Guidance.edit(sql, null, instruction, driver);
    yield* Guidance.edit(sql, null, skill, driver);
    assert.isUndefined(yield* Guidance.forTurn(sql, null, instanceId, "codex"));
    assert.isUndefined(yield* Guidance.forTurn(sql, "other", instanceId, driver));
    assert.isUndefined(
      yield* Guidance.forTurn(sql, null, ProviderInstanceId.make("other"), driver),
    );
    const turn = yield* Guidance.forTurn(sql, null, instanceId, driver);
    if (!turn) throw new Error("Missing Claude guidance");
    const nativeThreadId = crypto.randomUUID();
    yield* Guidance.bindNative(sql, nativeThreadId, turn.revision);
    const isPrivate = yield* Guidance.privateSessions(sql, [
      nativeThreadId.toUpperCase(),
      "ordinary",
    ]);
    assert.isTrue(isPrivate(nativeThreadId));
    assert.isFalse(isPrivate("ordinary"));
    const options = makeClaudeQueryOptions({
      nativeThreadId,
      modelSelection: { instanceId, model: "claude-opus-4-6" },
      cwd: null,
      resume: false,
      guidancePreview: turn.preview,
    });
    const hook = options.hooks?.UserPromptSubmit?.[0]?.hooks[0];
    if (!hook) throw new Error("No Claude prompt hook");
    const payload = yield* Effect.promise(() =>
      hook(
        {
          hook_event_name: "UserPromptSubmit",
          source: "sdk",
          session_id: nativeThreadId,
          transcript_path: "",
          cwd: "",
          prompt: "Compare",
        },
        undefined,
        { signal: new AbortController().signal },
      ),
    );
    const context = JSON.stringify(payload);
    assert.include(context, instruction.instructions);
    assert.include(context, skill.purpose);
    assert.include(context, "read_skill");
    assert.notInclude(context, skill.instructions);
    yield* Guidance.edit(sql, null, { ...skill, instructions: "Check dates" }, driver);
    assert.equal(turn.readSkill(skill.name), skill.instructions);
    const next = yield* Guidance.forTurn(sql, null, instanceId, driver);
    assert.equal(next?.readSkill(skill.name), "Check dates");
    assert.isTrue(
      yield* Effect.isFailure(Guidance.bindNative(sql, nativeThreadId, next?.revision)),
    );
    yield* Guidance.edit(sql, null, { ...instruction, action: "remove" }, driver);
    yield* Guidance.edit(sql, null, { ...skill, action: "remove" }, driver);
    assert.isUndefined(yield* Guidance.forTurn(sql, null, instanceId, driver));
    assert.isTrue(yield* Effect.isFailure(Guidance.bindNative(sql, nativeThreadId, undefined)));
  }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);

// A work preview must not preload a procedure or outlive the grant authorizing its next read.
it.effect("checks work skills on demand against the original live source", () =>
  Effect.gen(function* () {
    let granted = true;
    const context = yield* Guidance.privateContext(
      "work",
      "claudeAgent",
      crypto.randomUUID(),
      (driver, id) => {
        assert.equal(driver, "claudeAgent");
        if (!id)
          return Effect.succeed([{ kind: "skill", name: "offer", purpose: "Compare", id: "key" }]);
        assert.equal(id, "key");
        return granted ? Effect.succeed("Check dates") : Effect.fail("Revoked");
      },
    );
    if (!context) throw new Error("Missing work context");
    assert.include(context.preview, "read_skill");
    assert.notInclude(context.preview, "seszat://guidance/");
    assert.notInclude(context.preview, "Check dates");
    assert.deepEqual(context.skills, ["offer"]);
    assert.isUndefined(context.readSkill("key"));
    assert.equal(yield* context.readSkill("offer")!, "Check dates");
    granted = false;
    assert.isTrue(yield* Effect.isFailure(context.readSkill("offer")!));
  }),
);

// Large owner libraries must split into <= 4,000 B Codex chunks keeping application authority and deterministic supersede headers.
it("splits large owner instructions for Codex with application authority and deterministic supersede headers", () => {
  const large = Array.from({ length: 120 }, (_, i) => `Rule ${i + 1}: ${"ż".repeat(40)}`).join(
    "\n",
  );
  const first = codexOwnerInstructionsContext(large, { dynamic: true });
  const keys = Object.keys(first);
  assert.isAbove(keys.length, 1);
  for (const key of keys) {
    assert.equal(first[key]!.kind, "application");
    assert.isAtMost(
      Buffer.byteLength(first[key]!.value, "utf8"),
      CODEX_ADDITIONAL_CONTEXT_VALUE_MAX_BYTES,
    );
  }
  assert.include(first[keys[0]!]!.value, OWNER_INSTRUCTIONS_SUPERSEDE_HEADER);
  // Deleting tail rules must change every active chunk's tag so Codex replaces all earlier chunks cleanly.
  const shrunk = codexOwnerInstructionsContext(large.split("\n").slice(0, 80).join("\n"), {
    dynamic: true,
  });
  assert.notEqual(shrunk[Object.keys(shrunk)[0]!]!.value, first[keys[0]!]!.value);
  const single = codexOwnerInstructionsContext("Updated rule.", { dynamic: true });
  assert.equal(single.owner_instructions?.kind, "application");
  assert.include(single.owner_instructions?.value ?? "", OWNER_INSTRUCTIONS_SUPERSEDE_HEADER);
  assert.include(single.owner_instructions?.value ?? "", "Updated rule.");
  // Cleared dynamic library emits a constant supersede notice, whereas static undefined emits nothing.
  const cleared = codexOwnerInstructionsContext(undefined, { dynamic: true });
  assert.include(cleared.owner_instructions?.value ?? "", "No standing owner instructions");
  assert.deepEqual(codexOwnerInstructionsContext(undefined), {});
});

// Claude must reopen via resume when owner instructions change and pass owner rules to native subagents.
it("hashes ownerInstructions into Claude query policy key and injects them into SubagentStart", async () => {
  const basePolicy = {
    permissionMode: "default" as const,
    installPermissionCallback: false,
  };
  const keyA = claudeEffectiveQueryPolicyKey(basePolicy, {}, undefined, "Rule A");
  const keyB = claudeEffectiveQueryPolicyKey(basePolicy, {}, undefined, "Rule B");
  assert.notEqual(keyA, keyB);
  const options = makeClaudeQueryOptions({
    nativeThreadId: crypto.randomUUID(),
    modelSelection: { instanceId: ProviderInstanceId.make("claude"), model: "claude-opus-4-6" },
    cwd: null,
    resume: false,
    ownerInstructions: "Standing owner rule",
  });
  // Opting out of Claude Code's default Turn-1 systemPrompt recording ensures resume applies updated rules.
  assert.isObject(options.systemPrompt);
  assert.equal(
    typeof options.systemPrompt === "object" &&
      !Array.isArray(options.systemPrompt) &&
      options.systemPrompt.type === "preset"
      ? options.systemPrompt.snapshot
      : undefined,
    false,
  );
  const subagentHook = options.hooks?.SubagentStart?.[0]?.hooks[0];
  if (!subagentHook) throw new Error("Expected SubagentStart hook for ownerInstructions");
  const payload = await subagentHook(
    {
      hook_event_name: "SubagentStart",
      session_id: "sess",
      transcript_path: "",
      cwd: "",
      agent_id: "sub-1",
      agent_type: "general",
    },
    undefined,
    { signal: new AbortController().signal },
  );
  assert.include(JSON.stringify(payload), "Standing owner rule");
});

// One malformed or long-purpose skill entry must not silently drop valid rules and skills.
it("sanitizes owner library snapshots per entry and supports 1024-char skill purposes", () => {
  const longPurpose = "p".repeat(1_024);
  const parsed = Guidance.parseOwnerLibrarySnapshot({
    revision: "rev-2",
    rules: "Keep answers brief.",
    skills: [
      { name: "valid", purpose: longPurpose },
      { name: "", purpose: "missing name" },
      { name: "oversized-purpose", purpose: "q".repeat(1_200), invocation: "bogus" },
      { name: "valid", purpose: "duplicate" },
    ],
  });
  assert.isDefined(parsed.snapshot);
  assert.equal(parsed.snapshot!.rules, "Keep answers brief.");
  assert.deepEqual(
    parsed.snapshot!.skills.map((s) => s.name),
    ["valid", "oversized-purpose"],
  );
  assert.equal(parsed.snapshot!.skills[0]!.purpose.length, 1_024);
  assert.equal(parsed.snapshot!.skills[1]!.purpose.length, 1_024);
  assert.isAbove(parsed.warnings.length, 0);
  const compiled = Guidance.renderOwnerLibrary({
    revision: "rev-1",
    rules: "Always respond in Polish.",
    skills: [
      { name: "planning", purpose: "Design changes before coding." },
      { name: "prepare-repo", purpose: "Onboard a repo.", invocation: "explicit" },
    ],
  });
  assert.include(compiled.text ?? "", "Always respond in Polish.");
  assert.include(compiled.text ?? "", "read_skill");
  assert.include(compiled.text ?? "", "`planning` — Design changes before coding.");
  assert.include(compiled.text ?? "", "`prepare-repo` [explicit] — Onboard a repo.");
  assert.deepEqual(compiled.skills, ["planning", "prepare-repo"]);
  assert.equal(compiled.truncatedSkills, 0);
});

// Personal-threads scoping and origin gates must protect non-personal Spaces and cross-person turns including subagents.
it("enforces personal-threads DB membership for owner threads/subagents and blocks env-owner writes into another person's thread", () => {
  const dir = mkdtempSync(join(tmpdir(), "seszat-owner-scope-"));
  const path = join(dir, "tet.sqlite");
  try {
    const db = new DatabaseSync(path);
    try {
      db.exec(`CREATE TABLE seszat_personal_threads(environment_id, thread_id);
        INSERT INTO seszat_personal_threads VALUES ('home', 'thread:personal')`);
    } finally {
      db.close();
    }
    const baseThread = (
      id: string,
      overrides: Partial<OrchestrationV2AppThread> = {},
    ): OrchestrationV2AppThread =>
      ({
        id: ThreadId.make(id),
        ownerSubject: null,
        deletedAt: null,
        archivedAt: null,
        lineage: {
          rootThreadId: ThreadId.make(id),
          parentThreadId: null,
          relationshipToParent: null,
        },
        ...overrides,
      }) as unknown as OrchestrationV2AppThread;

    const personal = baseThread("thread:personal");
    const nonPersonal = baseThread("thread:family");
    const subagentOfPersonal = baseThread("thread:child-1", {
      lineage: {
        rootThreadId: personal.id,
        parentThreadId: personal.id,
        relationshipToParent: "subagent",
      },
    });
    const subagentOfNonPersonal = baseThread("thread:child-2", {
      lineage: {
        rootThreadId: nonPersonal.id,
        parentThreadId: nonPersonal.id,
        relationshipToParent: "subagent",
      },
    });

    assert.isTrue(Guidance.eligibleOwnerThread(personal, "home", undefined, path));
    assert.isFalse(Guidance.eligibleOwnerThread(nonPersonal, "home", undefined, path));
    assert.isTrue(Guidance.eligibleOwnerThread(subagentOfPersonal, "home", personal, path));
    assert.isFalse(Guidance.eligibleOwnerThread(subagentOfNonPersonal, "home", nonPersonal, path));

    const threadMap = new Map<ThreadId, OrchestrationV2AppThread>([
      [personal.id, personal],
      [nonPersonal.id, nonPersonal],
      [subagentOfPersonal.id, subagentOfPersonal],
      [subagentOfNonPersonal.id, subagentOfNonPersonal],
    ]);
    const getThread = (id: ThreadId) => Effect.succeed(threadMap.get(id));
    assert.isFalse(
      Effect.runSync(
        Guidance.eligibleSenderThread({
          getThread,
          targetThread: personal,
          senderThreadId: nonPersonal.id,
          environmentId: "home",
          path,
        }),
      ),
    );
    assert.isTrue(
      Effect.runSync(
        Guidance.eligibleSenderThread({
          getThread,
          targetThread: subagentOfPersonal,
          senderThreadId: personal.id,
          environmentId: "home",
          path,
        }),
      ),
    );

    // Environment owner (no senderSubject) sending into another OIDC person's thread must not pull their library.
    const dadsThread = { ownerSubject: "krzysztof" };
    assert.isTrue(
      Guidance.messageExcludesOwnerLibrary(dadsThread, {
        createdBy: "user",
        senderSubject: undefined,
      }),
    );
    assert.isFalse(
      Guidance.messageExcludesOwnerLibrary(dadsThread, {
        createdBy: "user",
        senderSubject: "krzysztof",
      }),
    );
    // A local MCP client without a caller thread acts for the environment owner.
    const client = { createdBy: "agent", creationSource: "mcp" } as const;
    assert.notEqual(Guidance.turnSender(dadsThread, client), "owner");
    assert.isTrue(Guidance.messageExcludesOwnerLibrary(dadsThread, client));
    // Wake runs on Dad's thread have no senderSubject and remain eligible.
    assert.isFalse(
      Guidance.messageExcludesOwnerLibrary(dadsThread, {
        createdBy: "agent",
        senderSubject: undefined,
      }),
    );
    // Scheduled tasks on another person's thread get that person's library only when they own the task.
    const scheduledTaskId = ScheduledTaskId.make("scheduled-task:1");
    assert.isTrue(
      Guidance.messageExcludesOwnerLibrary(dadsThread, {
        createdBy: "user",
        creationSource: "web",
        scheduledTaskId,
        senderSubject: undefined,
      }),
    );
    assert.isTrue(
      Guidance.messageExcludesOwnerLibrary(dadsThread, {
        createdBy: "agent",
        creationSource: "web",
        scheduledTaskId,
        senderSubject: undefined,
      }),
    );
    assert.isTrue(
      Guidance.messageExcludesOwnerLibrary(dadsThread, {
        createdBy: "agent",
        creationSource: "mcp",
        scheduledTaskId,
        senderSubject: undefined,
      }),
    );
    assert.isTrue(
      Guidance.messageExcludesOwnerLibrary(dadsThread, {
        createdBy: "user",
        creationSource: "web",
        scheduledTaskId,
        senderSubject: "anna",
      }),
    );
    assert.isFalse(
      Guidance.messageExcludesOwnerLibrary(dadsThread, {
        createdBy: "user",
        creationSource: "web",
        scheduledTaskId,
        senderSubject: "krzysztof",
      }),
    );
    assert.isFalse(
      Guidance.messageExcludesOwnerLibrary(dadsThread, {
        createdBy: "agent",
        creationSource: "mcp",
        scheduledTaskId,
        senderSubject: "krzysztof",
      }),
    );
    assert.isFalse(
      Guidance.messageExcludesOwnerLibrary(
        { ownerSubject: null },
        {
          createdBy: "user",
          creationSource: "web",
          scheduledTaskId,
          senderSubject: undefined,
        },
      ),
    );
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

// Catches the owner's own linked hosts and thread-to-thread sends running with no Rules & Skills at all.
it("gives the owner library to full-access link work and same-owner thread sends only", () => {
  const thread = (overrides: Partial<OrchestrationV2AppThread> = {}) =>
    ({
      id: ThreadId.make("thread:target"),
      ownerSubject: null,
      deletedAt: null,
      archivedAt: null,
      lineage: { rootThreadId: ThreadId.make("thread:target"), parentThreadId: null },
      ...overrides,
    }) as unknown as OrchestrationV2AppThread;
  const link = (access?: "full-access" | "auto") => ({
    linkOrigin: { sessionId: "link-1", label: "Hephaistos", ...(access ? { access } : {}) },
  });
  const full = thread(link("full-access"));
  const fenced = thread(link("auto"));
  const delegatedFrom = {
    environmentId: EnvironmentId.make("hephaistos"),
    threadId: ThreadId.make("thread:parent"),
    title: "Parent",
  };

  assert.isTrue(Guidance.eligibleOwnerThread(full, "draugr"));
  assert.isTrue(
    Guidance.eligibleOwnerThread(thread({ ...link("full-access"), delegatedFrom }), "draugr"),
  );
  assert.isFalse(Guidance.eligibleOwnerThread(fenced, "draugr"));
  assert.isFalse(Guidance.eligibleOwnerThread(thread(link()), "draugr"));
  assert.isFalse(Guidance.eligibleOwnerThread(thread({ delegatedFrom }), "draugr"));

  const linkedSender = { ...delegatedFrom, threadId: ThreadId.make("thread:a"), title: "A" };
  // A local same-owner send carries both fields and is left to `eligibleSenderThread`.
  assert.isFalse(
    Guidance.messageExcludesOwnerLibrary(thread(), {
      createdBy: "agent",
      senderThreadId: ThreadId.make("thread:a"),
      linkedSender,
    }),
  );
  assert.isFalse(Guidance.messageExcludesOwnerLibrary(full, { createdBy: "agent", linkedSender }));
  assert.isTrue(Guidance.messageExcludesOwnerLibrary(fenced, { createdBy: "agent", linkedSender }));
  assert.isTrue(Guidance.messageExcludesOwnerLibrary(thread(), { createdBy: "agent", linkedSender }));

  // A fenced link can still send into its thread after adoption, with or without sender metadata.
  const adopted = thread({
    linkOrigin: { sessionId: "link-1", label: "Hephaistos", access: "auto", adopted: true },
  });
  assert.isFalse(Guidance.eligibleOwnerThread(adopted, "draugr"));
  assert.isTrue(Guidance.messageExcludesOwnerLibrary(adopted, { createdBy: "agent", linkedSender }));
});

// A moved thread's continuation has no session stamp and used to lose the library on its next hop.
it("keeps the library only on descendants of a full-access import", () => {
  const continuation = {
    createdBy: "agent",
    linkedSender: {
      environmentId: EnvironmentId.make("laptop"),
      threadId: ThreadId.make("source"),
      title: "Source",
    },
  } as const;
  const excludes = (access: "full-access" | "auto", senderLinkId?: string) => {
    const sourceSender = Guidance.turnSender(
      { ownerSubject: null, linkOrigin: { access, sessionId: "link", label: "Laptop" } },
      { ...continuation, context: { version: 1, records: [], senderLinkId } },
    );
    return Guidance.messageExcludesOwnerLibrary(
      { ownerSubject: null },
      { createdBy: "agent", context: { version: 1, records: [], sourceSender } },
    );
  };
  assert.isFalse(excludes("full-access"));
  assert.isTrue(excludes("full-access", "other"));
  assert.isTrue(excludes("auto"));
});

// A fenced link may correct its own work, but another session or thread must wait.
it("scopes linked steering to the authenticated session and sender thread", () => {
  const target = { ownerSubject: null };
  const from = (sessionId: string, id = "parent", title = "Remote") =>
    Guidance.turnSender(target, {
      createdBy: "agent",
      linkedSender: {
        environmentId: EnvironmentId.make("other"),
        threadId: ThreadId.make(id),
        title,
      },
      context: { version: 1, records: [], senderLinkId: sessionId },
    });
  const started = from("link");
  assert.deepEqual(from("link", "parent", "Renamed"), started);
  assert.notDeepEqual(from("other"), started);
  assert.notDeepEqual(from("link", "other"), started);
});

// Owner library registration must require an authenticated owner session with no tools or installation key.
it.effect("enforces owner session auth on ApplicationAgents turnContext owner registrations", () =>
  Effect.gen(function* () {
    const apps = yield* ApplicationAgents.ApplicationAgents;
    const noopDispatch = (() => Effect.void) as never;
    const unauthorizedConn = apps.connection("sess-1", null, noopDispatch, undefined);
    assert.isTrue(
      yield* Effect.isFailure(
        Stream.runHead(
          unauthorizedConn.register({
            agentId: "owner-lib",
            instructions: "",
            turnContext: "owner",
            tools: [],
          }),
        ),
      ),
    );
    const ownerConn = apps.connection("sess-2", null, noopDispatch, null);
    assert.isTrue(
      yield* Effect.isFailure(
        Stream.runHead(
          ownerConn.register({
            agentId: "owner-lib-bad-key",
            instructions: "",
            turnContext: "owner",
            tools: [],
            installationKey: Redacted.make("a".repeat(64)),
          }),
        ),
      ),
    );
    assert.isFalse(apps.hasOwnerLibrary(null));
    const ready = yield* Stream.runHead(
      ownerConn.register({
        agentId: "owner-lib",
        instructions: "",
        turnContext: "owner",
        tools: [],
      }),
    );
    assert.equal(ready._tag, "Some");
    assert.isFalse(apps.hasOwnerLibrary(null));
  }).pipe(Effect.provide(ApplicationAgents.layer)),
);

// Application turn context must forward fresh/warm state and enforce the 2 KiB warm tail cap.
it.effect("enforces warm application turn-context state and 2 KiB tail cap", () =>
  Effect.gen(function* () {
    const states: Array<"fresh" | "warm" | undefined> = [];
    const fresh = yield* Guidance.privateContext(
      "application",
      "codex",
      "rev-1",
      (_driver, _entry, _path, state) => {
        states.push(state);
        return Effect.succeed({
          context: "stable-prefix",
          messageTail: "[Local time: 2026-12-18 16:00 CET]",
        });
      },
      "fresh",
    );
    assert.equal(fresh?.preview, "stable-prefix");
    assert.equal(fresh && "messageTail" in fresh ? fresh.messageTail : undefined, "[Local time: 2026-12-18 16:00 CET]");
    assert.equal(fresh && "warmTail" in fresh ? fresh.warmTail : undefined, undefined);

    const warm = yield* Guidance.privateContext(
      "application",
      "codex",
      "rev-2",
      (_driver, _entry, _path, state) => {
        states.push(state);
        return Effect.succeed({
          context: "ą".repeat(2000),
          messageTail: "[Local time: 2026-12-18 16:05 CET]",
        });
      },
      "warm",
    );
    assert.deepEqual(states, ["fresh", "warm"]);
    assert.equal(warm && "warmTail" in warm ? warm.warmTail : undefined, true);
    const totalWarmBytes =
      Buffer.byteLength(warm?.preview ?? "", "utf8") +
      Buffer.byteLength((warm && "messageTail" in warm ? warm.messageTail : "") ?? "", "utf8");
    assert.isAtMost(totalWarmBytes, Guidance.APPLICATION_WARM_TAIL_MAX_BYTES);
  }),
);
