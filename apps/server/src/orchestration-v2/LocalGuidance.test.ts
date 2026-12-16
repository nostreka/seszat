import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { assert, it } from "@effect/vitest";
import {
  AuthPersonClientScopes,
  AuthStandardClientScopes,
  ProviderInstanceId,
} from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as Guidance from "./LocalGuidance.ts";
import { makeClaudeQueryOptions } from "./Adapters/ClaudeAdapterV2.ts";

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
    const skillId = (preview: string) => {
      const id = preview.match(/seszat:\/\/guidance\/([\w-]+)/)?.[1];
      if (!id) throw new Error("Missing skill URI");
      return id;
    };
    const first = yield* Guidance.forTurn(sql, null, instanceId, "codex");
    yield* Guidance.edit(sql, null, skill, "codex");
    assert.equal(
      (yield* Guidance.forTurn(sql, null, instanceId, "codex"))?.preview,
      first?.preview,
    );
    yield* Guidance.edit(sql, null, { ...skill, instructions: "Second version" }, "codex");
    const second = yield* Guidance.forTurn(sql, null, instanceId, "codex");
    if (!first || !second) throw new Error("Missing guidance");
    assert.equal(first.readSkill(skillId(first.preview)), skill.instructions);
    assert.isUndefined(second.readSkill(skillId(first.preview)));
    assert.equal(second.readSkill(skillId(second.preview)), "Second version");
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
    assert.include(context, "ReadMcpResourceTool");
    assert.notInclude(context, skill.instructions);
    const id = context.match(/seszat:\/\/guidance\/([\w-]+)/)?.[1];
    if (!id) throw new Error("No skill reference");
    yield* Guidance.edit(sql, null, { ...skill, instructions: "Check dates" }, driver);
    assert.equal(turn.readSkill(id), skill.instructions);
    const next = yield* Guidance.forTurn(sql, null, instanceId, driver);
    assert.isUndefined(next?.readSkill(id));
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
    assert.notInclude(context.preview, "Check dates");
    const uri = context.preview.match(/seszat:\/\/guidance\/([\w-]+)/)?.[1];
    if (!uri) throw new Error("Missing work resource");
    assert.isUndefined(context.readSkill("key"));
    assert.equal(yield* context.readSkill(uri)!, "Check dates");
    granted = false;
    assert.isTrue(yield* Effect.isFailure(context.readSkill(uri)!));
  }),
);
