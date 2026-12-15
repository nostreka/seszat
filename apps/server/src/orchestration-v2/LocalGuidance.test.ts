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

// A saved procedure must not leak into previews, another library or a different turn via a stale URI.
it.effect("keeps a skill private to its owner, instance and requesting turn", () =>
  Effect.gen(function* () {
    const sql = yield* SqlClient.SqlClient;
    const instanceId = ProviderInstanceId.make("codex");
    assert.isUndefined(yield* Guidance.forTurn(sql, null, instanceId));
    const skill = {
      instanceId,
      kind: "skill",
      name: "check",
      purpose: "Verify a draft",
      action: "save",
      instructions: "First version",
    } as const;
    const saved = yield* Guidance.edit(sql, null, skill);
    assert.include(saved.preview, skill.purpose);
    assert.notInclude(saved.preview, skill.instructions);
    assert.deepEqual((yield* Guidance.read(sql, "member", instanceId)).entries, []);
    assert.deepEqual(
      (yield* Guidance.read(sql, null, ProviderInstanceId.make("second"))).entries,
      [],
    );
    const skillId = (preview: string) => {
      const id = preview.match(/seszat:\/\/guidance\/([\w-]+)/)?.[1];
      if (!id) throw new Error("Missing skill URI");
      return id;
    };
    const first = yield* Guidance.forTurn(sql, null, instanceId);
    yield* Guidance.edit(sql, null, skill);
    assert.equal((yield* Guidance.forTurn(sql, null, instanceId))?.preview, first?.preview);
    yield* Guidance.edit(sql, null, { ...skill, instructions: "Second version" });
    const second = yield* Guidance.forTurn(sql, null, instanceId);
    if (!first || !second) throw new Error("Missing guidance");
    assert.equal(first.readSkill(skillId(first.preview)), skill.instructions);
    assert.isUndefined(second.readSkill(skillId(first.preview)));
    assert.equal(second.readSkill(skillId(second.preview)), "Second version");
    const nativeId = crypto.randomUUID();
    yield* Guidance.bindNative(sql, nativeId, first.revision);
    yield* Guidance.edit(sql, null, { ...skill, action: "remove" });
    assert.isUndefined(yield* Guidance.forTurn(sql, null, instanceId));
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
