import { expect, it } from "@effect/vitest";

import { claudeReadRuleMatcher, claudeReadRulePattern } from "./ClaudeReadRules.ts";

// Catches a Read rule letting the operator open a file Claude itself may not read,
// or blocking every other file the way a single rule used to.
it("refuses only the paths Claude's Read rules refuse, erring toward refusal", () => {
  const rules = [
    "Bash(rm -rf *)",
    "Read(./.env)",
    "Read(./.env.*)",
    "Read(./secrets/**)",
    "Read(~/.config/codex/op-service-account-token)",
    "Read(~/.ssh/*_ed25519)",
    "Read(~/.ssh/id_*)",
    "Read(//etc/ssl/private/)",
    "Read(/notes/*.key)",
    "Read(../shared/**)",
  ];
  const patterns = rules.map(claudeReadRulePattern);
  expect(patterns[0]).toBeUndefined();
  const refuses = claudeReadRuleMatcher(
    patterns.filter((p): p is string => typeof p === "string"),
    {
      cwd: ["/work/app", "/data/app"],
      home: ["/home/k", "/var/home/k"],
      settings: ["/home/k/.claude"],
    },
  );
  for (const path of [
    "/work/app/.env",
    "/work/app/api/.env",
    "/tmp/.ENV.local",
    "/work/app/secrets/db/password",
    "/data/app/secrets/key",
    "/home/k/.config/codex/op-service-account-token",
    "/var/home/k/.ssh/id_ed25519",
    "/home/k/.ssh/work_ed25519",
    "/etc/ssl/private/server.key",
    "/work/app/notes/a.key",
    "/notes/b.key",
    "/home/k/.claude/notes/c.key",
    "/work/notes/d.key",
    "/work/shared/x",
    "/work/app/secrets/a\nb",
    "/work/app/dir\u2028x/.env",
    "/home/k/.ssh/id_dir/a\rb",
  ])
    expect(refuses(path), path).toBe(true);
  for (const path of [
    "/work/app/.envrc",
    "/work/app/src/secrets/readme.md",
    "/home/k/.ssh/known_hosts",
    "/home/k/.local/share/seszat/scratch/shots/comparison.png",
    "/work/app/notes/a.txt",
  ])
    expect(refuses(path), path).toBe(false);
  for (const rule of ["Read", "Read()", "Read(!x)", "*", "NotebookRead"])
    expect(claudeReadRulePattern(rule), rule).toBeNull();
  const bases = { cwd: ["/w"], home: ["/h"], settings: [] };
  expect(claudeReadRuleMatcher(["./"], bases)("/any/file")).toBe(true);
  const classes = claudeReadRuleMatcher(["~/[a-z]*/{x,y}.pem"], bases);
  expect(classes("/h/k9/x.pem")).toBe(true);
  expect(classes("/h/b/z/y.pem")).toBe(true);
  expect(classes("/w/b/x.pem")).toBe(false);
});
