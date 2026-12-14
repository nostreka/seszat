import {
  ConversationLocationError,
  type ConversationLocationInstruction,
  type SourceLocation,
} from "@seszat/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import type { PlatformError } from "effect/PlatformError";
import * as NodeOS from "node:os";
import { parse as parseYaml } from "yaml";

import { GitVcsDriver } from "../vcs/GitVcsDriver.ts";

const isLocationError = Schema.is(ConversationLocationError);

export class LocationInstructions extends Context.Service<
  LocationInstructions,
  {
    readonly read: (
      location: SourceLocation,
    ) => Effect.Effect<ReadonlyArray<ConversationLocationInstruction>, ConversationLocationError>;
  }
>()("@seszat/server/conversationLocations/LocationInstructions") {}

const RuleFrontmatter = Schema.Struct({ paths: Schema.optional(Schema.Array(Schema.String)) });
const decodeRuleFrontmatter = Schema.decodeUnknownEffect(RuleFrontmatter);
const excludedDirectories = new Set([".git", "node_modules", ".seszat-source-recording"]);
const instructionNames = new Set([
  "AGENTS.md",
  "AGENTS.override.md",
  "CLAUDE.md",
  "CLAUDE.local.md",
]);

export const layer = Layer.effect(
  LocationInstructions,
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const git = yield* GitVcsDriver;

    const read = Effect.fn("LocationInstructions.read")(
      function* (location: SourceLocation) {
        const fail = (message: string) => new ConversationLocationError({ message });
        const candidates = new Map<
          string,
          { scopePath: string; kind: ConversationLocationInstruction["kind"] }
        >();
        let candidateBytes = 0;
        // Each harness loads its own user-level instructions (Codex its $CODEX_HOME/AGENTS.md);
        // resending Claude's user memory and rules duplicated them.
        const userClaude = path.join(NodeOS.homedir(), ".claude");
        const ruleMarker = `${path.sep}.claude${path.sep}rules${path.sep}`;
        // Candidate accounting runs under the read span.
        const add = Effect.fnUntraced(function* (file: string) {
          const name = path.basename(file);
          const ruleIndex = file.indexOf(ruleMarker);
          if (candidates.has(file)) return;
          if (
            file === path.join(userClaude, "CLAUDE.md") ||
            file.startsWith(path.join(userClaude, "rules") + path.sep)
          )
            return;
          if (ruleIndex >= 0 && name.endsWith(".md")) {
            candidates.set(file, { scopePath: file.slice(0, ruleIndex), kind: "claude-rule" });
          } else if (instructionNames.has(name)) {
            const directory = path.dirname(file);
            candidates.set(file, {
              scopePath:
                path.basename(directory) === ".claude" ? path.dirname(directory) : directory,
              kind: name.startsWith("AGENTS") ? "agents" : "claude",
            });
          } else return;
          candidateBytes += Buffer.byteLength(file) + 1;
          if (candidateBytes > 8 * 1024 * 1024)
            return yield* fail("Instruction paths exceed 8 MiB.");
        });
        const walked = new Set<string>();
        const walk = Effect.fn("LocationInstructions.walk")(function* (root: string) {
          let pending = [root];
          // Share the walk span and only build paths and effects for possible instructions.
          const scan = Effect.fnUntraced(function* (directory: string) {
            if (walked.has(directory)) return;
            // Nested clones and worktrees own their instructions, whether .git is a folder or file.
            const entries = yield* fs.readDirectoryEntries(directory);
            if (directory !== root && entries.some((entry) => entry.name === ".git")) return;
            walked.add(directory);
            const inRules = (directory + path.sep).includes(ruleMarker);
            for (const { name, type } of entries) {
              if (excludedDirectories.has(name)) continue;
              if (type === "Directory") {
                pending.push(path.join(directory, name));
              } else if (
                (type === "File" || type === "SymbolicLink") &&
                (instructionNames.has(name) || (inRules && name.endsWith(".md")))
              ) {
                yield* add(path.join(directory, name));
              }
            }
          });
          // Reuse a bounded set of workers. Wide build trees can have thousands of siblings.
          while (pending.length > 0) {
            const directories = pending;
            pending = [];
            let next = 0;
            const worker = Effect.gen(function* () {
              while (next < directories.length) yield* scan(directories[next++]!);
            });
            yield* Effect.replicateEffect(worker, Math.min(8, directories.length), {
              concurrency: 8,
              discard: true,
            });
          }
        });

        if (location.gitDirectory !== null) {
          const files = yield* git.execute({
            cwd: location.cwd,
            operation: "conversation.instructions",
            // Local instruction files (especially CLAUDE.local.md) are often ignored.
            // Restrict discovery by filename rather than by the repository's ignore rules.
            args: [
              "ls-files",
              "--cached",
              "--others",
              "-z",
              "--",
              ...[...instructionNames].map((name) => `:(glob)**/${name}`),
              ":(glob)**/.claude/rules/**/*.md",
              ...[...excludedDirectories].map((name) => `:(glob,exclude)**/${name}/**`),
            ],
            maxOutputBytes: 8 * 1024 * 1024,
          });
          if (files.stdoutTruncated) return yield* fail("Instruction paths exceed 8 MiB.");
          for (const file of files.stdout.split("\0"))
            if (file) yield* add(path.join(location.cwd, file));
        } else {
          yield* walk(location.cwd);
        }

        // Capture the actual ancestor chain as well as subtree rules. Provider formatting
        // limits each chain to this attachment, so one repository cannot govern another.
        let directory = location.cwd;
        while (true) {
          for (const name of instructionNames) yield* add(path.join(directory, name));
          yield* add(path.join(directory, ".claude", "CLAUDE.md"));
          const rules = path.join(directory, ".claude", "rules");
          if (yield* fs.exists(rules)) yield* walk(rules);
          const parent = path.dirname(directory);
          if (parent === directory) break;
          directory = parent;
        }

        const result: ConversationLocationInstruction[] = [];
        let totalBytes = 0;
        const visited = new Set<string>();
        const capture = Effect.fn("LocationInstructions.capture")(function* (
          sourcePath: string,
          scopePath: string,
          kind: ConversationLocationInstruction["kind"],
          importedFrom: string | null,
          depth = 0,
          inheritedPaths: ReadonlyArray<string> = [],
        ): Effect.fn.Return<void, PlatformError | ConversationLocationError | Schema.SchemaError> {
          const key = `${kind}\0${scopePath}\0${sourcePath}\0${importedFrom ?? ""}\0${inheritedPaths.join("\0")}`;
          if (visited.has(key)) return;
          visited.add(key);
          if (!(yield* fs.exists(sourcePath))) {
            // Claude leaves unresolved @tokens as prose (package names and handles
            // are common). Keep the original text without inventing imported evidence.
            return;
          }
          const stat = yield* fs.stat(sourcePath);
          if (stat.type !== "File") return;
          totalBytes += Number(stat.size);
          if (totalBytes > 4 * 1024 * 1024)
            return yield* fail("Instruction content exceeds 4 MiB.");
          const content = yield* fs.readFileString(sourcePath);
          let paths = inheritedPaths;
          const frontmatter = /^---\r?\n([\s\S]*?)\r?\n---(?:\r?\n|$)/u.exec(content);
          if (kind === "claude-rule" && importedFrom === null && frontmatter) {
            const raw: unknown = yield* Effect.try({
              try: () => parseYaml(frontmatter[1]!),
              catch: () => fail(`Invalid Claude rule frontmatter in ${sourcePath}.`),
            });
            paths = (yield* decodeRuleFrontmatter(raw)).paths ?? [];
          }
          result.push({ sourcePath, scopePath, kind, importedFrom, paths, content });
          if (kind === "agents" || depth >= 4) return;
          // Claude imports outside code spans are resolved relative to their source;
          // imported text retains the importing rule's scope instead of becoming global.
          const prose = content.replace(/```[\s\S]*?```|~~~[\s\S]*?~~~|`[^`]*`/gu, "");
          for (const match of prose.matchAll(
            /(?:^|\s)@((?:\.{0,2}\/|~\/)[^\s<>`]+|[\w.-]+(?:\/[\w./-]+)?)/gu,
          )) {
            const imported = match[1]!;
            const target = imported.startsWith("~/")
              ? path.join(NodeOS.homedir(), imported.slice(2))
              : path.resolve(path.dirname(sourcePath), imported);
            yield* capture(target, scopePath, kind, sourcePath, depth + 1, paths);
          }
        });

        const ordered = [...candidates].sort(
          ([a, aa], [b, bb]) =>
            aa.scopePath.split(path.sep).length - bb.scopePath.split(path.sep).length ||
            a.localeCompare(b),
        );
        for (const [file, { scopePath, kind }] of ordered) {
          if (path.basename(file) === "AGENTS.md") {
            const override = path.join(path.dirname(file), "AGENTS.override.md");
            if ((yield* fs.exists(override)) && (yield* fs.readFileString(override)).trim())
              continue;
          }
          yield* capture(file, scopePath, kind, null);
        }
        return result;
      },
      (effect, location) =>
        effect.pipe(
          Effect.timeoutOrElse({
            duration: "15 seconds",
            orElse: () =>
              Effect.fail(
                new ConversationLocationError({
                  message: "Instruction capture exceeded 15 seconds.",
                }),
              ),
          }),
          Effect.mapError(
            (error) =>
              new ConversationLocationError({
                message: `Cannot capture instructions for ${location.cwd}: ${isLocationError(error) ? error.message : String(error)} Open Workspace to detach this location or replace it with a narrower folder, then retry.`,
              }),
          ),
        ),
    );
    return { read };
  }),
);
