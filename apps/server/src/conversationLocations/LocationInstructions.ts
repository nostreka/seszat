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
      managed?: boolean,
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
      function* (location: SourceLocation, managed = false) {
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

        // Relative paths Git just listed as tracked, for a pinned revision.
        const tracked = new Set<string>();
        if (location.gitDirectory !== null) {
          const excludeArgs = [...excludedDirectories].map(
            (name) => `:(glob,exclude)**/${name}/**`,
          );
          // Respect ignore rules so large build trees (Library/, target/, .venv/, dist/) are
          // not walked, while a second --directory pass finds gitignored local override files
          // in non-ignored directories without descending into ignored directories.
          const [standardFiles, ignoredLocalFiles] = yield* Effect.all(
            [
              git.execute({
                cwd: location.cwd,
                operation: "conversation.instructions",
                args: [
                  "ls-files",
                  "--cached",
                  ...(managed ? [] : ["--others", "--exclude-standard"]),
                  "-z",
                  "--",
                  ...[...instructionNames].map((name) => `:(glob)**/${name}`),
                  ":(glob)**/.claude/rules/**/*.md",
                  ...excludeArgs,
                ],
                maxOutputBytes: 8 * 1024 * 1024,
              }),
              managed
                ? Effect.succeed({ stdout: "", stdoutTruncated: false })
                : git.execute({
                    cwd: location.cwd,
                    operation: "conversation.instructions.local",
                    args: [
                      "ls-files",
                      "--others",
                      "--ignored",
                      "--exclude-standard",
                      "--directory",
                      "-z",
                      "--",
                      ":(glob)**/CLAUDE.local.md",
                      ":(glob)**/AGENTS.override.md",
                      ...excludeArgs,
                    ],
                    maxOutputBytes: 8 * 1024 * 1024,
                  }),
            ],
            { concurrency: 2 },
          );
          if (standardFiles.stdoutTruncated || ignoredLocalFiles.stdoutTruncated)
            return yield* fail("Instruction paths exceed 8 MiB.");
          for (const file of standardFiles.stdout.split("\0"))
            if (file) {
              if (managed) tracked.add(file);
              yield* add(path.join(location.cwd, file));
            }
          for (const file of ignoredLocalFiles.stdout.split("\0"))
            if (file && !file.endsWith("/")) yield* add(path.join(location.cwd, file));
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

        const MAX_INSTRUCTION_BYTES = 4 * 1024 * 1024;
        type LoadedFile = { readonly size: number; readonly content: string | null };
        const fileCache = new Map<string, LoadedFile | null>();
        const readFileEntry = Effect.fnUntraced(function* (
          sourcePath: string,
        ): Effect.fn.Return<LoadedFile | null, PlatformError | ConversationLocationError> {
          if (fileCache.has(sourcePath)) return fileCache.get(sourcePath) ?? null;
          const stat = yield* fs.stat(sourcePath).pipe(
            Effect.catchIf(
              (error) => error.reason._tag === "NotFound" || error.reason._tag === "BadResource",
              () => Effect.succeed(null),
            ),
          );
          if (stat === null || stat.type !== "File") {
            fileCache.set(sourcePath, null);
            return null;
          }
          if (managed) {
            // Check overrides and imported files too. A generated local file
            // must never become part of the authority of a pinned revision.
            const actual = yield* fs.realPath(sourcePath);
            for (const candidate of new Set([sourcePath, actual])) {
              const relative = path.relative(location.cwd, candidate);
              if (
                relative === ".." ||
                relative.startsWith(".." + path.sep) ||
                path.isAbsolute(relative) ||
                tracked.has(relative)
              )
                continue;
              const unreadable = () => fail(`Cannot verify whether Git tracks ${relative}.`);
              const listing = yield* git
                .execute({
                  cwd: location.cwd,
                  operation: "conversation.instructions.tracked",
                  args: ["--literal-pathspecs", "ls-files", "--cached", "-z", "--", relative],
                })
                .pipe(Effect.mapError(unreadable));
              if (
                listing.exitCode !== 0 ||
                listing.stdoutTruncated ||
                (listing.stdout && !listing.stdout.endsWith("\0"))
              )
                return yield* unreadable();
              if (!listing.stdout) {
                fileCache.set(sourcePath, null);
                return null;
              }
            }
          }
          const size = Number(stat.size);
          if (size > MAX_INSTRUCTION_BYTES) {
            const oversized: LoadedFile = { size, content: null };
            fileCache.set(sourcePath, oversized);
            return oversized;
          }
          const content = yield* fs.readFileString(sourcePath);
          const loaded: LoadedFile = { size, content };
          fileCache.set(sourcePath, loaded);
          return loaded;
        });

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
          const loaded = yield* readFileEntry(sourcePath);
          if (loaded === null) {
            // Claude leaves unresolved @tokens as prose (package names and handles
            // are common). Keep the original text without inventing imported evidence.
            return;
          }
          totalBytes += loaded.size;
          if (totalBytes > MAX_INSTRUCTION_BYTES || loaded.content === null)
            return yield* fail("Instruction content exceeds 4 MiB.");
          const content = loaded.content;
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
          // Match explicit path prefixes (@./, @../, @~/, @/) or relative file paths with an
          // extension so prose @handles and @scope/package names do not trigger filesystem stats.
          const prose = content.replace(/```[\s\S]*?```|~~~[\s\S]*?~~~|`[^`]*`/gu, "");
          for (const match of prose.matchAll(
            /(?:^|\s)@((?:\.{0,2}\/|~\/)[^\s<>`]+|[\w.-]+(?:\/[\w.-]+)*\.[A-Za-z][A-Za-z0-9]{0,9})/gu,
          )) {
            const imported = match[1]!.replace(/[.,;:!?)]+$/, "");
            if (!imported) continue;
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
        const preloadPaths = new Set<string>();
        for (const [file] of ordered) {
          preloadPaths.add(file);
          if (path.basename(file) === "AGENTS.md") {
            preloadPaths.add(path.join(path.dirname(file), "AGENTS.override.md"));
          }
        }
        yield* Effect.forEach(preloadPaths, readFileEntry, { concurrency: 8, discard: true });
        for (const [file, { scopePath, kind }] of ordered) {
          if (path.basename(file) === "AGENTS.md") {
            const override = path.join(path.dirname(file), "AGENTS.override.md");
            const overrideFile = yield* readFileEntry(override);
            if (overrideFile !== null && overrideFile.content?.trim()) continue;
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
