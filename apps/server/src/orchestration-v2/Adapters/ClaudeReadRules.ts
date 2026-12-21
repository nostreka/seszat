/**
 * Claude's `Read(...)` permission rules as checks on absolute POSIX paths, for files the operator
 * reads on a thread's behalf. Claude matches gitignore patterns. Wherever this cannot be sure it
 * agrees, it refuses more, never less: `*` and `?` match dotfiles, case is ignored, a bracket or
 * brace expression matches anything, a pattern also covers everything inside a matching
 * directory, a pattern without a slash or with `..` matches in any directory, and `/path` is
 * tried from the thread's folder, every folder above it and the settings folder.
 */

/** A rule's path pattern, `null` when the rule refuses every read, `undefined` for other tools. */
export function claudeReadRulePattern(rule: string): string | null | undefined {
  const text = rule.trim();
  if (!/^(?:Read|NotebookRead|\*)(?:\(|$)/i.test(text)) return undefined;
  const pattern = /^(?:Read|NotebookRead)\((.*)\)$/is.exec(text)?.[1]?.trim();
  // A negated pattern refuses everything else.
  return pattern && !pattern.startsWith("!") ? pattern : null;
}

export interface ClaudeReadRuleBases {
  /** Each folder as written and resolved, since a path is checked both ways. */
  readonly cwd: ReadonlyArray<string>;
  readonly home: ReadonlyArray<string>;
  readonly settings: ReadonlyArray<string>;
}

const escape = (text: string) => text.replace(/[.*+?^${}()|[\]\\/]/g, "\\$&");

function globSource(glob: string): string {
  let source = "";
  for (let index = 0; index < glob.length; index++) {
    const char = glob[index]!;
    if (char === "\\" && index + 1 < glob.length) {
      source += escape(glob[++index]!);
    } else if (char === "*" && glob[index + 1] === "*") {
      while (glob[index + 1] === "*") index++;
      // `**/` also matches no folder at all.
      if (glob[index + 1] === "/") {
        index++;
        source += "(?:.*/)?";
      } else source += ".*";
    } else if (char === "*") {
      source += "[^/]*";
    } else if (char === "?") {
      source += "[^/]";
    } else if (
      (char === "[" || char === "{") &&
      glob.indexOf(char === "[" ? "]" : "}", index + 1) > 0
    ) {
      index = glob.indexOf(char === "[" ? "]" : "}", index + 1);
      source += ".*";
    } else source += escape(char);
  }
  return source;
}

const under = (bases: ReadonlyArray<string>) =>
  "(?:" + bases.map((base) => escape(base.replace(/\/+$/, ""))).join("|") + ")/";

/** Refuses an absolute path when any pattern matches it. */
export function claudeReadRuleMatcher(
  patterns: ReadonlyArray<string>,
  bases: ClaudeReadRuleBases,
): (absolutePath: string) => boolean {
  const expressions = patterns.map((pattern) => {
    const glob = pattern.replace(/\/+$/, "");
    let prefix: string;
    let body: string;
    const parent = glob.split("/").lastIndexOf("..");
    if (parent >= 0) {
      // Checked paths are normalized, so match what follows the last `..` in any folder.
      prefix = "(?:.*/)?";
      body = glob
        .split("/")
        .slice(parent + 1)
        .join("/");
    } else if (glob.startsWith("//")) {
      prefix = "/";
      body = glob.slice(2);
    } else if (glob.startsWith("~/")) {
      prefix = under(bases.home);
      body = glob.slice(2);
    } else if (glob.startsWith("/")) {
      // The project root can be any folder above the thread's, up to `/`.
      const above = bases.cwd.flatMap((folder) =>
        folder.split("/").map((_, index, parts) => parts.slice(0, index + 1).join("/")),
      );
      prefix = under([...new Set([...above, ...bases.settings])]);
      body = glob.slice(1);
    } else {
      body = glob.replace(/^(?:\.\/)+/, "");
      prefix = body.includes("/") ? under(bases.cwd) : "(?:.*/)?";
    }
    // A pattern naming only its folder covers all of it.
    if (body === "" || body === ".") body = "**";
    // `s`: a file name can hold line breaks, which `.` must match too.
    return new RegExp("^" + prefix + globSource(body) + "(?:/.*)?$", "is");
  });
  return (absolutePath) => expressions.some((expression) => expression.test(absolutePath));
}
