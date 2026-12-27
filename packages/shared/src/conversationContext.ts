import { publicT3McpInstructions } from "@seszat/contracts/t3McpNaming";
import type {
  ConversationContextLocation,
  ConversationContextSnapshot,
  ConversationLocationInstruction,
} from "@seszat/contracts";
import { isWindowsAbsolutePath, normalizeProjectPathForComparison } from "./path.ts";

function withinScope(target: string, scope: string): boolean {
  const normalizedTarget = normalizeProjectPathForComparison(target);
  const normalizedScope = normalizeProjectPathForComparison(scope);
  const separator = isWindowsAbsolutePath(scope) ? "\\" : "/";
  const prefix = normalizedScope.endsWith(separator)
    ? normalizedScope
    : normalizedScope + separator;
  return normalizedTarget === normalizedScope || normalizedTarget.startsWith(prefix);
}

function instructionKey(instruction: ConversationLocationInstruction): string {
  // A CLAUDE import and direct AGENTS discovery can describe the same effective rule.
  return JSON.stringify([
    instruction.sourcePath,
    instruction.scopePath,
    instruction.paths,
    instruction.content,
  ]);
}

/** Reads additional recorded subtree rules; ancestor guidance is already inline. */
export function instructionsForConversationPath(
  entry: ConversationContextLocation,
  targetPath: string,
): ReadonlyArray<ConversationLocationInstruction> {
  if (!withinScope(targetPath, entry.location.cwd)) return [];
  const seen = new Set<string>();
  return entry.instructions.filter((instruction) => {
    if (
      !withinScope(targetPath, instruction.scopePath) ||
      withinScope(entry.location.cwd, instruction.scopePath)
    )
      return false;
    const key = instructionKey(instruction);
    if (seen.has(key)) return false;
    seen.add(key);
    return true;
  });
}

interface InlineSource {
  readonly instruction: ConversationLocationInstruction;
  readonly locations: string[];
  readonly imports: Set<string>;
}

/** One identical instruction text, with every source and scope that carries it. */
interface InlineGroup {
  readonly kinds: Set<ConversationLocationInstruction["kind"]>;
  readonly sources: Map<string, InlineSource>;
}

function inlineSourceLine(source: InlineSource): string {
  const { instruction, locations, imports } = source;
  return (
    `Scope: ${JSON.stringify(instruction.scopePath)}. Applicable attached locations: ${locations.join(", ")}.` +
    (imports.size === 0
      ? ""
      : ` Imported from: ${[...imports].map((path) => JSON.stringify(path)).join(", ")}.`)
  );
}

/**
 * Root guidance is inline; subtree guidance stays in the immutable run snapshot.
 * A previous acknowledged snapshot permits references to unchanged instruction
 * bodies. Omit it after compaction or cold re-entry to restore all guidance.
 */
export function formatConversationContext(
  snapshot: ConversationContextSnapshot,
  previous?: ConversationContextSnapshot,
): string {
  if (previous?.threadId !== snapshot.threadId) previous = undefined;
  if (previous?.revision === snapshot.revision) return "";
  const previousBodies = new Map<string, ConversationLocationInstruction>();
  for (const entry of previous?.locations ?? []) {
    for (const instruction of entry.instructions) {
      if (withinScope(entry.location.cwd, instruction.scopePath)) {
        previousBodies.set(JSON.stringify([instruction.paths, instruction.content]), instruction);
      }
    }
  }
  const blocks = [
    `Current conversation locations (revision ${snapshot.revision}).`,
    `Execution directory: ${JSON.stringify(snapshot.executionCwd)}. It is neutral; use the explicit location paths below.`,
    "This snapshot replaces the previously attached location scope. Instructions apply only within their stated scope and optional file patterns; do not apply one location's instructions to another. Detached locations are no longer selected for work.",
    "Reference locations are for reading only. Make changes only in working locations, subject to the existing runtime permissions. These instructions do not grant additional permissions.",
    publicT3McpInstructions(
      "Before working within an additional instruction scope listed below, call t3_location_instructions with its locationId and path. It returns additional recorded subtree rules for this run, including file-pattern scopes and resolved imports; ancestor rules are already included below. Read each relevant scope once and apply matching rules before editing; do not reload different instruction text from the live filesystem.",
    ),
  ];
  for (const cwd of snapshot.detachedMissingReferences ?? []) {
    blocks.push(
      `Reference ${JSON.stringify(cwd)} was detached because its folder was missing when this revision was captured.`,
    );
  }
  for (const cwd of snapshot.invalidatedReferences ?? []) {
    blocks.push(
      `Reference ${JSON.stringify(cwd)} was detached because its pinned files or identity changed. Attach by repository name to read a clean copy.`,
    );
  }
  // Several worktrees of one repository carry byte-identical guidance. Emit that
  // text once and list every source and scope it governs; a scope never widens.
  const inline = new Map<string, InlineGroup>();
  for (const entry of snapshot.locations) {
    blocks.push(
      `Location ${entry.location.id}: ${JSON.stringify(entry.location.cwd)} (${entry.role}).`,
    );
    const managed = entry.managedReference;
    if (managed) {
      blocks.push(
        [
          `Read-only checkout${entry.managedRepositoryKey ? " of " + JSON.stringify(entry.managedRepositoryKey) : ""} pinned to ${managed.commitSha} (${JSON.stringify(managed.branch)}), checked ${managed.checkedAt}.`,
          managed.offline
            ? "OFFLINE: the remote could not be contacted. Newer commits may exist."
            : "",
          managed.extraFiles
            ? "Extra local files are present. Only tracked files belong to this revision."
            : "",
          managed.incomplete ? "Submodules or LFS contents are not fully materialized." : "",
          "Read tracked files directly here. To work on this exact revision, prepare from this location with its full SHA as baseRef. Omit baseRef for the latest default branch.",
        ]
          .filter(Boolean)
          .join(" "),
      );
    }
    if (entry.instructionsError !== undefined) {
      blocks.push(
        entry.instructions.length === 0
          ? `The instructions of this location are unknown: ${entry.instructionsError} Before working there, look for AGENTS.md and CLAUDE.md files that govern the exact path.`
          : `The instructions of this location could not be read again for this turn, so the text recorded earlier is given and may be out of date. Before working there, check it against the AGENTS.md and CLAUDE.md files on disk. For this location they take precedence over the recorded text. The turn itself is not blocked. Reason: ${entry.instructionsError}`,
      );
    }
    const deferredScopes = new Set<string>();
    for (const instruction of entry.instructions) {
      if (!withinScope(entry.location.cwd, instruction.scopePath)) {
        deferredScopes.add(instruction.scopePath);
        continue;
      }
      const bodyKey = JSON.stringify([instruction.paths, instruction.content]);
      let group = inline.get(bodyKey);
      if (!group) {
        group = { kinds: new Set(), sources: new Map() };
        inline.set(bodyKey, group);
      }
      group.kinds.add(instruction.kind);
      // A CLAUDE import and direct AGENTS discovery can describe the same effective rule.
      const sourceKey = JSON.stringify([instruction.sourcePath, instruction.scopePath]);
      const source = group.sources.get(sourceKey);
      if (source) {
        if (!source.locations.includes(entry.location.id)) source.locations.push(entry.location.id);
        if (instruction.importedFrom !== null) source.imports.add(instruction.importedFrom);
      } else {
        group.sources.set(sourceKey, {
          instruction,
          locations: [entry.location.id],
          imports: new Set(instruction.importedFrom === null ? [] : [instruction.importedFrom]),
        });
      }
    }
    if (deferredScopes.size > 0) {
      blocks.push(
        `Additional recorded instruction scopes: ${JSON.stringify([...deferredScopes])}.`,
      );
    }
  }
  for (const group of inline.values()) {
    const sources = [...group.sources.values()];
    const first = sources[0]!;
    const kinds = [...group.kinds].join(", ");
    const unchanged = previousBodies.get(
      JSON.stringify([first.instruction.paths, first.instruction.content]),
    );
    blocks.push(
      [
        ...(sources.length === 1
          ? [
              `Instructions (${kinds}) from ${JSON.stringify(first.instruction.sourcePath)}.`,
              inlineSourceLine(first),
            ]
          : [
              `Instructions (${kinds}), identical text from ${sources.length} sources. Each source applies only within its own scope:`,
              ...sources.map(
                (source) =>
                  `- ${JSON.stringify(source.instruction.sourcePath)}. ${inlineSourceLine(source)}`,
              ),
            ]),
        ...(first.instruction.paths.length === 0
          ? []
          : [`Applicable file patterns: ${JSON.stringify(first.instruction.paths)}.`]),
        unchanged === undefined
          ? first.instruction.content
          : `Instruction text is unchanged from the previously supplied instructions from ${JSON.stringify(unchanged.sourcePath)}. Reuse that text with the current scopes and file patterns above.`,
      ].join("\n"),
    );
  }
  if (snapshot.locations.length === 0) blocks.push("No locations are attached.");
  return blocks.join("\n\n");
}
