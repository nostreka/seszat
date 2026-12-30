import type { OrchestrationV2CommandOutputFrame } from "@seszat/contracts";
import { TERMINAL_OUTPUT_TAIL_CHARS } from "@seszat/shared/terminalOutput";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";

// A `fileRef` names the owner's Space and project, so a guest never receives one.

const decodeJson = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Unknown));

// JSON inside a JSON string escapes its quotes, so each pattern captures the backslashes before its
// first quote as `q` and expects the same before the others.
const SPACE = String.raw`(?:\s|\\+[nrt]){0,200}`;
const QUOTE = String.raw`(?<!\\)\k<q>"`;
const VALUE = String.raw`(?:-?\d[\w.+-]*|true|false|null|${QUOTE}(?:(?!${QUOTE})[^\n])*(?:${QUOTE}|(?=\n)|$))`;
const COLON = `${SPACE}:${SPACE}`;
const KEYS = "(?:version|spaceId|itemId|revisionId|currentRevisionId|origin|delivery|projectId)";
const member = (key: string) => `${key}${QUOTE}${COLON}${VALUE}`;

/** `"fileRef": {…}`, also cut short or with its middle left out. */
const NAMED_REF = new RegExp(
  String.raw`(?<before>,${SPACE})?(?<!\\)(?<q>\\*)"fileRef${QUOTE}${COLON}\{` +
    String.raw`(?:(?:${SPACE},)?${SPACE}${QUOTE}${member(String.raw`[^"\\]*`)})*` +
    String.raw`(?:(?:${SPACE},)?${SPACE}\}|[^{}]*?${QUOTE}delivery${QUOTE}${COLON}[^{}]*\}|)` +
    String.raw`(?<after>${SPACE},)?`,
  "g",
);
/**
 * The rest of a reference whose start was cut off. What is left of its first member has at most
 * three quotes, or four when the cut only took the backslash of the first.
 */
const CUT_REF = new RegExp(
  String.raw`(?<cut>^(?:(?:[^"\n{}]*"){1,3}|\\*"${KEYS}\\*"${COLON}\\*"[^"\n]*")${SPACE},${SPACE})?` +
    String.raw`(?<!\\)(?<q>\\*)"${member(KEYS)}` +
    String.raw`(?:${SPACE},${SPACE}${QUOTE}${member(KEYS)})*`,
  "gm",
);

/** Whether these members can only be a reference: other output also has an `itemId` or `origin`. */
function isCutRef(text: string, startsCut: boolean) {
  if (text.includes("currentRevisionId")) return true;
  if (/\b(?:unknown|pending|confirmed|failed)\\*"/.test(text)) {
    return startsCut || (/"delivery\b/.test(text) && /"(?:origin|projectId)\b/.test(text));
  }
  return startsCut && /evisionId/.test(text);
}

/** Tool text without its file references; all other text stays exactly as it was. */
export function withoutFileRefText(text: string): string {
  if (!/fileRef|evisionId|delivery|projectId/.test(text)) return text;
  return text
    .replace(NAMED_REF, (...match) => {
      const { before, after } = match.at(-1) as { before?: string; after?: string };
      return before !== undefined && after !== undefined ? "," : "";
    })
    .replace(CUT_REF, (matched, ...match) =>
      isCutRef(matched, (match.at(-1) as { cut?: string }).cut !== undefined) ? "" : matched,
    );
}

/**
 * A copy without any `fileRef`. They sit on messages, answers and tool results, so this walks all
 * plain data, and reads the text of tool and command rows, where a result can be JSON text.
 * Untouched parts stay the same objects.
 */
export function withoutFileRefs<T>(value: T, inTool = false): T {
  if (typeof value === "string") {
    if (!inTool) return value;
    const parsed = value.includes("fileRef") ? Option.getOrUndefined(decodeJson(value)) : undefined;
    if (!Predicate.isObjectOrArray(parsed)) return withoutFileRefText(value) as T;
    const kept = withoutFileRefs(parsed, true);
    return kept === parsed ? value : (JSON.stringify(kept) as T);
  }
  if (Array.isArray(value)) {
    const items = value.map((item) => withoutFileRefs(item, inTool));
    return items.some((item, index) => item !== value[index]) ? (items as T) : value;
  }
  if (!Predicate.isObject(value) || Object.getPrototypeOf(value) !== Object.prototype) return value;
  const { type } = value as { readonly type?: unknown };
  const tool = inTool || type === "dynamic_tool" || type === "command_execution";
  const entries = Object.entries(value);
  const kept = entries
    .filter(([key]) => key !== "fileRef")
    .map(([key, entry]) => [key, withoutFileRefs(entry, tool)] as const);
  return kept.length < entries.length ||
    kept.some(([key, entry]) => entry !== (value as Record<string, unknown>)[key])
    ? (Object.fromEntries(kept) as T)
    : value;
}

/**
 * Cleans live command output. A reference can span frames, so each append is read with the text
 * before it, and the guest gets the whole tail again when that changes what was already sent.
 */
export function makeCommandFrameCleaner() {
  let raw = "";
  let sent = "";
  return (frame: OrchestrationV2CommandOutputFrame): OrchestrationV2CommandOutputFrame => {
    raw = frame.kind === "replace" ? frame.text : raw + frame.text;
    const clean = withoutFileRefText(raw);
    const appends = frame.kind === "append" && clean.startsWith(sent);
    const text = appends ? clean.slice(sent.length) : clean;
    sent = clean;
    if (raw.length > 2 * TERMINAL_OUTPUT_TAIL_CHARS) {
      raw = raw.slice(-TERMINAL_OUTPUT_TAIL_CHARS);
      sent = withoutFileRefText(raw);
    }
    return { ...frame, kind: appends ? "append" : "replace", text };
  };
}
