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

const SOURCE_PATH = new RegExp(
  String.raw`(?<before>,${SPACE})?(?<!\\)(?<q>\\*)"${member("sourcePath")}(?<after>${SPACE},)?`,
  "g",
);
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

const TOKEN =
  /(?:\s|\\+[nrt])*(?:(?<mark>[{}[\],:])|(?<slashes>\\*)"|-?\d[\w.+-]*|true|false|null)/y;

/** Where a string opened before `from` ends, or -1 when it is cut. */
function stringEnd(text: string, from: number, slashes: number) {
  const quotes = /(\\*)"|\n/g;
  quotes.lastIndex = from;
  for (let match = quotes.exec(text); match !== null; match = quotes.exec(text)) {
    const extra = (match[1]?.length ?? -1) - slashes;
    if (extra < 0) return -1;
    // More backslashes escape the quote, unless they pair up into backslashes of the string.
    if (extra % (2 * (slashes + 1)) === 0) return quotes.lastIndex;
  }
  return -1;
}

/** How far the JSON opened at `start` stays well formed. */
function wellFormedEnd(text: string, start: number, slashes: number) {
  const open: Array<string> = [];
  let expected: "key" | ":" | "value" | "," = "value";
  let end = start;
  do {
    TOKEN.lastIndex = end;
    const token = TOKEN.exec(text);
    if (token === null) return end;
    let next = TOKEN.lastIndex;
    const mark = token.groups!.mark;
    if (mark === "{" || mark === "[") {
      if (expected !== "value") return end;
      open.push(mark);
      expected = mark === "{" ? "key" : "value";
    } else if (mark === "}" || mark === "]") {
      const closes = mark === "}" ? "{" : "[";
      if (open.at(-1) !== closes || expected === ":" || (mark === "}" && expected === "value")) {
        return end;
      }
      open.pop();
      expected = ",";
    } else if (mark !== undefined) {
      if (expected !== mark) return end;
      expected = mark === "," && open.at(-1) === "{" ? "key" : "value";
    } else {
      const quote = token.groups!.slashes;
      if (expected !== "value" && (expected !== "key" || quote === undefined)) return end;
      if (quote !== undefined) {
        next = quote.length === slashes ? stringEnd(text, next, slashes) : -1;
        if (next === -1) return end;
      }
      expected = expected === "key" ? ":" : ",";
    }
    end = next;
  } while (open.length > 0);
  return end;
}

/**
 * Tells whether a position is inside an object whose start is there, at that escaping. Positions
 * must ascend, so each part of the text is read once per escaping.
 */
function makeIntactCheck(text: string) {
  const spans = new Map<number, { start: number; end: number }>();
  return (position: number, slashes: number) => {
    const span = spans.get(slashes) ?? { start: -1, end: 0 };
    spans.set(slashes, span);
    while (span.end <= position) {
      const start = text.indexOf("{", span.end);
      if (start === -1 || start >= position) return false;
      span.start = start;
      span.end = wellFormedEnd(text, start, slashes);
    }
    return span.start < position;
  };
}

/** Tool text without its file references; all other text stays exactly as it was. */
export function withoutFileRefText(text: string): string {
  if (!/fileRef|evisionId|delivery|projectId|sourcePath/.test(text)) return text;
  const removeMember = (...match: unknown[]) => {
    const { before, after } = match.at(-1) as { before?: string; after?: string };
    return before !== undefined && after !== undefined ? "," : "";
  };
  const unnamed = text.replace(SOURCE_PATH, removeMember).replace(NAMED_REF, removeMember);
  const isIntact = makeIntactCheck(unnamed);
  return unnamed.replace(CUT_REF, (matched, ...match) => {
    const { cut, q } = match.at(-1) as { cut?: string; q: string };
    const delivered = /\b(?:unknown|pending|confirmed|failed)\\*"/.test(matched);
    // Only a reference has these together.
    if (delivered && /"delivery\b/.test(matched) && /"(?:origin|projectId)\b/.test(matched)) {
      return "";
    }
    const mayBeCut =
      matched.includes("currentRevisionId") ||
      (cut !== undefined && (delivered || matched.includes("evisionId")));
    // Documents have revision ids of their own, so an object that kept its start keeps them.
    return mayBeCut && !isIntact(match.at(-3) as number, q.length) ? "" : matched;
  });
}

/**
 * A copy without any `fileRef`. They sit on messages, answers and tool results, so this walks all
 * plain data, and reads the text of tool and command rows, where a result can be JSON text.
 * Untouched parts stay the same objects.
 */
export function withoutFileRefs<T>(value: T, inTool = false): T {
  if (typeof value === "string") {
    if (!inTool) return value;
    const parsed = /fileRef|sourcePath|operationId|reuse/.test(value)
      ? Option.getOrUndefined(decodeJson(value))
      : undefined;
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
    .filter(
      ([key, entry]) =>
        key !== "fileRef" &&
        key !== "reuse" &&
        key !== "sourcePath" &&
        !(key === "delivery" && Predicate.isObject(entry) && "operationId" in entry),
    )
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
