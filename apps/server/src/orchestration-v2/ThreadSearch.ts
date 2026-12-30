import { graphemeSegmenter } from "../utils/graphemePrefix.ts";

import {
  IsoDateTime,
  MessageId,
  ORCHESTRATION_V2_WS_METHODS,
  OrchestrationSearchThreadsError,
  threadVisibleTo,
  OrchestrationThreadSearchSource,
  OrchestrationV2ContextAttachment,
  OrchestrationV2ContextMessage,
  type OrchestrationV2GetMessageContextInput,
  type OrchestrationV2GetMessageContextResult,
  OrchestrationV2AppThreadJson,
  OrchestrationV2ThreadOpens,
  OrchestrationV2UserInputQuestion,
  ThreadLinkedPullRequest,
  ThreadIssueLink,
  ThreadPullRequestLink,
  type OrchestrationSearchThreadsInput,
  type OrchestrationV2SearchThreadsInput,
  type OrchestrationV2SearchThreadsResult,
  type OrchestrationV2ThreadShellSnapshot,
  ProjectId,
  RunId,
  ThreadId,
  TurnItemId,
  UserInputAttachmentAnswerPayload,
} from "@seszat/contracts";
import { claudeResumeCompactionAge } from "@seszat/shared/claudeCompaction";
import { questionAnswerEntries } from "@seszat/shared/questionAnswers";
import * as DateTime from "effect/DateTime";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as SqlSchema from "effect/sql/SqlSchema";
import * as NodeSqliteClient from "@seszat/shared/nodeSqliteClient";
import {
  EXACT_PHRASE_GAP,
  PHRASE_WORD_ACCENTS,
  messageSearchTokens,
  foldSearchQuery,
  rankMessageMatches,
  rankSearchItems,
  messageMatcher,
  scoreThreadSearch,
  type ThreadSearchSubject,
} from "@seszat/shared/paletteSearch";
import { threadSearchPullRequests } from "@seszat/shared/threadPullRequests";
import {
  unaccentedMessageSearchText,
  indexedMessageCondition,
  isCjkWord,
  nonPlaceholderMessageCondition,
  plainSearchText,
  searchableThreadCondition,
} from "./messageSearchIndex.ts";
import { loadOlderSettledThreadsPage } from "./ShellStream.ts";
import { withoutWebhookUrlToken } from "../scheduledTasks/webhookUrlToken.ts";

// When the user last wrote in the thread aliased `threads`, as the clients
// rank recency; agent notices and scheduled task prompts in the user role do not count.
const latestUserMessageAt = (sql: SqlClient.SqlClient) => sql`(
  SELECT messages.updated_at
  FROM orchestration_v2_projection_messages AS messages
  WHERE messages.thread_id = threads.thread_id
    AND messages.role = 'user'
    AND COALESCE(json_extract(messages.payload_json, '$.createdBy'), 'user') = 'user'
    AND json_extract(messages.payload_json, '$.scheduledTaskId') IS NULL
  ORDER BY messages.updated_at DESC, messages.message_id DESC
  LIMIT 1
)`;

const hasAnyUserRoleMessage = (sql: SqlClient.SqlClient) => sql`EXISTS (
  SELECT 1
  FROM orchestration_v2_projection_messages AS messages
  WHERE messages.thread_id = threads.thread_id
    AND messages.role = 'user'
)`;

export class ThreadSearchError extends Schema.TaggedError<ThreadSearchError>()(
  "ThreadSearchError",
  {
    operation: Schema.Literals(["query", "decode"]),
    cause: Schema.Defect(),
  },
) {
  override get message(): string {
    return `Thread search ${this.operation} failed.`;
  }
}

// Token lists bind as JSON arrays, so any number of them is one parameter.
const TokenList = Schema.fromJsonString(Schema.Array(Schema.String));
const encodeThreadIds = Schema.encodeSync(TokenList);
const SearchRequest = Schema.Struct({
  /** The trigram index's FTS5 query, or null when it cannot serve the query. */
  match: Schema.NullOr(Schema.String),
  /** The CJK pair index's FTS5 query, or null. With both null, search scans messages instead. */
  cjkMatch: Schema.NullOr(Schema.String),
  /** Tokens every hit must contain, as typed or as their GLOB folding case and Latin accents. */
  substrings: Schema.fromJsonString(
    Schema.Array(
      Schema.Struct({
        token: Schema.String,
        accentInsensitive: Schema.String,
        needsGlob: Schema.Boolean,
      }),
    ),
  ),
  /** For each short word outside ASCII and folded Latin letters, the spellings a hit must contain one of. */
  shortSpellings: Schema.fromJsonString(Schema.Array(Schema.Array(Schema.String))),
  /** How many of the newest hits to read. */
  hitLimit: Schema.Number,
  threadIds: Schema.optionalKey(Schema.Array(ThreadId)),
  projectIds: Schema.NullOr(TokenList),
  person: Schema.NullOr(Schema.String),
  includeQuestionAnswers: Schema.optionalKey(Schema.Boolean),
});
const SearchRow = Schema.Struct({
  messageId: MessageId,
  threadId: ThreadId,
  projectId: Schema.NullOr(ProjectId),
  source: OrchestrationThreadSearchSource,
  text: Schema.String,
  hasSearchText: Schema.Number,
  messageCreatedAt: IsoDateTime,
});

const QuestionCardPayload = Schema.Struct({
  id: TurnItemId,
  runId: Schema.NullOr(RunId),
  questions: Schema.Array(OrchestrationV2UserInputQuestion),
  questionAnswer: UserInputAttachmentAnswerPayload,
  startedAt: Schema.optional(IsoDateTime),
  completedAt: Schema.optional(Schema.NullOr(IsoDateTime)),
  updatedAt: IsoDateTime,
});
const decodeQuestionCard = Schema.decodeUnknownOption(Schema.fromJsonString(QuestionCardPayload));

const QuestionCardSearchRow = Schema.Struct({
  threadId: ThreadId,
  projectId: Schema.NullOr(ProjectId),
  payloadJson: Schema.String,
  createdAt: IsoDateTime,
});

const PROVIDER_ATTACHMENT_LINE =
  /^Attached (?:file|image) ("(?:[^"\\]|\\.)*"): ".*[/\\]attachments[/\\].*$/gm;

function sanitizeQuestionAnswerText(text: string): string {
  return text.replace(PROVIDER_ATTACHMENT_LINE, "$1").trim();
}

function formatQuestionCardAnswer(card: typeof QuestionCardPayload.Type): {
  readonly text: string;
  readonly attachments: ReadonlyArray<typeof OrchestrationV2ContextAttachment.Type>;
} {
  const entries = questionAnswerEntries(card.questionAnswer, card.questions);
  const text = entries
    .map((entry) => {
      const answer = sanitizeQuestionAnswerText(entry.text);
      return [entry.question, answer].filter(Boolean).join("\n");
    })
    .filter(Boolean)
    .join("\n\n");
  const seen = new Set<string>();
  const attachments: Array<typeof OrchestrationV2ContextAttachment.Type> = [];
  for (const list of Object.values(card.questionAnswer.attachmentsByQuestionId)) {
    for (const file of list) {
      if (seen.has(file.id)) continue;
      seen.add(file.id);
      attachments.push({
        id: file.id,
        name: file.name,
        mimeType: file.mimeType,
        ...(file.fileRef === undefined ? {} : { fileRef: file.fileRef }),
      });
    }
  }
  return { text, attachments };
}

function compareContextOrder(
  left: { readonly at: string; readonly id: string },
  right: { readonly at: string; readonly id: string },
): number {
  return left.at < right.at
    ? -1
    : left.at > right.at
      ? 1
      : left.id < right.id
        ? -1
        : left.id > right.id
          ? 1
          : 0;
}

const ThreadOpensRow = Schema.Struct({
  threadId: ThreadId,
  opens: Schema.NullOr(Schema.String),
  createdAt: IsoDateTime,
  latestUserMessageAt: Schema.NullOr(IsoDateTime),
  hasAnyUserRoleMessage: Schema.Number,
  createdBy: Schema.NullOr(Schema.String),
  settledOverride: Schema.NullOr(Schema.String),
  pinnedAt: Schema.NullOr(Schema.String),
});
const decodeThreadOpens = Schema.decodeUnknownOption(
  Schema.fromJsonString(OrchestrationV2ThreadOpens),
);

const SNIPPET_LENGTH = 240;
// The newest hits read per query. A common word stops here instead of reading
// every message, so time stays flat as history grows.
const MESSAGE_HIT_LIMIT = 2000;
// Multi-word exact phrases need a larger candidate pool for word-boundary checks.
const MESSAGE_CANDIDATE_LIMIT = 10_000;
const NON_ASCII = /[\u0080-\uffff]/;

/** SQLite's lower() folds ASCII only, so a short word is checked as each spelling it can match. */
function shortTokenSpellings(token: string): ReadonlyArray<string> {
  const chars = Array.from(token);
  const forms = (char: string, index: number) => {
    // messageMatcher folds ς into σ. ς only ends a word, and a short word must start
    // one, so only a last letter after the first gains ς; elsewhere it matches mid-word.
    if (char === "σ" || char === "ς") {
      return index > 0 && index === chars.length - 1 ? ["σ", "ς", "Σ"] : [char, "Σ"];
    }
    const plain = char.normalize("NFD").replace(/\p{M}/gu, "");
    // A plain letter also matches its accented forms, as Turkish "İ" for "i".
    const accented = /^[a-z]$/.test(char) ? (accentedForms.get(char) ?? []) : [];
    return [char, char.toUpperCase(), plain, plain.toUpperCase(), ...accented];
  };
  const spellings = chars.reduce<ReadonlyArray<string>>(
    (prefixes, char, index) =>
      prefixes.flatMap((prefix) => forms(char, index).map((form) => prefix + form)),
    [""],
  );
  // Lowercasing "İ" splits it into "i\u0307", so include NFC forms to match precomposed "İ".
  return [...new Set(spellings.flatMap((spelling) => [spelling, spelling.normalize("NFC")]))];
}

// Latin-1 Supplement and Extended-A/B/Additional letters that fold to ASCII,
// including Romanian and Vietnamese letters SQLite's lower() leaves alone.
const accentedForms = Map.groupBy(
  [
    ...Array.from({ length: 0x250 - 0xc0 }, (_, offset) => String.fromCharCode(0xc0 + offset)),
    ...Array.from({ length: 0x1f00 - 0x1e00 }, (_, offset) => String.fromCharCode(0x1e00 + offset)),
  ].filter((char) => /^[a-z]$/.test(foldSearchQuery(char))),
  (char) => foldSearchQuery(char),
);
const ACCENTED_LATIN = new Set([...accentedForms.values()].flat());
const isLatinSubstringToken = (token: string) =>
  Array.from(token).every((char) => !NON_ASCII.test(char) || ACCENTED_LATIN.has(char));
// For ASCII tokens, only text that may hold an accented letter (by UTF-8
// lead byte) needs the GLOB: lower() already folds ASCII case.
const MESSAGE_HOLDS_ACCENTED_LATIN = [
  ...new Set(Array.from(ACCENTED_LATIN, (char) => Buffer.from(char).toString("hex", 0, 1))),
]
  .map((lead) => `instr(CAST(message.text AS BLOB), x'${lead}') > 0`)
  .join(" OR ");

/** A GLOB pattern for `token` anywhere, in any case and with or without Latin accents. */
function accentInsensitiveGlob(token: string): string {
  const pattern = Array.from(token, (char) => {
    const letter = foldSearchQuery(char);
    if (/^[a-z]$/.test(letter)) {
      return `[${letter}${letter.toUpperCase()}${accentedForms.get(letter)?.join("") ?? ""}]`;
    }
    if (char === "σ" || char === "ς") return "[σςΣ]";
    const upper = char.toUpperCase();
    if (upper !== char && upper.length === char.length) return `[${char}${upper}]`;
    return /[*?[]/.test(char) ? `[${char}]` : char;
  });
  return `*${pattern.join("")}*`;
}

/**
 * The SQL inputs for a message search, or null when the query has no token
 * long enough to search. Tokens of three or more characters go to the
 * trigram index as quoted phrases; shorter ones, and every token when the
 * index cannot serve the query, are checked as substrings of the hits.
 */
function buildMessageSearch(
  query: string,
  hasIndex: boolean,
  hasCjkIndex: boolean,
): Omit<
  typeof SearchRequest.Type,
  "projectIds" | "threadIds" | "person" | "includeQuestionAnswers"
> | null {
  const { long, short, words, exact } = messageSearchTokens(query);
  if (long.length === 0) return null;
  const quoted = (tokens: ReadonlyArray<string>) =>
    tokens.map((token) => `"${token.replaceAll('"', '""')}"`).join(" ");
  const indexed = hasIndex && long.every((token) => Array.from(token).length >= 3);
  // A two-character CJK word is too short for trigrams, so such a query reads the pair index
  // for its CJK words: a message holding one holds each pair of its letters. A pair is the
  // whole of a two-letter word; a longer one stays a substring, since its pairs can sit apart.
  const cjkWords = !indexed && hasCjkIndex ? long.filter(isCjkWord) : [];
  const cjkPairs = cjkWords.flatMap((word) =>
    Array.from({ length: word.length - 1 }, (_, index) => word.slice(index, index + 2)),
  );
  const narrowing = short.filter(isLatinSubstringToken);
  const phrases = quoted(long);
  // An exact query's words sit together, so the index reads only hits that hold them that
  // close. The distance covers the widest phrase the matcher accepts, so it never drops a match.
  const near =
    exact && long.length > 1
      ? words.join(" ").length + (words.length - 1) * (EXACT_PHRASE_GAP + PHRASE_WORD_ACCENTS)
      : null;
  return {
    match: !indexed ? null : near === null ? phrases : `NEAR(${phrases}, ${near})`,
    cjkMatch: cjkPairs.length === 0 ? null : quoted(cjkPairs),
    // The matcher drops most hits that hold a phrase's words but not together, so a
    // phrase reads every candidate: the newest ones would otherwise hide an older match.
    hitLimit: exact && words.length > 1 ? MESSAGE_CANDIDATE_LIMIT : MESSAGE_HIT_LIMIT,
    substrings: (indexed
      ? narrowing
      : [...long.filter((token) => token.length > 2 || !cjkWords.includes(token)), ...narrowing]
    ).map((token) => ({
      token,
      accentInsensitive: accentInsensitiveGlob(token),
      needsGlob: Array.from(token).some(
        (char) => ACCENTED_LATIN.has(char) || (NON_ASCII.test(char) && char.toUpperCase() !== char),
      ),
    })),
    shortSpellings: short.filter((token) => !isLatinSubstringToken(token)).map(shortTokenSpellings),
  };
}

// Result rows show one line, so the match must sit near the start to be seen.
const SNIPPET_LEAD = 24;
const SNIPPET_MARKS = /`+|\*\*|\n[^\S\n]*\n/g;

const isLowSurrogate = (code: number) => code >= 0xdc00 && code <= 0xdfff;
// Marks, joiners, presentation selectors and skin tones draw on the character before them.
const ATTACHED = /^[\p{Mark}\p{Emoji_Modifier}\u200d]/u;

// ASCII, the Katakana block, and basic Han break between one another, except for CRLF.
const isSimpleGrapheme = (code: number) =>
  code < 0x80 || (code >= 0x30a0 && code <= 0x30ff) || (code >= 0x4e00 && code <= 0x9fff);

function hasSimpleGraphemesAround(text: string, index: number): boolean {
  return isSimpleGrapheme(text.charCodeAt(index - 1)) && isSimpleGrapheme(text.charCodeAt(index));
}

/**
 * `text` from `start` to `end` without the bold and code marks a thread hides. Stars that are
 * not a bold pair stay: inside a code span, with a space on the wrong side, or unpaired.
 * Marks pair over the whole paragraphs around the range, because the excerpt can hold only
 * one end of a span.
 */
function sliceWithoutMarks(text: string, start: number, end: number): string {
  // Only delimiters overlapping this slice can remove characters from it.
  const excerpt = text.slice(start, end);
  if (!excerpt.includes("*") && !excerpt.includes("`")) return excerpt;
  // A missed blank line only widens the context; the scan below finds every paragraph break.
  const from = Math.max(0, text.lastIndexOf("\n\n", start), text.lastIndexOf("\n\r\n", start));
  const breaks = [text.indexOf("\n\n", end - 1), text.indexOf("\n\r\n", end - 1)];
  const to = Math.max(end, Math.min(text.length, ...breaks.filter((index) => index !== -1)));
  const context = text.slice(from, to);
  const marks = Array.from(context.matchAll(SNIPPET_MARKS), (found) => ({
    at: found.index,
    mark: found[0],
  }));
  const codeClosers = new Map<number, number>();
  const laterRuns = new Map<string, number>();
  for (let index = marks.length - 1; index >= 0; index--) {
    const mark = marks[index]!.mark;
    if (mark.startsWith("\n")) {
      laterRuns.clear();
    } else if (mark.startsWith("`")) {
      const closer = laterRuns.get(mark);
      if (closer !== undefined) codeClosers.set(index, closer);
      laterRuns.set(mark, index);
    }
  }
  const hidden = new Set<number>();
  let opener: number | undefined;
  for (let index = 0; index < marks.length; index++) {
    const { at, mark } = marks[index]!;
    if (mark.startsWith("\n")) {
      opener = undefined;
    } else if (mark.startsWith("`")) {
      const closer = codeClosers.get(index);
      if (closer !== undefined) {
        hidden.add(index).add(closer);
        index = closer;
      } else if (
        mark.length >= 3 &&
        /(?:^|\n) {0,3}$/.test(context.slice(Math.max(0, at - 4), at))
      ) {
        // A fence may run to the end of a block; an unmatched inline mark is literal text.
        hidden.add(index);
      }
    } else if (opener !== undefined && /\S/.test(context[at - 1] ?? " ")) {
      hidden.add(opener).add(index);
      opener = undefined;
    } else if (/\S/.test(context[at + 2] ?? " ")) {
      opener = index;
    }
  }
  const last = end - from;
  let cursor = start - from;
  let shown = "";
  for (const index of Array.from(hidden).sort((a, b) => a - b)) {
    const { at, mark } = marks[index]!;
    if (at >= last) break;
    if (at + mark.length <= cursor) continue;
    shown += context.slice(cursor, Math.max(cursor, at));
    cursor = at + mark.length;
  }
  return shown + context.slice(cursor, last);
}

/**
 * Up to 240 characters starting a few words before the match at `matchStart`,
 * whitespace collapsed, with ellipses where the text was cut. The client finds
 * the highlights again in the result.
 */
export function buildSearchSnippet(text: string, matchStart: number): string {
  let start = Math.max(0, matchStart - SNIPPET_LEAD);
  const wordStart = text.slice(start, matchStart).search(/\s/);
  if (start > 0 && wordStart !== -1) start += wordStart + 1;
  // Cut between characters, not inside an emoji's surrogate pair or before a detached mark.
  while (
    start < matchStart &&
    (isLowSurrogate(text.charCodeAt(start)) || ATTACHED.test(text.slice(start, start + 2)))
  )
    start++;
  if (start > 0 && start < text.length && !hasSimpleGraphemesAround(text, start)) {
    // Start at a pair that resets flag pairing. Starting at LF also resets it.
    let segmentStart = start;
    while (segmentStart > 0 && !hasSimpleGraphemesAround(text, segmentStart)) {
      segmentStart--;
    }
    const segmentEnd = Math.min(text.length, start + SNIPPET_LENGTH * 2);
    const grapheme = graphemeSegmenter()
      .segment(text.slice(segmentStart, segmentEnd))
      .containing(start - segmentStart);
    if (grapheme && grapheme.index < start - segmentStart) {
      const graphemeStart = segmentStart + grapheme.index;
      const afterGrapheme = graphemeStart + grapheme.segment.length;
      if (afterGrapheme <= matchStart) {
        start = afterGrapheme;
      } else if (matchStart - graphemeStart <= SNIPPET_LEAD) {
        start = graphemeStart;
      }
    }
  }
  // Collapsing whitespace shortens the text, so read more of it.
  let rawEnd = Math.min(text.length, start + SNIPPET_LENGTH * 2);
  if (rawEnd < text.length) {
    if (text[rawEnd - 1] === "\r" && text[rawEnd] === "\n") {
      rawEnd++;
    } else if (!hasSimpleGraphemesAround(text, rawEnd)) {
      const lastRaw = graphemeSegmenter()
        .segment(text.slice(start, rawEnd + SNIPPET_LENGTH))
        .containing(rawEnd - start - 1);
      if (lastRaw) rawEnd = start + lastRaw.index + lastRaw.segment.length;
    }
  }
  const shown = sliceWithoutMarks(text, start, rawEnd).replace(/\s+/g, " ").trim();
  // Stop between grapheme clusters: half a flag or a joined emoji draws as another character.
  let end = Math.min(shown.length, SNIPPET_LENGTH - 2);
  if (end < shown.length && !hasSimpleGraphemesAround(shown, end)) {
    end = graphemeSegmenter().segment(shown).containing(end)?.index ?? end;
  }
  const cut = end < shown.length || rawEnd < text.length;
  return `${start > 0 ? "…" : ""}${shown.slice(0, end)}${cut ? "…" : ""}`;
}

const visibleMessage = (sql: SqlClient.SqlClient, includeQuestionAnswers = false) => sql`
      -- Answers to an agent's question show inside its question card; callers that
      -- support question-card targets opt in with includeQuestionAnswers.
      ${includeQuestionAnswers ? sql`1 = 1` : sql`messages.message_id NOT LIKE 'async-answer:%'`}
      -- Nor can they reach a rolled-back turn, or a message of a stopped turn
      -- that no shown item carries, such as a queued prompt that never ran.
      AND NOT EXISTS (
        SELECT 1 FROM orchestration_v2_projection_runs AS runs
        WHERE runs.run_id = messages.run_id
          AND (
            runs.status = 'rolled_back'
            OR (
              runs.status = 'cancelled'
              AND NOT EXISTS (
                SELECT 1 FROM orchestration_v2_projection_turn_items AS items
                -- Seeks migration 94's message index rather than reading every item of
                -- the run; + drops the column's affinity, which would stop the seek.
                WHERE items.thread_id = messages.thread_id
                  AND items.type IN ('user_message', 'assistant_message')
                  AND json_valid(items.payload_json)
                  AND json_extract(items.payload_json, '$.messageId') = +messages.message_id
                  AND items.run_id = runs.run_id
                  AND (
                    json_extract(items.payload_json, '$.inputIntent') IS NOT 'queued_turn'
                    OR json_extract(runs.payload_json, '$.startedAt') IS NOT NULL
                  )
              )
            )
          )
      )
`;

// Mirrors threadVisibleTo. Apply before any limit so private history cannot crowd out a hit.
const readableThread = (sql: SqlClient.SqlClient, person: string | null) => sql`
  ${searchableThreadCondition(sql)}
  AND (${person} IS NULL
    OR json_extract(threads.payload_json, '$.ownerSubject') = ${person}
    OR EXISTS (
      SELECT 1 FROM json_each(threads.payload_json, '$.sharedWith') WHERE value = ${person}
    ))
`;

// Settled predicates repeat the active shell index expressions so SQLite filters on the index
// before it reads and parses payload_json.
export const olderSettledTitleCandidatesQuery = (
  sql: SqlClient.SqlClient,
  {
    before,
    projectIds,
    threadIds,
    person,
  }: {
    readonly before: string;
    readonly projectIds: string | null;
    readonly threadIds: string | null;
    readonly person: string | null;
  },
) => sql`
  SELECT
    threads.thread_id AS id,
    json_extract(threads.payload_json, '$.title') AS title,
    json_extract(threads.payload_json, '$.branch') AS branch,
    json_extract(threads.payload_json, '$.pullRequests') AS "pullRequests",
    json_extract(threads.payload_json, '$.linkedPullRequest') AS "linkedPullRequest",
    json_extract(threads.payload_json, '$.branchPullRequest') AS "branchPullRequest",
    json_extract(threads.payload_json, '$.issues') AS issues,
    json_extract(threads.payload_json, '$.opens') AS opens,
    json_extract(threads.payload_json, '$.createdAt') AS "createdAt",
    COALESCE(projects.title, '') AS "projectTitle",
    json_extract(threads.payload_json, '$.createdBy') AS "createdBy",
    json_extract(threads.payload_json, '$.pinnedAt') AS "pinnedAt"
  FROM orchestration_v2_projection_threads AS threads
  LEFT JOIN projection_projects AS projects
    ON projects.project_id = threads.project_id
  WHERE (CASE WHEN json_valid(threads.payload_json) THEN json_extract(threads.payload_json, '$.settledOverride') END) = 'settled'
    AND (CASE WHEN json_valid(threads.payload_json) THEN json_extract(threads.payload_json, '$.settledAt') END) < ${before}
    AND ${readableThread(sql, person)}
    ${threadIds === null ? sql`` : sql`AND threads.thread_id IN (SELECT value FROM json_each(${threadIds}))`}
    AND threads.archived_at IS NULL
    ${projectIds === null ? sql`` : sql`AND threads.project_id IN (SELECT value FROM json_each(${projectIds}))`}
`;

// Both paths narrow Latin tokens with Latin-1 and Extended-A/B/Additional accent variants.
// Without an index that serves the query, scan the same eligible messages;
// accented queries and non-Latin case can still miss: "fermée"/"fermee", "ОШИБКА"/"ошибка".
export const messageHitsQuery = (
  sql: SqlClient.SqlClient,
  {
    match,
    cjkMatch,
    substrings,
    shortSpellings,
    hitLimit,
    projectIds,
    threadIds,
    person,
    includeQuestionAnswers,
  }: typeof SearchRequest.Encoded,
) => {
  const index = sql.literal(
    cjkMatch === null ? "orchestration_v2_message_search" : "orchestration_v2_message_cjk_search",
  );
  const indexMatch = cjkMatch ?? match;
  // Without an FTS index, a small explicit scope is cheaper to scan via the thread index
  // than to read all messages. With an FTS index, always drive from fts_hits: probing FTS5
  // by rowid with MATCH runs a virtual-table lookup per message, which takes seconds on long threads.
  const scopedScan = indexMatch === null && threadIds !== undefined && threadIds.length <= 20;
  const ftsHits = indexMatch !== null;
  const source = ftsHits
    ? sql`
        FROM fts_hits
        CROSS JOIN orchestration_v2_projection_messages AS messages
          ON messages.rowid = fts_hits.rowid
        INNER JOIN eligible ON eligible.thread_id = messages.thread_id
        WHERE ${nonPlaceholderMessageCondition(sql)}
      `
    : scopedScan
      ? sql`
          FROM eligible
          CROSS JOIN orchestration_v2_projection_messages AS messages
            INDEXED BY orchestration_v2_projection_messages_thread_created_idx
            ON messages.thread_id = eligible.thread_id
          WHERE ${indexedMessageCondition(sql)}
        `
      : sql`
          FROM orchestration_v2_projection_messages AS messages
          INNER JOIN eligible ON eligible.thread_id = messages.thread_id
          WHERE ${indexedMessageCondition(sql)}
        `;
  return sql`
    WITH eligible AS MATERIALIZED (
      SELECT threads.thread_id, threads.project_id
      FROM orchestration_v2_projection_threads AS threads
      WHERE ${readableThread(sql, person)}
        ${threadIds === undefined ? sql`` : sql`AND threads.thread_id IN (SELECT value FROM json_each(${encodeThreadIds(threadIds)}))`}
        ${projectIds === null ? sql`` : sql`AND threads.project_id IN (SELECT value FROM json_each(${projectIds}))`}
    )${
      ftsHits
        ? sql`,
          fts_hits AS (
            SELECT ${index}.rowid AS rowid
            FROM ${index}
            WHERE ${index} MATCH ${indexMatch}
            ORDER BY ${index}.rowid DESC
            -- Seszat searches all history: a limit here would drop an older message, or a
            -- person's own hits behind other people's. Hits are read until enough pass.
          )`
        : sql``
    }
    SELECT
      messages.message_id AS "messageId",
      messages.thread_id AS "threadId",
      eligible.project_id AS "projectId",
      messages.role AS source,
      COALESCE(messages.search_text, json_extract(messages.payload_json, '$.text')) AS text,
      messages.search_text IS NOT NULL AS "hasSearchText",
      messages.created_at AS "messageCreatedAt"
    ${source}
      AND ${visibleMessage(sql, includeQuestionAnswers === true)}
      -- SQLite normalizes each message once per filter, even when json_each has no rows.
      ${
        substrings === "[]"
          ? sql``
          : sql`
            AND NOT EXISTS (
              SELECT 1 FROM (SELECT ${unaccentedMessageSearchText(sql)} AS text) AS message,
                json_each(${substrings}) AS substring
              WHERE instr(lower(message.text), json_extract(substring.value, '$.token')) = 0
                AND NOT (
                  (json_extract(substring.value, '$.needsGlob') OR ${sql.literal(MESSAGE_HOLDS_ACCENTED_LATIN)})
                  AND message.text GLOB json_extract(substring.value, '$.accentInsensitive')
                )
            )
          `
      }
      ${
        shortSpellings === "[]"
          ? sql``
          : sql`
            AND NOT EXISTS (
              SELECT 1 FROM (SELECT ${unaccentedMessageSearchText(sql)} AS text) AS message,
                json_each(${shortSpellings}) AS token
              WHERE NOT EXISTS (
                SELECT 1 FROM json_each(token.value) AS spelling
                WHERE instr(message.text, spelling.value) > 0
              )
            )
          `
      }
    -- The index's own rowid, so FTS5 returns hits newest first and stops at
    -- the limit; ordering by the messages table's rowid sorts every hit.
    ORDER BY ${ftsHits ? sql`fts_hits.rowid` : sql`messages.rowid`} DESC
    LIMIT ${hitLimit}
  `;
};

const contextCount = (value: number | undefined) => Math.min(10, Math.max(0, value ?? 3));
const decodeContextRows = Schema.decodeUnknownEffect(
  Schema.Array(
    OrchestrationV2ContextMessage.mapFields((fields) => ({
      ...fields,
      author: Schema.NullOr(Schema.String),
      attachments: Schema.fromJsonString(Schema.Array(OrchestrationV2ContextAttachment)),
      streaming: Schema.BooleanFromBit,
      createdAt: Schema.DateTimeUtcFromString,
      updatedAt: Schema.DateTimeUtcFromString,
    })),
  ),
);
const decodeThread = Schema.decodeUnknownEffect(
  Schema.fromJsonString(OrchestrationV2AppThreadJson),
);

const TitleCandidateRow = Schema.Struct({
  thread: Schema.fromJsonString(OrchestrationV2AppThreadJson),
  projectTitle: Schema.String,
});

const LatestUserMessageRow = Schema.Struct({
  threadId: ThreadId,
  latestUserMessageAt: Schema.NullOr(IsoDateTime),
  hasAnyUserRoleMessage: Schema.Number,
});

export interface ThreadSearchHit {
  readonly threadId: ThreadId;
  /** Null for a repository-free conversation. */
  readonly projectId: ProjectId | null;
  readonly title: string;
  readonly source: "title" | OrchestrationThreadSearchSource;
  readonly snippet?: string;
  readonly messageId?: MessageId;
  readonly createdAt?: string;
  readonly messageCreatedAt?: string | null;
}

export class ThreadSearch extends Context.Service<
  ThreadSearch,
  {
    /** Message text matches, for clients that rank their own thread list. */
    readonly search: (
      input: OrchestrationSearchThreadsInput &
        Pick<
          OrchestrationV2SearchThreadsInput,
          "projectIds" | "threadIds" | "includeQuestionAnswers"
        >,
      person: string | null,
    ) => Effect.Effect<OrchestrationV2SearchThreadsResult, ThreadSearchError>;
    /**
     * Title, branch, pull request, and project matches ranked as the command
     * palette ranks them, enriched with the best message when both match.
     */
    readonly searchThreads: (
      input: OrchestrationSearchThreadsInput & { readonly projectId?: ProjectId | undefined },
      person: string | null,
    ) => Effect.Effect<{ readonly matches: ReadonlyArray<ThreadSearchHit> }, ThreadSearchError>;
    /**
     * The settled threads before `before` that clients omitting older settled threads should
     * receive for a query: the best title, branch, pull request and project matches, ranked as
     * the palette ranks them, then the older ones among `messageThreadIds`, in their order.
     */
    readonly searchOlderSettled: (
      input: {
        readonly query: string;
        readonly before: string;
        readonly threadIds?: ReadonlyArray<ThreadId> | undefined;
        readonly projectIds?: ReadonlyArray<ProjectId> | undefined;
        /** The caller's name for this environment, which its palette also matches. */
        readonly environmentLabel?: string | undefined;
        readonly messageThreadIds: ReadonlyArray<ThreadId>;
      },
      person: string | null,
    ) => Effect.Effect<ReadonlyArray<ThreadId>, ThreadSearchError>;
    readonly getMessageContext: (
      input: OrchestrationV2GetMessageContextInput,
      person: string | null,
    ) => Effect.Effect<OrchestrationV2GetMessageContextResult, ThreadSearchError>;
  }
>()("@seszat/server/orchestration-v2/ThreadSearch") {}

// Title rows a client gets per search: the best ones, since a common word can match every thread.
// Each message hit gets its row: lists show every hit, and the search already caps the hits.
const OLDER_SETTLED_TITLE_ROWS = 15;

// Only the fields the palette scorer reads, so an interactive search does not decode payloads.
const OlderSettledTitleRow = Schema.Struct({
  id: ThreadId,
  title: Schema.String,
  branch: Schema.NullOr(Schema.String),
  pullRequests: Schema.NullOr(Schema.fromJsonString(Schema.Array(ThreadPullRequestLink))),
  linkedPullRequest: Schema.NullOr(Schema.fromJsonString(ThreadLinkedPullRequest)),
  branchPullRequest: Schema.NullOr(Schema.fromJsonString(ThreadLinkedPullRequest)),
  issues: Schema.NullOr(Schema.fromJsonString(Schema.Array(ThreadIssueLink))),
  opens: Schema.NullOr(Schema.String),
  createdAt: IsoDateTime,
  createdBy: Schema.NullOr(Schema.String),
  pinnedAt: Schema.NullOr(Schema.String),
  projectTitle: Schema.String,
});

const isUntouchedAutomated = (
  createdBy: string | null | undefined,
  latestUserMessageAt: string | null,
  hasAnyUserRoleMessage: number,
  opens: ThreadSearchSubject["opens"],
): boolean =>
  latestUserMessageAt === null &&
  opens === null &&
  ((createdBy !== null && createdBy !== undefined && createdBy !== "user") ||
    hasAnyUserRoleMessage > 0);

/** @public */
export const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  const searchRows = SqlSchema.findAll({
    Request: SearchRequest,
    Result: SearchRow,
    execute: (request) => messageHitsQuery(sql, request),
  });

  const cardAnswerSearchRows = SqlSchema.findAll({
    Request: Schema.Struct({
      threadIds: Schema.optionalKey(Schema.Array(ThreadId)),
      projectIds: Schema.NullOr(TokenList),
      person: Schema.NullOr(Schema.String),
    }),
    Result: QuestionCardSearchRow,
    execute: ({ threadIds, projectIds, person }) => sql`
      WITH eligible AS MATERIALIZED (
        SELECT threads.thread_id, threads.project_id
        FROM orchestration_v2_projection_threads AS threads
        WHERE ${readableThread(sql, person)}
          ${threadIds === undefined ? sql`` : sql`AND threads.thread_id IN (SELECT value FROM json_each(${encodeThreadIds(threadIds)}))`}
          ${projectIds === null ? sql`` : sql`AND threads.project_id IN (SELECT value FROM json_each(${projectIds}))`}
      )
      SELECT
        items.thread_id AS "threadId",
        eligible.project_id AS "projectId",
        items.payload_json AS "payloadJson",
        COALESCE(
          json_extract(items.payload_json, '$.completedAt'),
          items.updated_at,
          json_extract(items.payload_json, '$.startedAt')
        ) AS "createdAt"
      FROM orchestration_v2_projection_turn_items AS items
      INNER JOIN eligible ON eligible.thread_id = items.thread_id
      WHERE items.type = 'user_input_request'
        AND items.status != 'cancelled'
        AND json_valid(items.payload_json)
        AND json_type(items.payload_json, '$.questionAnswer') IS NOT NULL
        AND NOT EXISTS (
          SELECT 1 FROM orchestration_v2_projection_runs AS runs
          WHERE runs.run_id = items.run_id
            AND runs.status = 'rolled_back'
        )
        AND NOT EXISTS (
          SELECT 1 FROM orchestration_v2_projection_messages AS messages
          WHERE messages.thread_id = items.thread_id
            AND messages.message_id = 'async-answer:' || json_extract(items.payload_json, '$.questionAnswer.requestId')
            AND ${visibleMessage(sql, true)}
        )
      ORDER BY "createdAt" DESC, items.turn_item_id DESC
    `,
  });

  const threadOpens = SqlSchema.findAll({
    Request: Schema.Struct({ threadIds: TokenList }),
    Result: ThreadOpensRow,
    execute: ({ threadIds }) => sql`
      SELECT
        threads.thread_id AS "threadId",
        json_extract(threads.payload_json, '$.opens') AS opens,
        json_extract(threads.payload_json, '$.createdAt') AS "createdAt",
        ${latestUserMessageAt(sql)} AS "latestUserMessageAt",
        ${hasAnyUserRoleMessage(sql)} AS "hasAnyUserRoleMessage",
        json_extract(threads.payload_json, '$.createdBy') AS "createdBy",
        json_extract(threads.payload_json, '$.settledOverride') AS "settledOverride",
        json_extract(threads.payload_json, '$.pinnedAt') AS "pinnedAt"
      FROM orchestration_v2_projection_threads AS threads
      WHERE threads.thread_id IN (SELECT value FROM json_each(${threadIds}))
    `,
  });

  const latestUserMessagesByThread = SqlSchema.findAll({
    Request: Schema.Struct({ threadIds: TokenList }),
    Result: LatestUserMessageRow,
    execute: ({ threadIds }) => sql`
      SELECT
        threads.thread_id AS "threadId",
        ${latestUserMessageAt(sql)} AS "latestUserMessageAt",
        ${hasAnyUserRoleMessage(sql)} AS "hasAnyUserRoleMessage"
      FROM orchestration_v2_projection_threads AS threads
      WHERE threads.thread_id IN (SELECT value FROM json_each(${threadIds}))
    `,
  });

  const titleCandidates = SqlSchema.findAll({
    Request: Schema.Struct({
      projectId: Schema.NullOr(ProjectId),
      person: Schema.NullOr(Schema.String),
    }),
    Result: TitleCandidateRow,
    execute: ({ projectId, person }) => sql`
      SELECT
        threads.payload_json AS thread,
        COALESCE(projects.title, '') AS "projectTitle"
      FROM orchestration_v2_projection_threads AS threads
      LEFT JOIN projection_projects AS projects
        ON projects.project_id = threads.project_id
      WHERE ${readableThread(sql, person)}
        ${projectId === null ? sql`` : sql`AND threads.project_id = ${projectId}`}
    `,
  });

  const olderSettledTitleCandidates = SqlSchema.findAll({
    Request: Schema.Struct({
      before: Schema.String,
      person: Schema.NullOr(Schema.String),
      projectIds: Schema.NullOr(TokenList),
      threadIds: Schema.NullOr(TokenList),
    }),
    Result: OlderSettledTitleRow,
    execute: (request) => olderSettledTitleCandidatesQuery(sql, request),
  });

  const olderSettledIds = SqlSchema.findAll({
    Request: Schema.Struct({
      before: Schema.String,
      person: Schema.NullOr(Schema.String),
      threadIds: TokenList,
      projectIds: Schema.NullOr(TokenList),
    }),
    Result: Schema.Struct({ id: ThreadId }),
    execute: ({ before, threadIds, projectIds, person }) => sql`
      SELECT threads.thread_id AS id
      FROM orchestration_v2_projection_threads AS threads
      WHERE threads.thread_id IN (SELECT value FROM json_each(${threadIds}))
        AND (CASE WHEN json_valid(threads.payload_json) THEN json_extract(threads.payload_json, '$.settledOverride') END) = 'settled'
        AND (CASE WHEN json_valid(threads.payload_json) THEN json_extract(threads.payload_json, '$.settledAt') END) < ${before}
        AND ${readableThread(sql, person)}
        AND threads.archived_at IS NULL
        AND (${projectIds} IS NULL
          OR threads.project_id IN (SELECT value FROM json_each(${projectIds})))
    `,
  });

  const read = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    sql.withTransaction(effect).pipe(
      NodeSqliteClient.readOnly,
      Effect.mapError(
        (cause) =>
          new ThreadSearchError({
            operation: Schema.isSchemaError(cause) ? "decode" : "query",
            cause,
          }),
      ),
    );

  // A project scope applies before ranking, so other projects' stronger hits
  // cannot use up the limit.
  const searchMessages = Effect.fn("ThreadSearch.search")(function* (
    input: OrchestrationSearchThreadsInput & {
      readonly threadIds?: ReadonlyArray<ThreadId>;
      readonly projectIds: ReadonlyArray<ProjectId> | null;
      readonly person: string | null;
      readonly includeQuestionAnswers?: boolean;
      /** Off for an agent's search, which has no use for the user's picks. */
      readonly picks?: boolean;
    },
  ) {
    // One message per thread: the best word match, then what the user wrote,
    // since that is what they remember asking, then the newest by when it was
    // written. Row order is not age: imported histories arrive in one batch.
    type Hit = {
      readonly row: typeof SearchRow.Type;
      /** The message as it reads, links as their text. */
      readonly text: string;
      readonly quality: number;
      readonly offset: number;
    };
    const limit = input.limit ?? 50;
    const includeQuestionAnswers = input.includeQuestionAnswers === true;
    const rows = yield* read(
      Effect.gen(function* () {
        const indexes = yield* sql<{ readonly name: string }>`
          SELECT name FROM sqlite_master
          WHERE name IN ('orchestration_v2_message_search', 'orchestration_v2_message_cjk_search')
        `;
        const has = (name: string) => indexes.some((index) => index.name === name);
        const messageSearch = buildMessageSearch(
          input.query,
          has("orchestration_v2_message_search"),
          has("orchestration_v2_message_cjk_search"),
        );
        if (messageSearch === null) return [];
        const messageRows = yield* searchRows({
          ...messageSearch,
          ...(input.threadIds === undefined ? {} : { threadIds: input.threadIds }),
          projectIds: input.projectIds,
          person: input.person,
          includeQuestionAnswers,
        });
        if (!includeQuestionAnswers || input.threadIds?.length === 0) return messageRows;
        const cardRows = yield* cardAnswerSearchRows({
          ...(input.threadIds === undefined ? {} : { threadIds: input.threadIds }),
          projectIds: input.projectIds,
          person: input.person,
        });
        if (cardRows.length === 0) return messageRows;
        const cardHits: Array<typeof SearchRow.Type> = [];
        for (const cardRow of cardRows) {
          const decoded = decodeQuestionCard(cardRow.payloadJson);
          if (Option.isNone(decoded)) continue;
          const card = decoded.value;
          if (claudeResumeCompactionAge(card.questionAnswer) !== null) continue;
          const { text } = formatQuestionCardAnswer(card);
          if (!text) continue;
          cardHits.push({
            messageId: MessageId.make(card.id),
            threadId: cardRow.threadId,
            projectId: cardRow.projectId,
            source: "user",
            text,
            hasSearchText: 0,
            messageCreatedAt: cardRow.createdAt,
          });
        }
        return cardHits.length === 0 ? messageRows : [...messageRows, ...cardHits];
      }),
    );
    const best = new Map<ThreadId, Hit>();
    // Keep distinct passages for scoped history, but still score repeated hits per thread.
    const passages: Hit[] | undefined = input.threadIds === undefined ? undefined : [];
    // Matching messages per thread at its best quality: a thread that keeps
    // using the word ranks above a passing mention, and weaker hits ("Trust"
    // for "rust") never add to a whole word's count.
    const hitCounts = new Map<ThreadId, number>();
    const hitCount = (threadId: ThreadId) => hitCounts.get(threadId) ?? 1;
    const matchMessage = messageMatcher(input.query);
    for (const row of rows) {
      // A thread shows a link as its text, so messages are matched as they read. Webhook URL
      // tokens are withheld before matching, so a snippet cut inside the URL has none.
      // search_text is already the readable text; streaming rows have none yet.
      const readable = row.hasSearchText === 1 ? row.text : plainSearchText(row.text);
      const clean = row.messageId.startsWith("async-answer:")
        ? sanitizeQuestionAnswerText(readable)
        : readable;
      const text = clean.includes("/hooks/") ? withoutWebhookUrlToken(clean) : clean;
      const match = matchMessage(text);
      if (match === null) continue;
      passages?.push({ row, text, quality: match.quality, offset: match.offset });
      const current = best.get(row.threadId);
      if (current === undefined || match.quality > current.quality) {
        hitCounts.set(row.threadId, 1);
        best.set(row.threadId, { row, text, quality: match.quality, offset: match.offset });
      } else if (match.quality === current.quality) {
        hitCounts.set(row.threadId, hitCount(row.threadId) + 1);
        const hitIsUser = row.source === "user";
        const currentIsUser = current.row.source === "user";
        if (
          (hitIsUser && !currentIsUser) ||
          (hitIsUser === currentIsUser &&
            (current.row.messageCreatedAt ?? "").localeCompare(row.messageCreatedAt ?? "") < 0)
        ) {
          best.set(row.threadId, { row, text, quality: match.quality, offset: match.offset });
        }
      }
    }
    // Ranked as clients rank them, with picks and use, before the limit cuts:
    // a thread picked for this query must come back even when it only
    // matches in a few old messages.
    const opens = best.size === 0 ? [] : yield* read(threadOpens({ threadIds: [...best.keys()] }));
    const subjectById = new Map(
      opens.map((row): [ThreadId, ThreadSearchSubject] => {
        const decodedOpens = Option.getOrNull(decodeThreadOpens(row.opens));
        return [
          row.threadId,
          {
            title: "",
            activityAt: Date.parse(row.latestUserMessageAt ?? row.createdAt),
            opens: decodedOpens,
            untouchedAutomated: isUntouchedAutomated(
              row.createdBy,
              row.latestUserMessageAt,
              row.hasAnyUserRoleMessage,
              decodedOpens,
            ),
            settled: row.settledOverride === "settled",
            pinned: row.pinnedAt !== null,
          },
        ];
      }),
    );
    const now = DateTime.toEpochMillis(yield* DateTime.now);
    const ranked = rankMessageMatches(
      (passages ?? [...best.values()]).map((hit) => ({
        ...hit,
        source: hit.row.source,
        hits: hitCount(hit.row.threadId),
        messageCreatedAt: hit.row.messageCreatedAt,
      })),
      (hit) => subjectById.get(hit.row.threadId),
      foldSearchQuery(input.query),
      now,
      { picks: input.picks ?? true },
    );
    // Every thread's best passage precedes any second one, so a thread with many hits
    // cannot fill the limit and hide the others.
    const seen = new Set<ThreadId>();
    const first: typeof ranked = [];
    const more: typeof ranked = [];
    for (const hit of ranked) {
      (seen.has(hit.row.threadId) ? more : first).push(hit);
      seen.add(hit.row.threadId);
    }
    return {
      matches: [...first, ...more].slice(0, limit).map(({ row, text, quality, offset }) => ({
        hits: hitCount(row.threadId),
        threadId: row.threadId,
        messageId: row.messageId,
        projectId: row.projectId,
        source: row.source,
        snippet: buildSearchSnippet(text, offset),
        messageCreatedAt: row.messageCreatedAt,
        createdAt: row.messageCreatedAt,
        quality,
      })),
    };
  });

  const search: ThreadSearch["Service"]["search"] = (input, person) =>
    searchMessages({ ...input, person, projectIds: input.projectIds ?? null });

  const emptyLatest = { latestUserMessageAt: null, hasAnyUserRoleMessage: 0 } as const;
  const rankTitles = Effect.fn("ThreadSearch.rankTitles")(function* <Row>(input: {
    readonly candidates: ReadonlyArray<Row>;
    readonly idOf: (row: Row) => ThreadId;
    readonly subjectOf: (
      row: Row,
      latest: {
        readonly latestUserMessageAt: string | null;
        readonly hasAnyUserRoleMessage: number;
      },
    ) => ThreadSearchSubject;
    readonly normalizedQuery: string;
    readonly now: number;
    readonly picks: boolean;
  }) {
    // Filter matches first so latestUserMessageAt only scans matched threads, not all history.
    const baseSubjects = new Map<Row, ThreadSearchSubject>();
    const baseSubjectOf = (row: Row) => {
      let subject = baseSubjects.get(row);
      if (subject === undefined) {
        subject = input.subjectOf(row, emptyLatest);
        baseSubjects.set(row, subject);
      }
      return subject;
    };
    const noTypoOptions = { typos: false, picks: input.picks } as const;
    const typoOptions = { typos: true, picks: input.picks } as const;
    const matched = rankSearchItems(input.candidates, (row, options) =>
      scoreThreadSearch(
        input.normalizedQuery,
        baseSubjectOf(row),
        input.now,
        options.typos ? typoOptions : noTypoOptions,
      ),
    );
    if (matched.length <= 1) return matched;
    const latestRows = yield* read(
      latestUserMessagesByThread({ threadIds: matched.map(({ item }) => input.idOf(item)) }),
    );
    if (
      latestRows.every((row) => row.latestUserMessageAt === null && row.hasAnyUserRoleMessage === 0)
    ) {
      return matched;
    }
    const latestById = new Map(latestRows.map((row) => [row.threadId, row] as const));
    return rankSearchItems(
      matched.map(({ item }) => item),
      (row, options) => {
        const latest = latestById.get(input.idOf(row));
        const subject =
          latest === undefined ||
          (latest.latestUserMessageAt === null && latest.hasAnyUserRoleMessage === 0)
            ? baseSubjectOf(row)
            : input.subjectOf(row, latest);
        return scoreThreadSearch(
          input.normalizedQuery,
          subject,
          input.now,
          options.typos ? typoOptions : noTypoOptions,
        );
      },
    );
  });

  const searchThreads: ThreadSearch["Service"]["searchThreads"] = Effect.fn(
    "ThreadSearch.searchThreads",
  )(function* (input, person) {
    const limit = input.limit ?? 50;
    const normalizedQuery = foldSearchQuery(input.query);
    const now = DateTime.toEpochMillis(yield* DateTime.now);
    const candidates = yield* read(titleCandidates({ projectId: input.projectId ?? null, person }));
    const titleById = new Map(candidates.map((row) => [row.thread.id, row.thread.title] as const));
    const titleRanked = yield* rankTitles({
      candidates,
      idOf: (row) => row.thread.id,
      subjectOf: (row, latest) => {
        const opens = row.thread.opens ?? null;
        return {
          id: row.thread.id,
          title: row.thread.title,
          branch: row.thread.branch,
          projectTitle: row.projectTitle,
          pullRequests: threadSearchPullRequests(row.thread),
          ...(row.thread.issues ? { issues: row.thread.issues } : {}),
          // Like the clients: what the user last wrote, else when the thread began.
          activityAt: Date.parse(
            latest.latestUserMessageAt ?? DateTime.formatIso(row.thread.createdAt),
          ),
          opens,
          untouchedAutomated: isUntouchedAutomated(
            row.thread.createdBy,
            latest.latestUserMessageAt,
            latest.hasAnyUserRoleMessage,
            opens,
          ),
          settled: row.thread.settledOverride === "settled",
          pinned: row.thread.pinnedAt != null,
        };
      },
      normalizedQuery,
      now,
      // An agent's search has no use for the user's palette picks.
      picks: false,
    });
    const { matches } = yield* searchMessages({
      query: input.query,
      // A matching title still needs its message even when other messages rank above it.
      limit: MESSAGE_CANDIDATE_LIMIT,
      projectIds: input.projectId === undefined ? null : [input.projectId],
      person,
      picks: false,
    });
    const byId = new Map(matches.map((hit) => [hit.threadId, hit]));
    const titleHits: ThreadSearchHit[] = titleRanked.slice(0, limit).map(({ item }) => {
      const match = byId.get(item.thread.id);
      byId.delete(item.thread.id);
      return {
        threadId: item.thread.id,
        projectId: item.thread.projectId,
        title: item.thread.title,
        source: "title",
        ...match,
      };
    });
    const messageHits = [...byId.values()]
      .filter((match) => titleById.has(match.threadId))
      .map((match) => ({ ...match, title: titleById.get(match.threadId)! }));
    const enriched = titleHits.filter((hit) => hit.messageId !== undefined).length;
    const messageSlots = Math.min(
      messageHits.length,
      Math.max(0, Math.floor(limit / 5) - enriched),
    );
    return {
      matches: [...titleHits.slice(0, limit - messageSlots), ...messageHits].slice(0, limit),
    };
  });

  const searchOlderSettled: ThreadSearch["Service"]["searchOlderSettled"] = Effect.fn(
    "ThreadSearch.searchOlderSettled",
  )(function* (
    { query, before, projectIds, threadIds, environmentLabel, messageThreadIds },
    person,
  ) {
    const normalizedQuery = foldSearchQuery(query);
    const now = DateTime.toEpochMillis(yield* DateTime.now);
    const candidates = yield* read(
      olderSettledTitleCandidates({
        before,
        projectIds: projectIds ?? null,
        threadIds: threadIds ?? null,
        person,
      }),
    );
    const allowed = threadIds === undefined ? null : new Set(threadIds);
    const ranked = yield* rankTitles({
      candidates,
      idOf: (row) => row.id,
      subjectOf: (row, latest) => {
        const opens = Option.getOrNull(decodeThreadOpens(row.opens));
        return {
          id: row.id,
          title: row.title,
          branch: row.branch,
          projectTitle: row.projectTitle,
          environmentLabel: environmentLabel ?? null,
          pullRequests: threadSearchPullRequests({
            pullRequests: row.pullRequests ?? undefined,
            linkedPullRequest: row.linkedPullRequest,
            branchPullRequest: row.branchPullRequest,
          }),
          ...(row.issues ? { issues: row.issues } : {}),
          // Like the clients: what the user last wrote, else when the thread began.
          activityAt: Date.parse(latest.latestUserMessageAt ?? row.createdAt),
          opens,
          untouchedAutomated: isUntouchedAutomated(
            row.createdBy,
            latest.latestUserMessageAt,
            latest.hasAnyUserRoleMessage,
            opens,
          ),
          settled: true,
          pinned: row.pinnedAt !== null,
        };
      },
      normalizedQuery,
      now,
      picks: true,
    });
    const titleIds = ranked.slice(0, OLDER_SETTLED_TITLE_ROWS).map(({ item }) => item.id);
    const shown = new Set(titleIds);
    const messageCandidates = [...new Set(messageThreadIds)].filter(
      (id) => !shown.has(id) && (!allowed || allowed.has(id)),
    );
    const older =
      messageCandidates.length === 0
        ? new Set<ThreadId>()
        : new Set(
            (yield* read(
              olderSettledIds({
                before,
                person,
                threadIds: messageCandidates,
                projectIds: projectIds ?? null,
              }),
            )).map((row) => row.id),
          );
    return [...titleIds, ...messageCandidates.filter((id) => older.has(id))];
  });

  const getMessageContext: ThreadSearch["Service"]["getMessageContext"] = Effect.fn(
    "ThreadSearch.getMessageContext",
  )(function* (input, person) {
    const { threadId, messageId, turnItemId } = input;
    const includeQuestionAnswers = input.includeQuestionAnswers === true;
    const [row] = yield* sql<{ thread: string }>`
        SELECT threads.payload_json AS thread
        FROM orchestration_v2_projection_threads AS threads
        WHERE threads.thread_id = ${threadId} AND ${readableThread(sql, person)}
      `;
    if (!row) return null;
    const thread = yield* decodeThread(row.thread);
    const conversation = sql`
        FROM orchestration_v2_projection_messages AS messages
        WHERE messages.thread_id = ${threadId}
          AND messages.role IN ('user', 'assistant')
          AND ${visibleMessage(sql, includeQuestionAnswers)}
      `;
    const cardAttachmentsByRequestId = new Map<
      string,
      ReadonlyArray<typeof OrchestrationV2ContextAttachment.Type>
    >();
    type CardContextEntry = {
      readonly at: string;
      readonly id: MessageId;
      readonly message: typeof OrchestrationV2ContextMessage.Type;
    };
    const cardOnlyEntries: Array<CardContextEntry> = [];
    if (includeQuestionAnswers) {
      const cardRows = yield* sql<{
        readonly payloadJson: string;
        readonly createdAt: string;
        readonly updatedAt: string;
        readonly hasVisibleMessage: number;
      }>`
        SELECT
          items.payload_json AS payloadJson,
          COALESCE(
            json_extract(items.payload_json, '$.completedAt'),
            items.updated_at,
            json_extract(items.payload_json, '$.startedAt')
          ) AS createdAt,
          items.updated_at AS updatedAt,
          EXISTS (
            SELECT 1 FROM orchestration_v2_projection_messages AS messages
            WHERE messages.thread_id = items.thread_id
              AND messages.message_id = 'async-answer:' || json_extract(items.payload_json, '$.questionAnswer.requestId')
              AND ${visibleMessage(sql, true)}
          ) AS hasVisibleMessage
        FROM orchestration_v2_projection_turn_items AS items
        WHERE items.thread_id = ${threadId}
          AND items.type = 'user_input_request'
          AND items.status != 'cancelled'
          AND json_valid(items.payload_json)
          AND json_type(items.payload_json, '$.questionAnswer') IS NOT NULL
          AND NOT EXISTS (
            SELECT 1 FROM orchestration_v2_projection_runs AS runs
            WHERE runs.run_id = items.run_id
              AND runs.status = 'rolled_back'
          )
        ORDER BY createdAt ASC, items.turn_item_id ASC
      `;
      for (const cardRow of cardRows) {
        const decoded = decodeQuestionCard(cardRow.payloadJson);
        if (Option.isNone(decoded)) continue;
        const card = decoded.value;
        if (claudeResumeCompactionAge(card.questionAnswer) !== null) continue;
        const formatted = formatQuestionCardAnswer(card);
        if (formatted.attachments.length > 0) {
          cardAttachmentsByRequestId.set(card.questionAnswer.requestId, formatted.attachments);
        }
        if (cardRow.hasVisibleMessage === 1) continue;
        if (!formatted.text && formatted.attachments.length === 0) continue;
        const id = MessageId.make(card.id);
        const createdAt = DateTime.makeUnsafe(cardRow.createdAt);
        const updatedAt = DateTime.makeUnsafe(cardRow.updatedAt);
        cardOnlyEntries.push({
          at: cardRow.createdAt,
          id,
          message: {
            messageId: id,
            attachments: formatted.attachments,
            turnItemId: card.id,
            runId: card.runId,
            role: "user",
            text: formatted.text,
            streaming: false,
            createdAt,
            updatedAt,
          },
        });
      }
      cardOnlyEntries.sort(compareContextOrder);
    }

    const fields = sql`
        SELECT messages.message_id AS messageId, messages.run_id AS runId,
          messages.role, COALESCE(json_extract(messages.payload_json, '$.context.guest.text'),
            json_extract(messages.payload_json, '$.text')) AS text,
          COALESCE(json_extract(messages.payload_json, '$.attachments'), '[]') AS attachments,
          CASE
            WHEN messages.message_id LIKE 'async-answer:%' THEN
              COALESCE(
                json_extract(messages.payload_json, '$.context.guest.name'),
                json_extract(messages.payload_json, '$.linkedSender.title'),
                json_extract(messages.payload_json, '$.senderSubject'),
                json_extract(messages.payload_json, '$.senderThreadId'),
                CASE
                  WHEN json_extract(messages.payload_json, '$.scheduledTaskId') IS NOT NULL THEN 'Scheduled task'
                  WHEN json_extract(messages.payload_json, '$.createdBy') = 'agent' THEN 'Assistant'
                  WHEN json_extract(messages.payload_json, '$.createdBy') = 'user' THEN 'You'
                  ELSE NULL
                END
              )
            ELSE
              COALESCE(
                json_extract(messages.payload_json, '$.context.guest.name'),
                json_extract(messages.payload_json, '$.linkedSender.title'),
                json_extract(messages.payload_json, '$.senderSubject'),
                json_extract(messages.payload_json, '$.senderThreadId'),
                CASE
                  WHEN json_extract(messages.payload_json, '$.scheduledTaskId') IS NOT NULL THEN 'Scheduled task'
                  WHEN messages.role = 'assistant' OR json_extract(messages.payload_json, '$.createdBy') = 'agent'
                  THEN 'Assistant' ELSE 'You'
                END
              )
          END AS author,
          messages.streaming, messages.created_at AS createdAt, messages.updated_at AS updatedAt,
          (
            SELECT turn_item_id FROM orchestration_v2_projection_turn_items AS items
            WHERE items.thread_id = messages.thread_id
              AND items.type IN ('user_message', 'assistant_message') AND json_valid(items.payload_json)
              AND json_extract(items.payload_json, '$.messageId') = +messages.message_id
            ORDER BY items.ordinal DESC LIMIT 1
          ) AS turnItemId
        ${conversation}
      `;

    const normalizeMessage = (
      message: Omit<typeof OrchestrationV2ContextMessage.Type, "author"> & {
        readonly author?: string | null;
      },
    ): typeof OrchestrationV2ContextMessage.Type => {
      const requestId = message.messageId.startsWith("async-answer:")
        ? message.messageId.slice("async-answer:".length)
        : null;
      const cardAttachments =
        requestId !== null ? cardAttachmentsByRequestId.get(requestId) : undefined;
      const attachments =
        message.attachments && message.attachments.length > 0
          ? message.attachments
          : (cardAttachments ?? message.attachments ?? []);
      const cleaned =
        requestId !== null ? sanitizeQuestionAnswerText(message.text) : message.text;
      const rawText = withoutWebhookUrlToken(cleaned);
      const text = rawText.length > 16_000 ? rawText.slice(0, 15_999).toWellFormed() + "…" : rawText;
      const { author, ...rest } = message;
      return {
        ...rest,
        ...(author != null ? { author } : {}),
        attachments,
        text,
      };
    };

    const cardAnchor =
      messageId !== undefined
        ? cardOnlyEntries.find((entry) => entry.id === messageId)
        : turnItemId !== undefined
          ? cardOnlyEntries.find((entry) => entry.message.turnItemId === turnItemId)
          : undefined;
    const target =
      messageId !== undefined
        ? sql`AND messages.message_id = ${messageId}`
        : turnItemId !== undefined
          ? sql`AND messages.message_id = (
              SELECT json_extract(payload_json, '$.messageId')
              FROM orchestration_v2_projection_turn_items
              WHERE thread_id = ${threadId} AND turn_item_id = ${turnItemId}
                AND type IN ('user_message', 'assistant_message') AND json_valid(payload_json)
            )`
          : sql``;
    const [sqlAnchor] =
      cardAnchor !== undefined
        ? []
        : yield* sql<{ id: MessageId; at: string }>`
            SELECT message_id AS id, created_at AS at
            ${conversation} ${target}
            ORDER BY created_at DESC, message_id DESC LIMIT 1
          `;

    let anchor: { readonly id: MessageId; readonly at: string; readonly card?: CardContextEntry };
    if (cardAnchor !== undefined) {
      anchor = { id: cardAnchor.id, at: cardAnchor.at, card: cardAnchor };
    } else if (messageId === undefined && turnItemId === undefined && cardOnlyEntries.length > 0) {
      const latestCard = cardOnlyEntries[cardOnlyEntries.length - 1]!;
      if (sqlAnchor === undefined || compareContextOrder(sqlAnchor, latestCard) < 0) {
        anchor = { id: latestCard.id, at: latestCard.at, card: latestCard };
      } else {
        anchor = sqlAnchor;
      }
    } else if (sqlAnchor !== undefined) {
      anchor = sqlAnchor;
    } else {
      return null;
    }

    const beforeLimit = contextCount(input.before);
    const afterLimit = contextCount(input.after);
    const earlier = sql`(created_at, message_id) < (${anchor.at}, ${anchor.id})`;
    const later = sql`(created_at, message_id) > (${anchor.at}, ${anchor.id})`;
    const beforeSql = yield* sql`
        ${fields} AND ${earlier}
        ORDER BY created_at DESC, message_id DESC LIMIT ${beforeLimit}
      `;
    const [counts] = yield* sql<{ targetIndex: number; totalMessages: number }>`
        SELECT count(*) FILTER (WHERE ${earlier}) AS targetIndex, count(*) AS totalMessages
        ${conversation}
      `;

    if (cardOnlyEntries.length === 0) {
      const restSql = yield* sql`
          ${fields} AND (created_at, message_id) >= (${anchor.at}, ${anchor.id})
          ORDER BY created_at, message_id LIMIT ${1 + afterLimit}
        `;
      const messages = yield* decodeContextRows([...beforeSql.toReversed(), ...restSql]);
      return {
        thread,
        messageId: anchor.id,
        targetIndex: counts!.targetIndex,
        totalMessages: counts!.totalMessages,
        messages: messages.map(normalizeMessage),
      };
    }

    const targetSql =
      anchor.card !== undefined
        ? []
        : yield* sql`
            ${fields} AND created_at = ${anchor.at} AND message_id = ${anchor.id}
            LIMIT 1
          `;
    const afterSql = yield* sql`
        ${fields} AND ${later}
        ORDER BY created_at, message_id LIMIT ${afterLimit}
      `;
    const decodedBefore = (yield* decodeContextRows(beforeSql.toReversed())).map((m) => ({
      at: DateTime.formatIso(m.createdAt),
      id: m.messageId,
      message: normalizeMessage(m),
    }));
    const decodedTarget =
      anchor.card !== undefined
        ? normalizeMessage(anchor.card.message)
        : (yield* decodeContextRows(targetSql)).map(normalizeMessage)[0];
    if (!decodedTarget) return null;
    const decodedAfter = (yield* decodeContextRows(afterSql)).map((m) => ({
      at: DateTime.formatIso(m.createdAt),
      id: m.messageId,
      message: normalizeMessage(m),
    }));

    const cardsBefore = cardOnlyEntries.filter((entry) => compareContextOrder(entry, anchor) < 0);
    const cardsAfter = cardOnlyEntries.filter((entry) => compareContextOrder(entry, anchor) > 0);
    const mergedBefore =
      beforeLimit === 0
        ? []
        : [
            ...decodedBefore,
            ...cardsBefore.map((entry) => ({ ...entry, message: normalizeMessage(entry.message) })),
          ]
            .sort(compareContextOrder)
            .slice(-beforeLimit)
            .map((entry) => entry.message);
    const mergedAfter = [
      ...decodedAfter,
      ...cardsAfter.map((entry) => ({ ...entry, message: normalizeMessage(entry.message) })),
    ]
      .sort(compareContextOrder)
      .slice(0, afterLimit)
      .map((entry) => entry.message);

    return {
      thread,
      messageId: anchor.id,
      targetIndex: counts!.targetIndex + cardsBefore.length,
      totalMessages: counts!.totalMessages + cardOnlyEntries.length,
      messages: [...mergedBefore, decodedTarget, ...mergedAfter],
    };
  }, read);

  return ThreadSearch.of({ search, searchThreads, searchOlderSettled, getMessageContext });
});

export const layer = Layer.effect(ThreadSearch, make);

export const historyRpcHandlers = <E1, E2, E3>(
  search: ThreadSearch["Service"],
  person: string | null,
  shells: {
    readonly sql: SqlClient.SqlClient;
    readonly readThreads: (
      threadIds: ReadonlyArray<ThreadId>,
    ) => Effect.Effect<Effect.Effect<OrchestrationV2ThreadShellSnapshot, E2>, E1>;
    readonly latestSequence: Effect.Effect<number, E3>;
  },
) => ({
  [ORCHESTRATION_V2_WS_METHODS.searchThreads]: Effect.fn(
    "ThreadSearch.searchThreadsWithOlderSettledRows",
  )(
    function* (input: OrchestrationV2SearchThreadsInput) {
      const { olderSettledBefore, environmentLabel, titlesOnly, ...request } = input;
      const messages: OrchestrationV2SearchThreadsResult =
        titlesOnly === true ? { matches: [] } : yield* search.search(request, person);
      if (olderSettledBefore === undefined) return messages;
      const threadIds = yield* search.searchOlderSettled(
        {
          query: request.query,
          before: olderSettledBefore,
          projectIds: request.projectIds,
          threadIds: request.threadIds,
          environmentLabel,
          messageThreadIds: messages.matches.map((match) => match.threadId),
        },
        person,
      );
      const older = yield* loadOlderSettledThreadsPage({
        ...shells,
        listThreads: Effect.succeed({ threadIds, counts: [] }),
      });
      return {
        ...messages,
        snapshotSequence: older.snapshotSequence,
        // Shell rows are loaded in a later transaction. Recheck sharing at that snapshot.
        threads: older.threads.filter((thread) => threadVisibleTo(thread, person)),
      };
    },
    Effect.tapError((cause) => Effect.logWarning("Thread search failed", { cause })),
    Effect.mapError(
      // oxlint-disable-next-line t3code/require-error-cause -- RPC wire error with no cause field; the cause is logged above
      () => new OrchestrationSearchThreadsError({ message: "Failed to search threads" }),
    ),
  ),
  [ORCHESTRATION_V2_WS_METHODS.getMessageContext]: (input: OrchestrationV2GetMessageContextInput) =>
    search.getMessageContext(input, person).pipe(
      Effect.tapError((cause) => Effect.logWarning("Reading message context failed", { cause })),
      Effect.mapError(
        () => new OrchestrationSearchThreadsError({ message: "Failed to read message context" }),
      ),
    ),
});
