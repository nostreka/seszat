import { deliverFile, type DeliveryFile } from "../fileDelivery.ts";
import { checkPublication } from "../documentPublication.ts";
import { OrchestratorMcpFailure } from "@seszat/contracts";
import type { ThreadId } from "@seszat/contracts";
import * as McpProviderSessions from "@seszat/provider-core/server/McpProviderSessions";
import * as HostProcess from "@seszat/shared/HostProcess";
import { safeDecodeURIComponent } from "@seszat/shared/markdownLinks";
import { isNetworkPath } from "@seszat/shared/path";
import {
  clampHtmlRenderHeight,
  HTML_RENDER_COLUMN_WIDTH,
  HTML_RENDER_MAX_TITLE_LENGTH,
  HTML_RENDER_MEASURE_FONTS,
  HTML_RENDER_MEASURE_WIDTHS,
  htmlRenderFileName,
  htmlRenderTheme,
  htmlRenderThemeFragment,
  prepareHtmlRenderBootstrap,
  type HtmlRenderReference,
} from "@seszat/shared/htmlRender";
import { STANDARD_THEME_COLORS, type ThemeAppearance } from "@seszat/shared/themePalettes";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import type * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import { openMediaFile } from "../assets/MediaFile.ts";
import { resolveAttachmentRelativePath } from "../attachmentPaths.ts";
import { createAttachmentId, createDeterministicAttachmentId } from "../attachmentStore.ts";
import { makeIsServerInternalPath } from "../auth/serverInternalPaths.ts";
import { resolveRootCliCommand } from "../cli/invocation.ts";
import * as ServerConfig from "../config.ts";
import { decodeHtmlAttribute } from "../project/ProjectFaviconResolver.ts";
import * as HeadlessChrome from "./headlessChrome.ts";
import * as ThreadViewers from "../orchestration-v2/ThreadViewers.ts";
import * as PreviewBrowser from "../preview/PreviewBrowser.ts";
import * as PreviewBrowserHost from "../preview/PreviewBrowserHost.ts";

const MIB = 1024 * 1024;
const MAX_IMAGE_BYTES = 10 * MIB;
const MAX_PAGE_BYTES = 25 * MIB;
const HTML_FILE_EXTENSION = /\.html?$/i;
// Like the image check, judge the bytes: a renamed .env or key does not start like a page.
const HTML_DOCUMENT_START = /^\s*<(?:!doctype\s+html|html)[\s>]/i;
// Round up, so a size just over a limit never reads as the limit itself.
const formatMib = (bytes: number) => `${(Math.ceil((bytes * 10) / MIB) / 10).toFixed(1)} MiB`;

export class HtmlRenderFileError extends Schema.TaggedError<HtmlRenderFileError>()(
  "HtmlRenderFileError",
  { path: Schema.String, cause: Schema.optional(Schema.Defect()) },
) {
  override get message(): string {
    return `${this.path} is not a readable HTML document. Pass an absolute path to a regular .html file that starts with <!doctype html> or <html>, or pass html instead.`;
  }
}

export class HtmlRenderFileNotFoundError extends Schema.TaggedError<HtmlRenderFileNotFoundError>()(
  "HtmlRenderFileNotFoundError",
  { path: Schema.String, cause: Schema.Defect() },
) {
  override get message(): string {
    return `${this.path} does not exist. Write the file first or fix the path, or pass html instead.`;
  }
}

export class HtmlRenderFileTooLargeError extends Schema.TaggedError<HtmlRenderFileTooLargeError>()(
  "HtmlRenderFileTooLargeError",
  { path: Schema.String, sizeBytes: Schema.Number },
) {
  override get message(): string {
    return `${this.path} is ${formatMib(this.sizeBytes)}; a page must be at most ${formatMib(MAX_PAGE_BYTES)}.`;
  }
}

export class HtmlRenderImagesNotFoundError extends Schema.TaggedError<HtmlRenderImagesNotFoundError>()(
  "HtmlRenderImagesNotFoundError",
  { paths: Schema.Array(Schema.String) },
) {
  override get message(): string {
    return `These local images could not be read: ${this.paths.join(", ")}. Use absolute paths to existing image files, or remove them.`;
  }
}

export class HtmlRenderLocalImagesDeniedError extends Schema.TaggedError<HtmlRenderLocalImagesDeniedError>()(
  "HtmlRenderLocalImagesDeniedError",
  { paths: Schema.Array(Schema.String) },
) {
  override get message(): string {
    return `Embed these images as data: URIs instead of local paths: ${this.paths.join(", ")}. Only full-access threads may pass a local image path.`;
  }
}

export class HtmlRenderImageTooLargeError extends Schema.TaggedError<HtmlRenderImageTooLargeError>()(
  "HtmlRenderImageTooLargeError",
  { path: Schema.String, sizeBytes: Schema.Number },
) {
  override get message(): string {
    return `${this.path} is ${formatMib(this.sizeBytes)}; each local image must be at most ${formatMib(MAX_IMAGE_BYTES)}.`;
  }
}

export class HtmlRenderPageTooLargeError extends Schema.TaggedError<HtmlRenderPageTooLargeError>()(
  "HtmlRenderPageTooLargeError",
  { sizeBytes: Schema.Number },
) {
  override get message(): string {
    return `With its images inlined the page is ${formatMib(this.sizeBytes)}; the limit is ${formatMib(MAX_PAGE_BYTES)}. Use smaller images.`;
  }
}

export class HtmlRenderViewportHeightError extends Schema.TaggedError<HtmlRenderViewportHeightError>()(
  "HtmlRenderViewportHeightError",
  { found: Schema.String },
) {
  override get message(): string {
    return `The page uses a viewport height unit (${this.found}). The frame grows to fit the page, so a size that follows the viewport makes it grow again and again. Let content set the height, or use fixed pixel heights.`;
  }
}

// Check stylesheets, style attributes, and scripts (which may write either); skip comments whole.
// Consume unclosed comments, tags, or quotes through EOF to keep every pattern linear.
// A start tag's attributes, where a quoted value may hold `>`, as in `media="(width > 400px)"`.
const TAG_BODY = String.raw`(?:=[\t\n\f\r ]*(?:"[^"]*(?:"|$)|'[^']*(?:'|$)|[^\s>]*)|[^>])*`;
const HTML_CSS_SOURCE = new RegExp(
  String.raw`<!--(?:-?>|[\s\S]*?(?:--!?>|$))|<script(?=[\s/>])(${TAG_BODY})(?:>|$)([\s\S]*?)(?:<\/script\s*>|$)|<style(?=[\s/>])${TAG_BODY}(?:>|$)([\s\S]*?)(?:<\/style\s*>|$)|<[a-z](${TAG_BODY})`,
  "gi",
);
// Inside a tag, skip other attributes' quoted values, such as a title that mentions style=.
// A quote opens a value only right after `=`; an unquoted value such as `it's` or `a="b` runs to a space.
const TAG_STYLE =
  /\sstyle\s*=\s*(?:"([^"]*)(?:"|$)|'([^']*)(?:'|$)|([^\s>]+))|=\s*(?:"[^"]*(?:"|$)|'[^']*(?:'|$)|[^\s>]*)/gi;
// A script is not markup, so take any style block or attribute it spells out.
const SCRIPT_STYLE =
  /<!--[\s\S]*?(?:-->|$)|<style(?=[\s/>])[^>]*(?:>|$)([\s\S]*?)(?:<\/style\s*>|$)|\sstyle\s*=\s*(?:"([^"]*)(?:"|$)|'([^']*)(?:'|$)|([^\s>]+))/gi;
// vb and vmax follow the frame height too; vmin stays, as the frame width caps it.
const VIEWPORT_HEIGHT_LENGTH = String.raw`[+-]?(?:\d+(?:\.\d+)?|\.\d+)(?:e[+-]?\d+)?[sld]?v(?:h|b|max)(?![\w-])`;
// The lookbehind skips base64 runs, such as an inlined image that happens to contain "1vh",
// and identifiers such as `.h-100vmax` or `.h\+100vh`, while signed and scientific-notation lengths still count.
const VIEWPORT_HEIGHT_UNIT = new RegExp(String.raw`(?<![\w.+/\\-])${VIEWPORT_HEIGHT_LENGTH}`, "i");
// In CSS, skip comments, strings (ended by a newline, as CSS does) and unquoted url() bodies whole,
// so a length may follow `/`, as in `*/100vh` or `14px/3vh`. Escapes go first, running on
// through their identifier (`.h\/100vh`): after one, a quote or `/*` is plain text.
const CSS_VIEWPORT_HEIGHT_UNIT = new RegExp(
  String.raw`\\[\s\S][\w-]*|url\((?!\s*["'])[^)]*\)?|\/\*[\s\S]*?(?:\*\/|$)|"(?:\\(?:\r\n|[\s\S])|[^"\\\r\n\f])*"?|'(?:\\(?:\r\n|[\s\S])|[^'\\\r\n\f])*'?|((?<![\w.+\\-])${VIEWPORT_HEIGHT_LENGTH})`,
  "gi",
);

const findInCss = (css: string) => {
  for (const [, found] of css.matchAll(CSS_VIEWPORT_HEIGHT_UNIT)) {
    if (found !== undefined) return found;
  }
  return undefined;
};

// A style attribute is CSS once its character references are decoded.
const findInStyleAttributes = (tag: string) => {
  for (const [, ...values] of tag.matchAll(TAG_STYLE)) {
    for (const css of values) {
      const found = css === undefined ? undefined : findInCss(decodeHtmlAttribute(css, true));
      if (found !== undefined) return found;
    }
  }
  return undefined;
};

// Scripts hold their own quotes, so what they write is not parsed as CSS strings.
const findInScript = (script: string) => {
  for (const [, ...captures] of script.matchAll(SCRIPT_STYLE)) {
    for (const css of captures) {
      const found = css === undefined ? undefined : VIEWPORT_HEIGHT_UNIT.exec(css)?.[0];
      if (found !== undefined) return found;
    }
  }
  return undefined;
};

const rejectViewportHeight = (html: string) => {
  for (const [, scriptTag, script, sheet, tag] of html.matchAll(HTML_CSS_SOURCE)) {
    const found =
      script !== undefined
        ? (findInStyleAttributes(scriptTag ?? "") ?? findInScript(script))
        : tag !== undefined
          ? findInStyleAttributes(tag)
          : findInCss(sheet ?? "");
    if (found !== undefined) return Effect.fail(new HtmlRenderViewportHeightError({ found }));
  }
  return Effect.void;
};

export class HtmlRenderStoreError extends Schema.TaggedError<HtmlRenderStoreError>()(
  "HtmlRenderStoreError",
  { cause: Schema.Defect(), conflict: Schema.optional(Schema.Boolean) },
) {
  override get message(): string {
    if (this.conflict) {
      return "This revision is missing or out of date. Review the latest version or save a separate file.";
    }
    return "The HTML render could not be saved.";
  }
}

export const isHtmlRenderStoreError = Schema.is(HtmlRenderStoreError);

export type HtmlRenderPrepareError =
  | HtmlRenderImagesNotFoundError
  | HtmlRenderLocalImagesDeniedError
  | HtmlRenderImageTooLargeError
  | HtmlRenderPageTooLargeError
  | HtmlRenderViewportHeightError;

export type HtmlRenderSource = { readonly html: string } | { readonly path: string };

export interface HtmlPreview {
  readonly png: string;
  readonly width: number;
  readonly contentHeight: number;
  readonly capturedHeight: number;
  readonly consoleMessages: ReadonlyArray<HeadlessChrome.ConsoleMessage>;
  readonly missingImages?: ReadonlyArray<string>;
}

export class HtmlRender extends Context.Service<
  HtmlRender,
  {
    /** `localImages`: whether the caller may have local image files read for it. */
    readonly prepare: (
      html: string,
      localImages: boolean,
    ) => Effect.Effect<string, HtmlRenderPrepareError>;
    readonly readVersion: (
      threadId: ThreadId,
      attachmentId: string,
      offset: number,
    ) => Effect.Effect<{
      readonly version: number;
      readonly versionCount: number;
      readonly html: string;
      readonly nextOffset: number | null;
    } | null>;
    readonly publish: (
      input: HtmlRenderSource & {
        readonly threadId: ThreadId;
        readonly title: string;
        readonly parentThreadId?: string | null | undefined;
        readonly messageId?: string | undefined;
        readonly revisionOf?: string | undefined;
        readonly scope?: string | undefined;
        readonly clientRequestId?: string | undefined;
        readonly height: number;
        readonly localImages: boolean;
      },
    ) => Effect.Effect<
      HtmlRenderReference & { readonly fileId: string; readonly version: number },
      | HtmlRenderFileError
      | HtmlRenderFileNotFoundError
      | HtmlRenderFileTooLargeError
      | HtmlRenderPrepareError
      | HtmlRenderStoreError
      | OrchestratorMcpFailure
    >;
    readonly preview: (
      input: HtmlRenderSource & {
        readonly threadId?: ThreadId | undefined;
        readonly width?: number | undefined;
        readonly appearance?: ThemeAppearance | undefined;
        readonly localImages: boolean;
      },
    ) => Effect.Effect<
      HtmlPreview,
      | HtmlRenderFileError
      | HtmlRenderFileNotFoundError
      | HtmlRenderFileTooLargeError
      | Exclude<HtmlRenderPrepareError, HtmlRenderImagesNotFoundError>
      | PreviewBrowser.PreviewBrowserInstallError
      | PreviewBrowser.PreviewBrowserInstallingError
      | PreviewBrowser.PreviewBrowserUnsupportedError
      | PreviewBrowserHost.PreviewBrowserHostError
      | HeadlessChrome.HtmlRenderBrowserError
    >;
  }
>()("@seszat/server/htmlRender/HtmlRender") {}

const IMAGE_MIME_TYPES: Record<string, string> = {
  png: "image/png",
  jpg: "image/jpeg",
  jpeg: "image/jpeg",
  gif: "image/gif",
  webp: "image/webp",
  avif: "image/avif",
  svg: "image/svg+xml",
  bmp: "image/bmp",
  ico: "image/x-icon",
};
const IMAGE_EXTENSIONS = Object.keys(IMAGE_MIME_TYPES).join("|");
const ABSOLUTE_PATH = String.raw`(?:file:\/\/(?=\/(?![\\/]))|file:\/\/\/(?=[a-z]:[\\/]))?(?:/(?![\\/])|[a-z]:[\\/])`;
const LOCAL_IMAGE_PATTERN = new RegExp(
  String.raw`(["'\x60])(${ABSOLUTE_PATH}(?:(?!\1)[^\r\n]){0,2048}?\.(?:${IMAGE_EXTENSIONS}))(?:(?<=\.svg)#(?:(?!\1)[^\r\n]){0,2048})?\1` +
    String.raw`|url\(\s*(${ABSOLUTE_PATH}[^\r\n"'\x60()]{0,2048}?\.(?:${IMAGE_EXTENSIONS}))(?:(?<=\.svg)#[^\s"'\x60()]{0,2048})?\s*\)`,
  "gid",
);
const HTML_TAG_END = String.raw`(?:[^"'<>]|"[^"]*(?:"|$)|'[^']*(?:'|$))*(?:>|$)`;
const HTML_COMMENT_CONTEXT = new RegExp(
  String.raw`<!--(?:-?>|[\s\S]*?(?:--!?>|$))|(<(script|style|textarea|title|xmp|iframe|noembed|noframes|noscript)(?=[\s/>])${HTML_TAG_END})[\s\S]*?(?:</\2(?=[\s/>])${HTML_TAG_END}|$)|<plaintext(?=[\s/>])[\s\S]*$|<[a-z!/]${HTML_TAG_END}`,
  "gi",
);
const isStartTag = (source: string) => /^<(?!plaintext(?=[\s/>]))[a-z]/i.test(source);
const HTML_TAG_ATTR = /([^\s"'<>/=]+)(?:\s*=\s*("[^"]*(?:"|$)|'[^']*(?:'|$)|[^\s>]*))?/g;
const PLAIN_TEXT_ATTR = /^(?:title|alt|placeholder|aria-label|aria-description)$/i;
const blank = (source: string) => source.replace(/[^\r\n]+/g, (run) => " ".repeat(run.length));
const blankPlainTextAttrs = (tag: string) =>
  tag.replace(HTML_TAG_ATTR, (attr, name: string, value: string | undefined) =>
    value && PLAIN_TEXT_ATTR.test(name) ? attr.slice(0, -value.length) + blank(value) : attr,
  );

// A path in text content or a text attribute like `title` is visible text, never an image reference.
const findLocalImages = (html: string) => {
  const contexts = html.matchAll(HTML_COMMENT_CONTEXT);
  let context = contexts.next().value;
  return Array.from(
    // Blank comments and text attribute values without shifting offsets; keep everything else.
    html
      .replace(HTML_COMMENT_CONTEXT, (source, openTag: string | undefined) =>
        source.startsWith("<!--")
          ? blank(source)
          : openTag
            ? blankPlainTextAttrs(openTag) + source.slice(openTag.length)
            : isStartTag(source)
              ? blankPlainTextAttrs(source)
              : source,
      )
      .matchAll(LOCAL_IMAGE_PATTERN),
  ).flatMap((match) => {
    const span = match.indices?.[2] ?? match.indices?.[3];
    if (!span) return [];
    const [start, end] = span;
    const rawPath = html.slice(start, end);
    while (context && context.index + context[0].length <= start) context = contexts.next().value;
    if (!context || start < context.index) return [];
    const [source, , rawText] = context;
    const path =
      !rawText && isStartTag(source) && end <= context.index + source.length
        ? decodeHtmlAttribute(rawPath, true)
        : rawPath;
    return path !== rawPath && isNetworkPath(path) ? [] : [{ start, end, path }];
  });
};

// Inside a JS string literal a Windows path's backslashes are escaped.
const filePathFor = (reference: string) => {
  const local = /^file:\/\/\/[a-z]:[\\/]/i.test(reference)
    ? reference.slice("file:///".length)
    : /^file:\/\/\/(?![\\/])/i.test(reference)
      ? reference.slice("file://".length)
      : reference;
  return /^[a-z]:/i.test(local) ? local.replaceAll("\\\\", "\\") : local;
};

// Try the literal path first so raw filesystem strings keep working, then percent-decode URL paths.
const filePathCandidatesFor = (reference: string) => {
  const literal = filePathFor(reference);
  if (/^file:/i.test(literal)) return [];
  const decoded = safeDecodeURIComponent(literal);
  return [literal, ...(decoded !== literal ? [decoded] : [])].filter(
    (candidate) => !candidate.includes("\0") && !isNetworkPath(candidate),
  );
};

const dataUriPrefix = (path: string) =>
  `data:${IMAGE_MIME_TYPES[path.slice(path.lastIndexOf(".") + 1).toLowerCase()] ?? "application/octet-stream"};base64,`;

const latin1 = (bytes: Uint8Array, start: number, end: number) =>
  String.fromCharCode(...bytes.subarray(start, end));

// Validate bytes, not filenames, so renamed files or symlinks cannot inline secrets.
const isImageBytes = (bytes: Uint8Array) => {
  const head = latin1(bytes, 0, 12);
  if (
    head.startsWith("\x89PNG") ||
    head.startsWith("\xff\xd8\xff") ||
    head.startsWith("GIF8") ||
    head.startsWith("\0\0\x01\0") ||
    (head.startsWith("BM") && head.slice(6, 10) === "\0\0\0\0") ||
    (head.startsWith("RIFF") && head.slice(8, 12) === "WEBP") ||
    /^ftyp(?:avif|avis|mif1)$/.test(head.slice(4, 12))
  ) {
    return true;
  }
  return hasSvgRoot(new TextDecoder().decode(bytes.subarray(0, 4096)));
};

const after = (text: string, token: string, from: number) => {
  const at = text.indexOf(token, from);
  return at === -1 ? -1 : at + token.length;
};

const hasSvgRoot = (text: string) => {
  let at = 0;
  while (at !== -1) {
    while (/\s/.test(text.charAt(at))) at += 1;
    if (text.startsWith("<?", at)) at = after(text, "?>", at + 2);
    else if (text.startsWith("<!--", at)) at = after(text, "-->", at + 4);
    else if (text.slice(at, at + 9).toLowerCase() === "<!doctype") at = afterDoctype(text, at + 9);
    // XML names are case-sensitive, and only these characters can end one here.
    else return /^<svg[ \t\r\n/>]/.test(text.slice(at, at + 5));
  }
  return false;
};

const afterDoctype = (text: string, from: number) => {
  let inSubset = false;
  let at = from;
  while (at !== -1 && at < text.length) {
    const char = text[at];
    if (char === '"' || char === "'") at = after(text, char, at + 1);
    else if (inSubset && text.startsWith("<!--", at)) at = after(text, "-->", at + 4);
    else if (inSubset && text.startsWith("<?", at)) at = after(text, "?>", at + 2);
    else if (char === ">" && !inSubset) return at + 1;
    else {
      if (char === "[") inSubset = true;
      else if (char === "]") inSubset = false;
      at += 1;
    }
  }
  return -1;
};

const inlineLocalImages = Effect.fn("HtmlRender.inlineLocalImages")(function* (
  html: string,
  localImages: boolean,
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const references = findLocalImages(html);
  // Decided on the exact references read below, before any file is touched.
  if (!localImages && references.length > 0) {
    return yield* new HtmlRenderLocalImagesDeniedError({
      paths: [...new Set(references.map((reference) => reference.path))],
    });
  }
  const files = yield* Effect.forEach(
    [...new Set(references.map((reference) => reference.path))],
    (path) =>
      Effect.gen(function* () {
        for (const candidate of filePathCandidatesFor(path)) {
          const info = yield* fileSystem.stat(candidate).pipe(Effect.option);
          if (Option.isSome(info) && info.value.type === "File") {
            return { path, filePath: candidate, size: Number(info.value.size) };
          }
        }
        return { path, filePath: undefined, size: undefined };
      }),
    { concurrency: 8 },
  );
  const oversized = files.find((file) => file.size !== undefined && file.size > MAX_IMAGE_BYTES);
  if (oversized?.size !== undefined) {
    return yield* new HtmlRenderImageTooLargeError({
      path: oversized.path,
      sizeBytes: oversized.size,
    });
  }
  const sizes = new Map(files.map((file) => [file.path, file.size]));
  const pageBytes = references.reduce((total, reference) => {
    const size = sizes.get(reference.path);
    return size === undefined
      ? total
      : total +
          dataUriPrefix(reference.path).length +
          Math.ceil(size / 3) * 4 -
          Buffer.byteLength(html.slice(reference.start, reference.end));
  }, Buffer.byteLength(html));
  if (pageBytes > MAX_PAGE_BYTES) {
    return yield* new HtmlRenderPageTooLargeError({ sizeBytes: pageBytes });
  }
  // Files can grow after stat; bound each read and stop when accumulated images cannot fit.
  let readBytes = 0;
  const images = yield* Effect.forEach(
    files.filter((file) => file.size !== undefined),
    (file) =>
      Effect.gen(function* () {
        if (file.filePath === undefined) return [];
        const read = yield* fileSystem
          .stream(file.filePath, { bytesToRead: MAX_IMAGE_BYTES + 1 })
          .pipe(Stream.mkUint8Array, Effect.option);
        if (Option.isNone(read) || !isImageBytes(read.value)) return [];
        const bytes = read.value;
        if (bytes.byteLength > MAX_IMAGE_BYTES) {
          return yield* new HtmlRenderImageTooLargeError({
            path: file.path,
            sizeBytes: bytes.byteLength,
          });
        }
        readBytes += Math.ceil(bytes.byteLength / 3) * 4;
        if (readBytes > MAX_PAGE_BYTES) {
          return yield* new HtmlRenderPageTooLargeError({ sizeBytes: readBytes });
        }
        return [{ path: file.path, bytes }];
      }),
    { concurrency: 4 },
  ).pipe(Effect.map((entries) => entries.flat()));
  const dataUris = new Map(
    images.map(
      (image) =>
        [
          image.path,
          dataUriPrefix(image.path) + Buffer.from(image.bytes).toString("base64"),
        ] as const,
    ),
  );
  const parts: Array<string> = [];
  let cursor = 0;
  for (const reference of references) {
    const dataUri = dataUris.get(reference.path);
    if (dataUri === undefined) continue;
    parts.push(html.slice(cursor, reference.start), dataUri);
    cursor = reference.end;
  }
  parts.push(html.slice(cursor));
  const inlined = parts.join("");
  const inlinedBytes = Buffer.byteLength(inlined);
  if (inlinedBytes > MAX_PAGE_BYTES) {
    return yield* new HtmlRenderPageTooLargeError({ sizeBytes: inlinedBytes });
  }
  return {
    html: inlined,
    missing: files.filter((file) => !dataUris.has(file.path)).map((file) => file.path),
  };
});

const MIN_PREVIEW_WIDTH = 240;
const MAX_PREVIEW_WIDTH = 1_600;
const MAX_CONCURRENT_BROWSERS = 2;
const MEASURE_TIMEOUT = "6 seconds";

const MEASURE_FRAGMENT = htmlRenderThemeFragment(
  htmlRenderTheme(STANDARD_THEME_COLORS.dark, "dark", HTML_RENDER_MEASURE_FONTS),
);

// Keep the injected markup range so reading a version works across theme and host updates.
const FileIndex = Schema.fromJsonString(
  Schema.Struct({
    threadId: Schema.String,
    files: Schema.Array(
      Schema.NonEmptyArray(
        Schema.Struct({
          attachmentId: Schema.String.check(Schema.isPattern(/^[a-z0-9_-]+-html$/)),
          title: Schema.optional(Schema.String),
          scope: Schema.optional(Schema.String),
          requestId: Schema.optional(Schema.String),
          fingerprint: Schema.optional(Schema.String),
          messageId: Schema.optional(Schema.String),
          sourcePath: Schema.optional(Schema.String),
          heights: Schema.optional(Schema.Array(Schema.Tuple([Schema.Int, Schema.Int]))),
          bootstrapStart: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
          bootstrapLength: Schema.Int.check(Schema.isGreaterThan(0)),
        }),
      ),
    ),
  }),
);
const decodeIndex = Schema.decodeEffect(FileIndex);
const encodeIndex = Schema.encodeEffect(FileIndex);

const makeIndex = (stateDir: string, path: Path.Path, fileSystem: FileSystem.FileSystem) => {
  const directory = path.join(stateDir, "html-versions");
  const loadIndex = Effect.fn("HtmlRender.loadIndex")(function* (threadId: ThreadId) {
    const key = createDeterministicAttachmentId(threadId, threadId);
    if (!key) return yield* new HtmlRenderStoreError({ cause: new Error("Invalid thread id.") });
    const index = path.join(directory, `${key}.json`);
    if (!(yield* fileSystem.exists(index))) return { index, files: [] };
    const entry = yield* decodeIndex(yield* fileSystem.readFileString(index));
    if (entry.threadId !== threadId)
      return yield* new HtmlRenderStoreError({ cause: new Error("Invalid version index.") });
    return { index, files: entry.files };
  });

  return loadIndex;
};

function candidates(files: typeof FileIndex.Type.files) {
  return files.map((file) => {
    const current = file.at(-1)!;
    return {
      title: current.title ?? "HTML",
      scope: current.scope ?? current.title ?? "HTML",
      fileId: file[0].attachmentId,
      publishTool: "html_render" as const,
      revisionId: current.attachmentId,
      version: file.length,
    };
  });
}
function pageDelivery(versions: (typeof FileIndex.Type.files)[number], n: number): DeliveryFile {
  const entry = versions[n]!;
  return {
    id: entry.attachmentId,
    name: htmlRenderFileName(entry.title ?? "HTML"),
    mimeType: "text/html",
    revisionOf: versions[n - 1]?.attachmentId,
    previous: () => (n > 0 ? pageDelivery(versions, n - 1) : undefined),
    sourcePath: entry.sourcePath,
    messageId: entry.messageId,
  };
}

export const htmlHistory = Effect.fn("HtmlRender.history")(function* (threadId: ThreadId) {
  const load = makeIndex(
    (yield* ServerConfig.ServerConfig).stateDir,
    yield* Path.Path,
    yield* FileSystem.FileSystem,
  );
  return (yield* load(threadId)).files.flatMap((versions) =>
    versions.map((_, n) => pageDelivery(versions, n)),
  );
});

export const htmlDeliveryFile = Effect.fn("HtmlRender.deliveryFile")(function* (
  threadId: ThreadId,
  id: string,
) {
  const load = makeIndex(
    (yield* ServerConfig.ServerConfig).stateDir,
    yield* Path.Path,
    yield* FileSystem.FileSystem,
  );
  for (const versions of (yield* load(threadId)).files) {
    const n = versions.findIndex((v) => v.attachmentId === id);
    if (n >= 0) return pageDelivery(versions, n);
  }
});

export const htmlCandidates = Effect.fn("HtmlRender.candidates")(function* (threadId: ThreadId) {
  const load = makeIndex(
    (yield* ServerConfig.ServerConfig).stateDir,
    yield* Path.Path,
    yield* FileSystem.FileSystem,
  );
  return candidates((yield* load(threadId)).files);
});

const make = Effect.gen(function* () {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const config = yield* ServerConfig.ServerConfig;
  const isServerInternalPath = yield* makeIsServerInternalPath;
  const previewBrowser = yield* PreviewBrowser.PreviewBrowser;
  const threadViewers = yield* ThreadViewers.ThreadViewers;
  const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
  const services = yield* Effect.context<
    FileSystem.FileSystem | Path.Path | ChildProcessSpawner.ChildProcessSpawner
  >();
  const browsers = yield* Semaphore.make(MAX_CONCURRENT_BROWSERS);
  // Keep Chrome sandboxed unless explicitly disabled; root must opt out to run.
  const noSandbox = PreviewBrowserHost.sandboxDisabled(yield* HostProcess.Environment);
  // sudo resets the environment, so the command has to name this server's home.
  const setupCommand = yield* resolveRootCliCommand(PreviewBrowserHost.SETUP_SUBCOMMAND, [
    "--base-dir",
    config.baseDir,
  ]);

  const launching = <A>(
    executable: string,
    run: (noSandbox: boolean) => Effect.Effect<A, HeadlessChrome.HtmlRenderBrowserError>,
  ) =>
    browsers.withPermits(1)(
      run(noSandbox).pipe(
        Effect.catchTags({
          HtmlRenderBrowserError: (error) =>
            error.output === undefined
              ? Effect.fail(error)
              : PreviewBrowserHost.diagnoseLaunchFailure({
                  executable,
                  setupCommand,
                  output: error.output,
                }).pipe(
                  Effect.provideContext(services),
                  Effect.flatMap((hostError) => Effect.fail(hostError ?? error)),
                ),
        }),
      ),
    );

  const measure = Effect.fn("HtmlRender.measure")(
    function* (html: string) {
      const executable = yield* previewBrowser.installed;
      if (Option.isNone(executable)) return undefined;
      const heights = yield* launching(executable.value, (noSandbox) =>
        HeadlessChrome.measureHtmlHeights({
          executable: executable.value,
          noSandbox,
          html,
          widths: HTML_RENDER_MEASURE_WIDTHS,
          urlFragment: MEASURE_FRAGMENT,
        }).pipe(Effect.provideContext(services)),
      ).pipe(
        Effect.timeoutOrElse({
          duration: MEASURE_TIMEOUT,
          orElse: () =>
            Effect.fail(
              new HeadlessChrome.HtmlRenderBrowserError({
                reason: `measuring took longer than ${MEASURE_TIMEOUT}`,
              }),
            ),
        }),
      );
      return heights.toSorted(([left], [right]) => left - right);
    },
    Effect.catch((cause) =>
      Effect.logWarning("Could not measure an HTML render; publishing it without heights.", {
        cause,
      }).pipe(Effect.as(undefined)),
    ),
  );

  function readHtmlFile(filePath: string, realPath = filePath) {
    const unreadable = new HtmlRenderFileError({ path: filePath });
    // Open without following links and recheck the path, so a link or FIFO swapped in is refused.
    return Effect.scoped(
      Effect.gen(function* () {
        const file = yield* openMediaFile(realPath).pipe(
          Effect.mapError((cause) => new HtmlRenderFileError({ path: filePath, cause })),
        );
        // Unlike client reads, the caller may be sandboxed: a second hard link could give any
        // file an .html name.
        if (file === null || file.info.nlink !== 1n) return yield* unreadable;
        if (file.info.size > BigInt(MAX_PAGE_BYTES)) {
          return yield* new HtmlRenderFileTooLargeError({
            path: filePath,
            sizeBytes: Number(file.info.size),
          });
        }
        // One read may return fewer bytes, so fill up to the checked size; growth past it is ignored.
        return yield* Effect.tryPromise({
          try: async () => {
            const buffer = Buffer.alloc(Number(file.info.size));
            let filled = 0;
            while (filled < buffer.length) {
              const { bytesRead } = await file.handle.read(buffer, filled, buffer.length - filled);
              if (bytesRead === 0) break;
              filled += bytesRead;
            }
            return buffer.toString("utf8", 0, filled);
          },
          catch: (cause) => new HtmlRenderFileError({ path: filePath, cause }),
        });
      }),
    );
  }

  const readPageFile = Effect.fn("HtmlRender.readPageFile")(function* (filePath: string) {
    const unreadable = new HtmlRenderFileError({ path: filePath });
    const [primary, fallback] = filePathCandidatesFor(filePath).filter((candidate) =>
      path.isAbsolute(candidate),
    );
    if (primary === undefined) return yield* unreadable;
    // Check the resolved file, so a symlink named .html cannot reach another file.
    const realPath = yield* fileSystem.realPath(primary).pipe(
      Effect.catchIf(
        (cause) =>
          fallback !== undefined &&
          (cause.reason._tag === "NotFound" ||
            (cause.reason._tag === "Unknown" &&
              Predicate.hasProperty(cause.reason.cause, "code") &&
              cause.reason.cause.code === "ENAMETOOLONG")),
        () => fileSystem.realPath(fallback!),
      ),
      Effect.mapError((cause) =>
        cause.reason._tag === "NotFound"
          ? new HtmlRenderFileNotFoundError({ path: filePath, cause })
          : new HtmlRenderFileError({ path: filePath, cause }),
      ),
    );
    if (!HTML_FILE_EXTENSION.test(realPath) || (yield* isServerInternalPath(realPath))) {
      return yield* unreadable;
    }
    const html = yield* readHtmlFile(filePath, realPath);
    return HTML_DOCUMENT_START.test(html) ? html : yield* unreadable;
  });

  const writes = yield* Semaphore.make(1);
  const loadIndex = makeIndex(config.stateDir, path, fileSystem);
  const readVersion = Effect.fn("HtmlRender.readVersion")(
    function* (threadId: ThreadId, attachmentId: string, offset: number) {
      const { files } = yield* loadIndex(threadId);
      const versions = files.find((file) => file.some((v) => v.attachmentId === attachmentId));
      const entry = versions?.find((v) => v.attachmentId === attachmentId);
      if (!versions || !entry) return null;
      const filePath = resolveAttachmentRelativePath({
        attachmentsDir: config.attachmentsDir,
        relativePath: `${entry.attachmentId}.html`,
      });
      if (!filePath) return null;
      const stored = yield* readHtmlFile(filePath);
      if (entry.bootstrapStart + entry.bootstrapLength > stored.length) return null;
      const html =
        stored.slice(0, entry.bootstrapStart) +
        stored.slice(entry.bootstrapStart + entry.bootstrapLength);
      if (offset > html.length || /[\uDC00-\uDFFF]/.test(html.charAt(offset))) return null;
      let end = Math.min(offset + 12_000, html.length);
      if (end < html.length && /[\uD800-\uDBFF]/.test(html.charAt(end - 1))) end--;
      return {
        version: versions.indexOf(entry) + 1,
        versionCount: versions.length,
        html: html.slice(offset, end),
        nextOffset: end < html.length ? end : null,
      };
    },
    (effect) => effect.pipe(Effect.orElseSucceed(() => null)),
  );

  const readSource = (input: HtmlRenderSource) =>
    "path" in input ? readPageFile(input.path) : Effect.succeed(input.html);

  // The bootstrap goes in first so its head scan never runs over inlined image data.
  const inline = (html: string, localImages: boolean) => {
    const page = prepareHtmlRenderBootstrap(html);
    return inlineLocalImages(page.html, localImages).pipe(
      Effect.provideContext(services),
      Effect.map((inlined) => ({ ...inlined, bootstrap: page.bootstrap })),
    );
  };

  const preparePage = Effect.fn("HtmlRender.prepare")(function* (
    html: string,
    localImages: boolean,
  ) {
    yield* rejectViewportHeight(html);
    const inlined = yield* inline(html, localImages);
    if (inlined.missing.length > 0) {
      return yield* new HtmlRenderImagesNotFoundError({ paths: inlined.missing });
    }
    return inlined;
  });
  const prepare = (html: string, localImages: boolean) =>
    preparePage(html, localImages).pipe(Effect.map((page) => page.html));

  const publish = Effect.fn("HtmlRender.publish")(function* (
    input: HtmlRenderSource & {
      readonly threadId: ThreadId;
      readonly title: string;
      readonly parentThreadId?: string | null | undefined;
      readonly messageId?: string | undefined;
      readonly revisionOf?: string | undefined;
      readonly scope?: string | undefined;
      readonly clientRequestId?: string | undefined;
      readonly height: number;
      readonly localImages: boolean;
    },
  ) {
    const source = yield* readSource(input);
    const { html, bootstrap } = yield* preparePage(source, input.localImages);
    // The `-html` id suffix makes the asset route serve it as a sandboxed text/html document.
    const attachmentId = createAttachmentId(input.threadId, "html");
    const filePath =
      attachmentId === null
        ? null
        : resolveAttachmentRelativePath({
            attachmentsDir: config.attachmentsDir,
            relativePath: `${attachmentId}.html`,
          });
    if (attachmentId === null || filePath === null) {
      return yield* new HtmlRenderStoreError({ cause: new Error("Invalid thread id.") });
    }
    const baseReference: HtmlRenderReference = {
      attachmentId,
      title: input.title.trim().slice(0, HTML_RENDER_MAX_TITLE_LENGTH) || "HTML",
      height: clampHtmlRenderHeight(input.height),
    };
    const heights = yield* measure(html);
    // Only the index commit is serialized. Concurrent updates cannot both extend the same version.
    const savedPage = yield* writes.withPermits(1)(
      Effect.gen(function* () {
        const { threadId, clientRequestId } = input;
        const revisionOf = input.revisionOf === "new" ? undefined : input.revisionOf;
        const { index, files } = yield* loadIndex(threadId);
        const fingerprint = createDeterministicAttachmentId(
          threadId,
          JSON.stringify([source, input.title, input.height, input.scope, input.revisionOf]),
        )!;
        if (clientRequestId) {
          for (const file of files) {
            const position = file.findIndex((entry) => entry.requestId === clientRequestId);
            if (position < 0) continue;
            const saved = file[position]!;
            if (saved.fingerprint !== fingerprint)
              return yield* new OrchestratorMcpFailure({
                code: "invalid_request",
                message: "clientRequestId already used for a different publication.",
              });
            return {
              ...baseReference,
              attachmentId: saved.attachmentId,
              deliveryFile: pageDelivery(file, position),
              fileId: file[0].attachmentId,
              version: position + 1,
              ...(revisionOf ? { revisionOf } : {}),
              ...(saved.heights ? { heights: saved.heights } : {}),
            };
          }
        }
        const error = checkPublication(
          input,
          candidates(files),
          !clientRequestId && !input.scope && input.revisionOf !== "new",
        );
        if (error) return yield* error;
        const previous = files.find((file) => file.at(-1)?.attachmentId === revisionOf);
        const reference = {
          ...baseReference,
          fileId: previous?.[0].attachmentId ?? attachmentId,
          version: (previous?.length ?? 0) + 1,
          ...(revisionOf === undefined ? {} : { revisionOf }),
          ...(heights === undefined ? {} : { heights }),
        };
        const entry = {
          attachmentId,
          title: baseReference.title,
          scope: input.scope,
          requestId: clientRequestId,
          messageId: input.messageId,
          fingerprint,
          heights,
          sourcePath: "path" in input ? input.path : undefined,
          bootstrapStart: html.indexOf(bootstrap),
          bootstrapLength: bootstrap.length,
        };
        const next = [...files];
        const versions: (typeof files)[number] = previous ? [...previous, entry] : [entry];
        if (previous) next[next.indexOf(previous)] = versions;
        else next.push(versions);
        const encoded = yield* encodeIndex({ threadId, files: next });
        yield* fileSystem.makeDirectory(path.dirname(index), { recursive: true });
        yield* fileSystem.writeFileString(filePath, html, { flag: "wx" });
        yield* fileSystem.writeFileString(index + ".tmp", encoded).pipe(
          Effect.andThen(fileSystem.rename(index + ".tmp", index)),
          Effect.onError(() => fileSystem.remove(filePath, { force: true }).pipe(Effect.ignore)),
        );
        return { ...reference, deliveryFile: pageDelivery(versions, versions.length - 1) };
      }).pipe(
        Effect.mapError((cause) =>
          cause instanceof OrchestratorMcpFailure || isHtmlRenderStoreError(cause)
            ? cause
            : new HtmlRenderStoreError({ cause }),
        ),
        Effect.uninterruptible,
      ),
    );
    const { deliveryFile, ...page } = savedPage;
    const delivered = yield* deliverFile(input, config.attachmentsDir, deliveryFile, true).pipe(
      Effect.provideService(FileSystem.FileSystem, fileSystem),
      Effect.orElseSucceed(() => undefined),
    );
    const reference = { ...page, ...delivered };
    yield* mcpSessions.recordHtmlRender(
      input.threadId,
      {
        html: source,
        path: "path" in input ? input.path : undefined,
        title: input.title,
        height: input.height,
      },
      reference,
    );
    return reference;
  });

  const preview = Effect.fn("HtmlRender.preview")(function* (
    input: HtmlRenderSource & {
      readonly threadId?: ThreadId | undefined;
      readonly width?: number | undefined;
      readonly appearance?: ThemeAppearance | undefined;
      readonly localImages: boolean;
    },
  ) {
    const width = Math.min(
      MAX_PREVIEW_WIDTH,
      Math.max(MIN_PREVIEW_WIDTH, Math.round(input.width ?? HTML_RENDER_COLUMN_WIDTH)),
    );
    const viewerTheme =
      input.threadId === undefined ? undefined : threadViewers.previewTheme(input.threadId);
    const appearance = input.appearance ?? viewerTheme?.appearance ?? "dark";
    const source = yield* readSource(input);
    yield* rejectViewportHeight(source);
    const inlined = yield* inline(source, input.localImages);
    const executable = yield* previewBrowser.executable;
    const baseTheme = htmlRenderTheme(
      STANDARD_THEME_COLORS[appearance],
      appearance,
      HTML_RENDER_MEASURE_FONTS,
    );
    const theme =
      viewerTheme?.appearance === appearance
        ? {
            appearance,
            variables: Object.fromEntries(
              Object.entries(baseTheme.variables).map(([key, value]) => [
                key,
                key === "--radius" || key.startsWith("--font-")
                  ? value
                  : (viewerTheme.colors[key] ?? value),
              ]),
            ),
          }
        : baseTheme;
    const screenshot = yield* launching(executable, (noSandbox) =>
      HeadlessChrome.captureHtmlScreenshot({
        executable,
        noSandbox,
        html: inlined.html,
        width,
        urlFragment: htmlRenderThemeFragment(theme),
        appearance,
      }).pipe(Effect.provideContext(services)),
    );
    return {
      ...screenshot,
      width,
      ...(inlined.missing.length === 0 ? {} : { missingImages: inlined.missing }),
    } satisfies HtmlPreview;
  });

  return HtmlRender.of({ prepare, publish, preview, readVersion });
});

export const layer = Layer.effect(HtmlRender, make);
