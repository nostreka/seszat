import * as NodeZlib from "node:zlib";

import * as NodeHttpServerRequest from "@effect/platform-node/NodeHttpServerRequest";
import * as Mime from "effect/http/Mime";
import { EnvironmentHttpApi, PROVIDER_SEND_TURN_MAX_FILE_BYTES } from "@seszat/contracts";
import {
  injectMcpAppCookieBootstrap,
  injectMcpAppDocumentBootstrap,
  injectMcpAppThemeBootstrap,
  MCP_APP_MAX_HTML_BYTES,
} from "@seszat/shared/mcpApp";
import {
  FILE_PREVIEW_SCROLL_SCRIPT,
  HTML_RENDER_ESCAPE_SCRIPT,
  HTML_RENDER_FULLSCREEN_PARAM,
} from "@seszat/shared/htmlRender";
import { hostPreviewMimeTypeFromExtension } from "@seszat/shared/filePreview";
import {
  DESKTOP_READINESS_CHALLENGE_MAX_LENGTH,
  DESKTOP_READINESS_CHALLENGE_PARAM,
  DESKTOP_READINESS_PROOF_PATH,
  desktopReadinessProof,
} from "@seszat/shared/desktopReadinessProof";
import * as ByteSize from "effect/ByteSize";
import * as Context from "effect/Context";
import * as Digest from "effect/crypto/Digest";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import * as Tracer from "effect/Tracer";
import { pipe } from "effect/Function";
import {
  HttpBody,
  HttpEffect,
  HttpMiddleware,
  HttpPlatform,
  HttpRouter,
  HttpServerResponse,
  HttpServerRequest,
} from "effect/http";
import * as HttpIncomingMessage from "effect/http/HttpIncomingMessage";
import * as HttpApiBuilder from "effect/http-api/HttpApiBuilder";

import * as ServerConfig from "./config.ts";
import { ASSET_ROUTE_PREFIX, readMcpAppHtml, resolveAsset } from "./assets/AssetAccess.ts";
import { sourceControlMediaResponse } from "./assets/sourceControlMediaResponse.ts";
import { statMediaFile, streamMediaFile, type OpenMediaFile } from "./assets/MediaFile.ts";
import {
  ATTACHMENT_UPLOAD_ROUTE_PREFIX,
  storeAttachmentUpload,
  validateAttachmentUploadToken,
} from "./assets/AttachmentUpload.ts";
import { isDirectRouteRequest } from "./auth/utils.ts";
import { annotateEnvironmentRequest } from "./auth/http.ts";
import * as ServerEnvironment from "./environment/ServerEnvironment.ts";
import {
  browserApiCorsAllowedHeaders,
  browserApiCorsAllowedMethods,
  browserApiCorsExposedHeaders,
  DESKTOP_RENDERER_ORIGINS,
  MCP_HTTP_PATH,
} from "./httpCors.ts";
import { matchesIfNoneMatch, weakFileEtag } from "./httpConditional.ts";
import { allowLongUpload } from "./httpResponseErrorGuard.ts";
import { requestUrl } from "./requestUrl.ts";

const SVG_CONTENT_SECURITY_POLICY = "default-src 'none'; style-src 'unsafe-inline'; sandbox";
// Opaque origin blocks cookies, storage and API access while allowing scripts.
// Agent HTML can open without a click, so disallow blocking modals.
const HTML_CONTENT_SECURITY_POLICY =
  "sandbox allow-scripts allow-forms allow-popups allow-downloads";

const XML_DOCUMENT_MIME_TYPE_PATTERN = /(?:\/xml(?:$|-)|\+xml$)/i;
// Proxies may strip disposition; force document-capable downloads to octet-stream.
const DOWNLOAD_MIME_TYPE_PATTERN = /^[\w!#$&^.+-]+\/[\w!#$&^.+-]+$/;
const isSafeDownloadMimeType = (mimeType: string): boolean =>
  DOWNLOAD_MIME_TYPE_PATTERN.test(mimeType) &&
  !/^text\/html$/i.test(mimeType.trim()) &&
  !XML_DOCUMENT_MIME_TYPE_PATTERN.test(mimeType.trim());

// The served type and its sandbox policy come from this one answer, so they cannot disagree.
const inlineAssetMimeType = (filePath: string, claimed: string | undefined): string => {
  const claimedType = claimed?.split(";", 1)[0]?.trim().toLowerCase();
  if (claimedType !== undefined && DOWNLOAD_MIME_TYPE_PATTERN.test(claimedType)) return claimedType;
  return (
    hostPreviewMimeTypeFromExtension(/\.[^./\\]+$/.exec(filePath)?.[0] ?? "") ??
    Option.getOrElse(Mime.getType(filePath), () => "application/octet-stream")
  );
};

export function downloadContentDisposition(fileName?: string): string {
  if (fileName === undefined) {
    return "attachment";
  }
  // toWellFormed: encodeURIComponent throws URIError on unpaired surrogates.
  const sanitized = fileName.toWellFormed().replace(/[\p{Cc}"\\]/gu, "_");
  // Some clients decode percent escapes in the legacy filename. Keep the literal name in filename*.
  const asciiFallback = sanitized.replace(/[^\u0020-\u007e]|%(?=[0-9a-f]{2})/gi, "_");
  const needsExtended = asciiFallback !== sanitized;
  const extendedName = encodeURIComponent(sanitized).replace(
    /['()*]/g,
    (character) => `%${character.charCodeAt(0).toString(16).toUpperCase()}`,
  );
  return `attachment; filename="${asciiFallback}"${
    needsExtended ? `; filename*=UTF-8''${extendedName}` : ""
  }`;
}

export function assetResponseHeaders(
  filePath: string,
  options?: {
    readonly download?: boolean;
    readonly fileName?: string;
    readonly mimeType?: string;
  },
): Record<string, string> {
  const base = { "Cache-Control": "private, max-age=3600", "X-Content-Type-Options": "nosniff" };
  if (options?.download) {
    return {
      ...base,
      "Content-Disposition": downloadContentDisposition(options.fileName),
      "Content-Security-Policy": "default-src 'none'; sandbox",
      "Content-Type":
        options.mimeType !== undefined && isSafeDownloadMimeType(options.mimeType)
          ? options.mimeType
          : "application/octet-stream",
    };
  }
  const mimeType = inlineAssetMimeType(filePath, options?.mimeType);
  if (mimeType === "text/html") {
    return {
      ...base,
      "Content-Type": "text/html; charset=utf-8",
      "Content-Security-Policy": HTML_CONTENT_SECURITY_POLICY,
    };
  }
  return {
    ...base,
    "Content-Type": mimeType,
    // XML types render as documents, so they get the same policy as SVG.
    ...(XML_DOCUMENT_MIME_TYPE_PATTERN.test(mimeType)
      ? { "Content-Security-Policy": SVG_CONTENT_SECURITY_POLICY }
      : {}),
  };
}

function assetByteRange(header: string, size: bigint) {
  const match = /^bytes=(\d*)-(\d*)$/i.exec(header.trim());
  if (!match || (!match[1] && !match[2])) return null;
  const first = match[1] ? BigInt(match[1]) : null;
  const last = match[2] ? BigInt(match[2]) : null;
  if (first !== null && last !== null && last < first) return null;
  if (size === 0n || (first !== null && first >= size) || (first === null && last === 0n)) {
    return { _tag: "Unsatisfiable" as const };
  }
  const start = first ?? (last! >= size ? 0n : size - last!);
  const end = first === null || last === null || last >= size ? size - 1n : last;
  if (!Number.isSafeInteger(Number(start)) || !Number.isSafeInteger(Number(end))) {
    return { _tag: "Unsatisfiable" as const };
  }
  return {
    _tag: "Range" as const,
    offset: start,
    bytesToRead: end - start + 1n,
    contentRange: `bytes ${start}-${end}/${size}`,
  };
}

const FILE_PREVIEW_ETAG_MAX_BYTES = MCP_APP_MAX_HTML_BYTES;

const readBoundedFile = Effect.fn("readBoundedFile")(function* (filePath: string, limit: number) {
  const fs = yield* FileSystem.FileSystem;
  const info = yield* fs.stat(filePath);
  if (info.size > BigInt(limit)) return null;
  const chunks = yield* Stream.runCollect(fs.stream(filePath, { bytesToRead: limit + 1 }));
  const size = chunks.reduce((total, chunk) => total + chunk.byteLength, 0);
  if (size > limit) return null;
  const bytes = new Uint8Array(size);
  let position = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, position);
    position += chunk.byteLength;
  }
  return bytes;
});

const bytesOrHeadResponse = (
  body: Uint8Array,
  headers: Record<string, string>,
  method: "GET" | "HEAD",
  contentType?: string,
) =>
  method === "HEAD"
    ? HttpServerResponse.stream(Stream.empty, {
        status: 200,
        headers,
        contentLength: body.byteLength,
        ...(contentType !== undefined ? { contentType } : {}),
      })
    : HttpServerResponse.uint8Array(body, {
        headers,
        ...(contentType !== undefined ? { contentType } : {}),
      });

const filePreviewHashedResponse = Effect.fn("filePreviewHashedResponse")(function* (
  body: Uint8Array,
  headers: Record<string, string>,
  method: "GET" | "HEAD",
  ifNoneMatch: string | undefined,
  options?: { readonly acceptRanges?: boolean; readonly rangeHeader?: string },
) {
  const digest = yield* Digest.Digest;
  const hash = yield* digest.digestHex(Digest.sha256, body);
  const etag = `W/"fp-${hash.slice(0, 32)}"`;
  if (matchesIfNoneMatch(ifNoneMatch, etag)) {
    return HttpServerResponse.empty({
      status: 304,
      headers: { ...headers, ETag: etag, Vary: "Accept-Encoding" },
    });
  }
  if (options?.acceptRanges) {
    headers["Accept-Ranges"] = "bytes";
  }
  if (options?.rangeHeader) {
    const range = assetByteRange(options.rangeHeader, BigInt(body.byteLength));
    if (range?._tag === "Unsatisfiable") {
      return HttpServerResponse.empty({
        status: 416,
        headers: { ...headers, "Content-Range": `bytes */${body.byteLength}` },
      });
    }
    if (range?._tag === "Range") {
      const start = Number(range.offset);
      return HttpServerResponse.uint8Array(
        body.subarray(start, start + Number(range.bytesToRead)),
        {
          status: 206,
          headers: { ...headers, "Content-Range": range.contentRange },
        },
      );
    }
  }
  headers.ETag = etag;
  return bytesOrHeadResponse(body, headers, method);
});

export const assetFileResponse = Effect.fn("assetFileResponse")(function* (
  asset: {
    readonly path: string;
    readonly download?: boolean;
    readonly fileName?: string;
    readonly mimeType?: string;
    readonly file?: OpenMediaFile;
    readonly renderIntent?: "mcp-app" | "file-preview";
    readonly mcpAppDocumentProof?: string;
    readonly forwardHtmlEscape?: boolean;
  },
  rangeHeader?: string,
  ifRangeHeader?: string,
  method: "GET" | "HEAD" = "GET",
  isFrameNavigation = false,
  conditionalHeaders?: {
    readonly ifNoneMatch?: string | undefined;
    readonly ifModifiedSince?: string | undefined;
  },
) {
  const headers = assetResponseHeaders(asset.path, asset);
  const isFilePreview = asset.renderIntent === "file-preview";
  if (isFilePreview) {
    // The signed URL stays the same while the workspace file changes, so a reload must revalidate.
    headers["Cache-Control"] = "private, no-cache";
  }
  if (
    asset.renderIntent === "mcp-app" &&
    !asset.download &&
    headers["Content-Type"] === "text/html; charset=utf-8"
  ) {
    const bytes = yield* readMcpAppHtml(asset.path);
    if (bytes === null) {
      return HttpServerResponse.text("MCP app is too large to preview.", { status: 413 });
    }
    const html = pipe(
      new TextDecoder().decode(bytes),
      injectMcpAppThemeBootstrap,
      injectMcpAppCookieBootstrap,
    );
    // Never return the proof in a readable cross-origin fetch or cache it for one.
    const proof = asset.mcpAppDocumentProof;
    if (proof !== undefined) headers["Cache-Control"] = "private, no-store";
    headers["Referrer-Policy"] = "no-referrer";
    const body = new TextEncoder().encode(
      proof === undefined || isFrameNavigation ? injectMcpAppDocumentBootstrap(html, proof) : html,
    );
    return bytesOrHeadResponse(body, headers, method);
  }
  const isFilePreviewHtml =
    isFilePreview && !asset.download && headers["Content-Type"] === "text/html; charset=utf-8";
  if (isFilePreviewHtml) {
    const bytes = yield* readMcpAppHtml(asset.path);
    // A page too large to buffer falls through and is served as is, without scroll restoration.
    if (bytes !== null) {
      const script = new TextEncoder().encode(FILE_PREVIEW_SCROLL_SCRIPT);
      const body = new Uint8Array(bytes.byteLength + script.byteLength);
      body.set(bytes);
      body.set(script, bytes.byteLength);
      return yield* filePreviewHashedResponse(
        body,
        headers,
        method,
        conditionalHeaders?.ifNoneMatch,
      );
    }
  }
  if (
    asset.forwardHtmlEscape &&
    !asset.download &&
    headers["Content-Type"] === "text/html; charset=utf-8"
  ) {
    if (method === "HEAD") {
      return HttpServerResponse.stream(Stream.empty, { status: 200, headers });
    }
    const fs = yield* FileSystem.FileSystem;
    return HttpServerResponse.stream(
      fs
        .stream(asset.path)
        .pipe(Stream.concat(Stream.make(new TextEncoder().encode(HTML_RENDER_ESCAPE_SCRIPT)))),
      { headers },
    );
  }
  const mediaFile = asset.file;
  const mediaInfo = mediaFile ? yield* statMediaFile(asset.path, mediaFile) : undefined;
  const isMedia = /^(?:audio|video)\//i.test(asset.mimeType ?? "");
  if (isMedia) {
    // Without file identity, validators cannot guarantee byte equality; attachments must also expire with their URL.
    headers["Cache-Control"] = "private, no-store";
  }
  const hasRangeRequest = method === "GET" && Boolean(rangeHeader) && ifRangeHeader === undefined;
  const isAudioOrVideo = isMedia || /^(?:audio|video)\//i.test(headers["Content-Type"] ?? "");
  if (
    isFilePreview &&
    !isFilePreviewHtml &&
    !mediaFile &&
    !isAudioOrVideo &&
    (!hasRangeRequest || conditionalHeaders?.ifNoneMatch !== undefined)
  ) {
    // Workspace dependencies share a signed URL across edits; hash bounded bytes instead of relying on size/mtime.
    const bytes = yield* readBoundedFile(asset.path, FILE_PREVIEW_ETAG_MAX_BYTES);
    if (bytes !== null) {
      return yield* filePreviewHashedResponse(
        bytes,
        headers,
        method,
        conditionalHeaders?.ifNoneMatch,
        {
          acceptRanges: true,
          ...(hasRangeRequest && rangeHeader !== undefined ? { rangeHeader } : {}),
        },
      );
    }
  }
  let fileInfo: FileSystem.File.Info | undefined;
  if (!isMedia && !isFilePreview) {
    if (mediaInfo) {
      headers["Last-Modified"] = mediaInfo.mtime.toUTCString();
      headers.ETag = weakFileEtag(mediaInfo.size, mediaInfo.mtimeMs);
    } else {
      const fs = yield* FileSystem.FileSystem;
      fileInfo = yield* fs.stat(asset.path);
      const modifiedAt = Option.getOrUndefined(fileInfo.mtime);
      if (modifiedAt !== undefined) {
        headers["Last-Modified"] = modifiedAt.toUTCString();
        headers.ETag = weakFileEtag(fileInfo.size, modifiedAt.getTime());
      }
    }
    // Same-second overwrites share HTTP-date precision; only revalidate signed files with ETag.
    if (matchesIfNoneMatch(conditionalHeaders?.ifNoneMatch, headers.ETag)) {
      return HttpServerResponse.empty({
        status: 304,
        headers: { ...headers, Vary: "Accept-Encoding" },
      });
    }
  }
  let status = 200;
  let offset = 0n;
  let bytesToRead: bigint | undefined;
  {
    headers["Accept-Ranges"] = "bytes";
    // If-Range requires a matching validator. A full response is safe when we cannot validate it.
    if (method === "GET" && rangeHeader && ifRangeHeader === undefined) {
      const fs = yield* FileSystem.FileSystem;
      const info = mediaInfo ?? fileInfo ?? (yield* fs.stat(asset.path));
      const range = assetByteRange(rangeHeader, info.size);
      if (range?._tag === "Unsatisfiable") {
        return HttpServerResponse.empty({
          status: 416,
          headers: { ...headers, "Content-Range": `bytes */${info.size}` },
        });
      }
      if (range?._tag === "Range") {
        status = 206;
        offset = range.offset;
        bytesToRead = range.bytesToRead;
        headers["Content-Range"] = range.contentRange;
      }
    }
  }
  if (mediaFile && mediaInfo) {
    const size = bytesToRead ?? mediaInfo.size;
    headers["Content-Length"] = String(size);
    if (method === "HEAD" || size === 0n) {
      return HttpServerResponse.stream(Stream.empty, { status, headers });
    }
    const body = streamMediaFile(mediaFile, offset, size);
    if (!body) {
      return HttpServerResponse.text("File is too large to preview.", { status: 413 });
    }
    return HttpServerResponse.stream(body, {
      status,
      headers,
    });
  }
  const response = yield* HttpServerResponse.file(asset.path, {
    status,
    offset,
    bytesToRead,
    headers,
  });
  if (isMedia || headers.ETag === undefined) {
    return response.pipe(
      HttpServerResponse.removeHeader("etag"),
      HttpServerResponse.removeHeader("last-modified"),
    );
  }
  return HttpServerResponse.setHeader(response, "etag", headers.ETag);
});

// The default body limit for API routes. Routes that take more set their own limit.
export const API_MAX_BODY_BYTES = 1024 * 1024;
export const layerApiBodyLimit = HttpRouter.middleware(
  Effect.provideService(HttpIncomingMessage.MaxBodySize, ByteSize.bytes(API_MAX_BODY_BYTES)),
).layer;

// Node's async zlib runs on the libuv threadpool, which a pending macOS privacy prompt can
// wedge with blocked fs calls. Small in-memory bodies (the environment descriptor's 1 s
// fallback, API JSON) compress synchronously so they still answer; larger ones stay async.
const SYNC_COMPRESSION_MAX_BYTES = 64 * 1024;

const compressSync = (
  data: Uint8Array,
  algorithm: HttpPlatform.CompressionAlgorithm,
  level: number | undefined,
): Uint8Array => {
  switch (algorithm) {
    case "gzip":
      return NodeZlib.gzipSync(data, { level });
    case "deflate":
      return NodeZlib.deflateSync(data, { level });
    case "br":
      return NodeZlib.brotliCompressSync(data, {
        params: {
          ...(level === undefined ? {} : { [NodeZlib.constants.BROTLI_PARAM_QUALITY]: level }),
          [NodeZlib.constants.BROTLI_PARAM_SIZE_HINT]: data.byteLength,
        },
      });
    case "zstd":
      return NodeZlib.zstdCompressSync(
        data,
        level === undefined
          ? undefined
          : { params: { [NodeZlib.constants.ZSTD_c_compressionLevel]: level } },
      );
  }
};

const encodedResponse = (
  response: HttpServerResponse.HttpServerResponse,
  algorithm: HttpPlatform.CompressionAlgorithm,
  compressed: Uint8Array,
  contentType: string | undefined,
) => {
  const vary = response.headers.vary;
  const varyHasEncoding = vary?.toLowerCase().includes("accept-encoding") === true;
  const etag = response.headers.etag;
  return HttpServerResponse.setHeaders(
    HttpServerResponse.setBody(
      response,
      HttpBody.uint8Array(compressed, response.headers["content-type"] ?? contentType),
    ),
    {
      "content-length": String(compressed.byteLength),
      "content-encoding": algorithm,
      vary: varyHasEncoding ? vary : vary ? `${vary}, Accept-Encoding` : "Accept-Encoding",
      ...(etag !== undefined && !etag.startsWith("W/") ? { etag: `W/${etag}` } : {}),
    },
  );
};

const withSyncCompression = (compression: HttpPlatform.Compression): HttpPlatform.Compression => ({
  algorithms: compression.algorithms,
  compressResponse(response, algorithm, options) {
    const body = response.body;
    if (body._tag !== "Uint8Array" || body.body.byteLength > SYNC_COMPRESSION_MAX_BYTES) {
      return compression.compressResponse(response, algorithm, options);
    }
    return Effect.succeed(
      encodedResponse(
        response,
        algorithm,
        compressSync(body.body, algorithm, options?.level),
        body.contentType,
      ),
    );
  },
});

const compressionMiddleware = HttpMiddleware.compression({
  algorithms: ["zstd", "br", "gzip", "deflate"],
  levels: { zstd: 5, br: 5, gzip: 6 },
  minSize: 512,
});

export const layerHttpCompression = HttpRouter.middleware(
  (httpApp) =>
    compressionMiddleware(httpApp).pipe(
      Effect.updateService(HttpPlatform.HttpPlatform, (platform) => ({
        ...platform,
        compression: withSyncCompression(platform.compression),
      })),
    ),
  { global: true },
);

function withVaryOrigin(
  response: HttpServerResponse.HttpServerResponse,
): HttpServerResponse.HttpServerResponse {
  const existing = response.headers.vary;
  if (
    existing !== undefined &&
    existing.split(",").some((token) => token.trim().toLowerCase() === "origin")
  ) {
    return response;
  }
  return HttpServerResponse.setHeader(
    response,
    "vary",
    existing ? `${existing}, Origin` : "Origin",
  );
}

export const layerBrowserApiCors = Layer.unwrap(
  Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    const devOrigin = config.devUrl?.origin;
    // Credentialed dev requests need explicit Vite/Electron origins; originless desktop/native
    // requests and packaged servers use the non-credentialed wildcard.
    const wildcardCors = HttpMiddleware.cors({
      allowedMethods: browserApiCorsAllowedMethods,
      allowedHeaders: browserApiCorsAllowedHeaders,
      exposedHeaders: browserApiCorsExposedHeaders,
      maxAge: 600,
    });
    const devCors = devOrigin
      ? HttpMiddleware.cors({
          allowedOrigins: [devOrigin, ...DESKTOP_RENDERER_ORIGINS, ...config.devAllowedOrigins],
          credentials: true,
          allowedMethods: browserApiCorsAllowedMethods,
          allowedHeaders: browserApiCorsAllowedHeaders,
          exposedHeaders: browserApiCorsExposedHeaders,
          maxAge: 600,
        })
      : undefined;
    return HttpRouter.middleware(
      (httpEffect) => {
        const withWildcardCors = wildcardCors(httpEffect);
        const withDevCors = devCors ? devCors(httpEffect) : undefined;
        return Effect.flatMap(HttpServerRequest.HttpServerRequest, (request) => {
          const path = request.url.split("?", 1)[0];
          if (path === MCP_HTTP_PATH || path?.startsWith(`${MCP_HTTP_PATH}/up/`)) return httpEffect;
          if (!withDevCors) return withWildcardCors;
          if (request.headers.origin !== undefined) return withDevCors;
          if (request.method === "OPTIONS") {
            return Effect.map(withWildcardCors, withVaryOrigin);
          }
          return HttpEffect.appendPreResponseHandler((_request, response) =>
            Effect.succeed(withVaryOrigin(response)),
          ).pipe(Effect.andThen(withWildcardCors));
        });
      },
      { global: true },
    );
  }),
);

export const layerServerEnvironmentHttpApi = HttpApiBuilder.group(
  EnvironmentHttpApi,
  "metadata",
  Effect.fnUntraced(function* (handlers) {
    const serverEnvironment = yield* ServerEnvironment.ServerEnvironment;
    return handlers.handle(
      "descriptor",
      Effect.fn("environment.metadata.descriptor")(function* (args) {
        yield* annotateEnvironmentRequest(args.endpoint.identifier);
        return yield* serverEnvironment.getDescriptor;
      }),
    );
  }),
);

// Answers only for a launch that was handed a readiness secret, so the desktop app can tell the
// backend it started from any other listener at the same address.
export const layerDesktopReadinessProofRoute = HttpRouter.add(
  "GET",
  DESKTOP_READINESS_PROOF_PATH,
  Effect.gen(function* () {
    const config = yield* ServerConfig.ServerConfig;
    const request = yield* HttpServerRequest.HttpServerRequest;
    const secret = config.desktopReadinessSecret;
    const challenge = Option.getOrUndefined(requestUrl(request))?.searchParams.get(
      DESKTOP_READINESS_CHALLENGE_PARAM,
    );
    if (
      secret === undefined ||
      !challenge ||
      challenge.length > DESKTOP_READINESS_CHALLENGE_MAX_LENGTH
    ) {
      return HttpServerResponse.empty({ status: 404 });
    }
    return HttpServerResponse.text(yield* desktopReadinessProof(secret, challenge));
  }),
);

// Signed URLs carry their bearer token in the path; spans and request logs record it as REDACTED.
const SIGNED_URL_ROUTE_OPTIONS = { redactedParams: ["*"] };

// Request spans otherwise parent to the server's lifetime span, so every request shares one trace id.
export const withRootRequestSpans = <A, E, R>(layer: Layer.Layer<A, E, R>) =>
  Layer.fromBuild((memoMap, scope) =>
    Layer.buildWithMemoMap(layer, memoMap, scope).pipe(
      // ParentSpan is optional to every reader, so removing it leaves R satisfied.
      Effect.updateContext(
        (context: Context.Context<R>) =>
          Context.omit(Tracer.ParentSpan)(context) as Context.Context<R>,
      ),
    ),
  );

export const layerAssetRoute = HttpRouter.add(
  "GET",
  `${ASSET_ROUTE_PREFIX}/*`,
  Effect.gen(function* () {
    const request = yield* HttpServerRequest.HttpServerRequest;
    const url = requestUrl(request);
    if (Option.isNone(url)) {
      return HttpServerResponse.text("Bad Request", { status: 400 });
    }

    const suffix = url.value.pathname.slice(`${ASSET_ROUTE_PREFIX}/`.length);
    const separatorIndex = suffix.indexOf("/");
    if (separatorIndex <= 0) {
      return HttpServerResponse.text("Not Found", { status: 404 });
    }

    const asset = yield* resolveAsset(
      suffix.slice(0, separatorIndex),
      suffix.slice(separatorIndex + 1),
    );
    if (!asset) {
      return HttpServerResponse.text("Not Found", { status: 404 });
    }
    if (asset.kind === "bytes") {
      const digest = yield* Digest.Digest;
      const hash = yield* digest.digestHex(Digest.sha256, asset.bytes);
      const etag = `W/"b-${hash.slice(0, 32)}"`;
      const headers = {
        "cache-control": "private, max-age=3600",
        "x-content-type-options": "nosniff",
        etag,
      };
      if (matchesIfNoneMatch(request.headers["if-none-match"], etag)) {
        return HttpServerResponse.empty({
          status: 304,
          headers: { ...headers, vary: "Accept-Encoding" },
        });
      }
      return bytesOrHeadResponse(
        asset.bytes,
        headers,
        request.method === "HEAD" ? "HEAD" : "GET",
        asset.mimeType,
      );
    }
    if (asset.kind === "source-control-media") {
      return yield* sourceControlMediaResponse(asset, request.headers).pipe(
        Effect.tapError((cause) =>
          // The URL can carry a token in its query string, and the error keeps the request it
          // failed on; the host and the failure kind are enough to diagnose.
          Effect.logWarning("Failed to fetch source control media.", {
            host: URL.canParse(asset.url) ? new URL(asset.url).host : undefined,
            reason: cause.reason._tag,
          }),
        ),
        Effect.orElseSucceed(() =>
          HttpServerResponse.empty({
            status: 502,
            headers: { "cache-control": "private, no-store", "x-content-type-options": "nosniff" },
          }),
        ),
      );
    }
    return yield* assetFileResponse(
      { ...asset, forwardHtmlEscape: url.value.searchParams.has(HTML_RENDER_FULLSCREEN_PARAM) },
      request.method === "GET" ? request.headers.range : undefined,
      request.headers["if-range"],
      request.method === "HEAD" ? "HEAD" : "GET",
      request.headers.origin === undefined &&
        (request.headers["sec-fetch-mode"] ?? "navigate") === "navigate" &&
        (request.headers["sec-fetch-dest"] ?? "iframe") === "iframe",
      {
        ifNoneMatch: request.headers["if-none-match"],
        ifModifiedSince: request.headers["if-modified-since"],
      },
    ).pipe(
      Effect.orElseSucceed(() => HttpServerResponse.text("Internal Server Error", { status: 500 })),
    );
  }),
  SIGNED_URL_ROUTE_OPTIONS,
);

export const layerAttachmentUploadRoute = HttpRouter.add(
  "POST",
  `${ATTACHMENT_UPLOAD_ROUTE_PREFIX}/*`,
  Effect.gen(function* () {
    const request = yield* HttpServerRequest.HttpServerRequest;
    const url = requestUrl(request);
    if (Option.isNone(url)) {
      return HttpServerResponse.text("Bad Request", { status: 400 });
    }

    const token = url.value.pathname.slice(`${ATTACHMENT_UPLOAD_ROUTE_PREFIX}/`.length);
    if (!token) {
      return HttpServerResponse.text("Not Found", { status: 404 });
    }
    const claims = yield* validateAttachmentUploadToken(token);
    if (!claims) {
      return HttpServerResponse.text("Not Found", { status: 404 });
    }

    const contentLengthHeader = request.headers["content-length"];
    if (
      contentLengthHeader !== undefined &&
      (!Number.isInteger(Number(contentLengthHeader)) ||
        Number(contentLengthHeader) !== claims.sizeBytes)
    ) {
      return HttpServerResponse.text("Content-Length must match the upload size.", {
        status: 400,
      });
    }

    const large = claims.sizeBytes > PROVIDER_SEND_TURN_MAX_FILE_BYTES;
    // A relay or tunnel has its own body limit, and the bytes travel on this request.
    if (large && !isDirectRouteRequest(request)) {
      return HttpServerResponse.text("This connection accepts files up to 50 MB.", {
        status: 413,
      });
    }

    // The store reads the body only after it accepts the upload, so a refused upload is not read
    // and keeps its time limit. The request stream stays in the route scope until the response
    // is sent.
    const scope = yield* Effect.scope;
    const stored = yield* storeAttachmentUpload(
      claims,
      Stream.fromPull(
        Effect.suspend(() => {
          if (large) allowLongUpload(NodeHttpServerRequest.toIncomingMessage(request));
          return Stream.toPull(request.stream);
        }).pipe(Effect.provideService(Scope.Scope, scope)),
      ),
    );
    return stored.ok
      ? HttpServerResponse.empty({ status: 204 })
      : HttpServerResponse.text(stored.detail, { status: stored.status });
  }),
  SIGNED_URL_ROUTE_OPTIONS,
);
