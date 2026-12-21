import * as NodeHttpServerRequest from "@effect/platform-node/NodeHttpServerRequest";
import {
  AuthOrchestrationReadScope,
  AuthPreviewOperateScope,
  PREVIEW_STREAM_HOST_SETUP_CLOSE_CODE,
  PREVIEW_STREAM_UNAVAILABLE_CLOSE_CODE,
  PreviewStreamHostSetup,
  ThreadId,
} from "@seszat/contracts";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import {
  HttpPlatform,
  HttpRouter,
  HttpServerRequest,
  HttpServerResponse,
  Multipart,
} from "effect/http";
import * as Socket from "effect/socket/Socket";

import {
  authenticateMediaRequest,
  failEnvironmentInternal,
  requireEnvironmentOwner,
} from "../auth/http.ts";
import * as SessionStore from "../auth/SessionStore.ts";
import { assetResponseHeaders } from "../http.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as PreviewBrowser from "./PreviewBrowser.ts";
import * as PreviewBrowserHost from "./PreviewBrowserHost.ts";
import { makePreviewFrameWindow } from "./PreviewFrameWindow.ts";
import * as ServerBrowser from "./ServerBrowser.ts";
import { resolveSharedPreviewThreadId } from "./SharedThreadScope.ts";
import { requestUrl } from "../requestUrl.ts";

const PREVIEW_STREAM_ROUTE_PREFIX = "/api/preview-stream";
const TAB_GONE_CODE = 4404;

const DEFAULT_QUALITY = 70;
const MAX_SOCKET_BUFFER_BYTES = 8 * 1024 * 1024;
const LATENCY_PROBE = new Uint8Array(0);
const textDecoder = new TextDecoder();

const MAX_FRAME_WIDTH = 7680;
const MAX_FRAME_HEIGHT = 4320;
const FRAME_CAP_SUPPORTED = JSON.stringify({ type: "frameCapSupported" });

const intValue = (raw: unknown, fallback: number, max: number) => {
  const value = Number(raw);
  return Number.isFinite(value) && value > 0 ? Math.min(Math.round(value), max) : fallback;
};

const intParam = (params: URLSearchParams, name: string, fallback: number, max: number) =>
  intValue(params.get(name), fallback, max);

type Frame = Extract<ServerBrowser.ServerBrowserViewerOutput, { readonly _tag: "frame" }>;

const isAck = (message: unknown) =>
  typeof message === "object" && message !== null && "type" in message && message.type === "ack";

const isPause = (message: unknown) =>
  typeof message === "object" && message !== null && "type" in message && message.type === "pause";

const isResume = (message: unknown) =>
  typeof message === "object" && message !== null && "type" in message && message.type === "resume";

const asFrameCap = (message: unknown) =>
  typeof message === "object" &&
  message !== null &&
  "type" in message &&
  message.type === "frameCap" &&
  "maxWidth" in message &&
  "maxHeight" in message
    ? {
        maxWidth: intValue(message.maxWidth, 0, MAX_FRAME_WIDTH),
        maxHeight: intValue(message.maxHeight, 0, MAX_FRAME_HEIGHT),
      }
    : null;

const parseMessage = (chunk: Uint8Array | string): unknown => {
  try {
    return JSON.parse(typeof chunk === "string" ? chunk : textDecoder.decode(chunk));
  } catch {
    return null;
  }
};

export function makeGeckoTransfer<E>(
  viewer: ServerBrowser.ServerBrowserViewer,
  canOperate: boolean,
  write: (data: Uint8Array | string) => Effect.Effect<void, E>,
  disconnectSlowViewer: Effect.Effect<never>,
) {
  // A click can reach Firefox while the previous frame travels. Keep one
  // result ahead at most, and never interleave headers, bytes or ACKs.
  type GeckoReply = Extract<ServerBrowser.ServerBrowserViewerOutput, { _tag: "gecko" }>;
  let reply: GeckoReply | undefined;
  let prepared: GeckoReply | undefined;
  let offset = 0;
  let running = false;
  const waiting: unknown[] = [];
  const startCommand = (message: unknown) =>
    viewer.input(message).pipe(Effect.ignore, Effect.forkScoped, Effect.asVoid);
  const dispatch = Effect.suspend(() => {
    if (running || prepared || !waiting.length) return Effect.void;
    running = true;
    return startCommand(waiting.shift());
  });

  const advance = Effect.gen(function* () {
    // An ACK has no ID. Retire a revoked packet only after its last
    // outstanding chunk is acknowledged.
    while (reply || prepared) {
      if (!reply) {
        reply = prepared!;
        prepared = undefined;
        offset = 0;
      }
      const { id, data, valid } = reply;
      if (offset < data.length) {
        if (valid()) {
          if (!offset) yield* write(JSON.stringify({ type: "gecko", id, bytes: data.length }));
          if (valid()) {
            const part = data.subarray(offset, offset + 512 * 1024);
            offset += part.length;
            yield* write(part);
            break;
          }
        }
        yield* write(JSON.stringify({ type: "gecko", id, error: "expired" }));
      }
      reply = undefined;
    }
    yield* dispatch;
  });

  const send = (output: GeckoReply) => {
    if (prepared) return disconnectSlowViewer;
    running = false;
    prepared = output;
    return reply ? Effect.void : advance;
  };

  const receive = Effect.fnUntraced(function* (message: unknown, size: number) {
    if (isAck(message)) return yield* advance;
    if (!message || typeof message !== "object" || !("type" in message)) return;
    if (message.type === "gecko") {
      if (
        !("id" in message) ||
        typeof message.id !== "number" ||
        !Number.isSafeInteger(message.id) ||
        message.id <= 0 ||
        waiting.length >= 4 ||
        size > 128 * 1024
      )
        return yield* disconnectSlowViewer;
      const command = "command" in message ? message.command : null;
      const op = command && typeof command === "object" && "op" in command ? command.op : null;
      const tagged = { ...message, receivedGeneration: viewer.geckoGeneration!(op) };
      waiting.push(tagged);
      return yield* dispatch;
    }
    if (canOperate && (message.type === "takeControl" || message.type === "releaseControl"))
      return yield* startCommand(message);
    return;
  });
  return { send, receive };
}

const resolveStreamThreadId = (
  threads: Option.Option<ThreadManagementService.ThreadManagementService["Service"]>,
  threadId: string,
) =>
  Option.isNone(threads) || threadId.length === 0
    ? Effect.succeed(threadId)
    : resolveSharedPreviewThreadId(ThreadId.make(threadId), threads.value.getThreadShell);

// Request middleware owns tracing, including long-lived WebSocket sessions.
const makeHandler = Effect.fnUntraced(function* (
  browser: ServerBrowser.ServerBrowser["Service"],
  threads: Option.Option<ThreadManagementService.ThreadManagementService["Service"]>,
) {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const url = requestUrl(request);
  if (Option.isNone(url)) return HttpServerResponse.text("Bad Request", { status: 400 });
  if (url.value.pathname === `${PREVIEW_STREAM_ROUTE_PREFIX}/download`) {
    return yield* serveDownload(browser, threads, url.value.searchParams);
  }
  if (url.value.pathname === `${PREVIEW_STREAM_ROUTE_PREFIX}/upload`) {
    return request.method === "POST"
      ? yield* receiveUpload(browser, threads, url.value.searchParams)
      : HttpServerResponse.text("Method Not Allowed", { status: 405 });
  }
  if (
    url.value.pathname !== `${PREVIEW_STREAM_ROUTE_PREFIX}/ws` ||
    request.headers.upgrade?.toLowerCase() !== "websocket"
  ) {
    return HttpServerResponse.text("Not Found", { status: 404 });
  }
  const session = yield* authenticateMediaRequest(AuthOrchestrationReadScope);
  yield* requireEnvironmentOwner(session);
  const params = url.value.searchParams;
  const canOperate =
    session.scopes.includes(AuthPreviewOperateScope) && params.get("interactive") !== "false";
  const paused = params.get("paused") === "true";
  const threadId = params.get("threadId") ?? "";
  const tabId = params.get("tabId") ?? "";
  if (threadId.length === 0 || tabId.length === 0) {
    return HttpServerResponse.text("Not Found", { status: 404 });
  }
  const sessions = yield* SessionStore.SessionStore;
  const stream = Effect.scoped(
    Effect.gen(function* () {
      const attachInput = {
        gecko: params.get("render") === "gecko-v1",
        tabId,
        canOperate,
        maxWidth: intParam(params, "maxWidth", 1280, MAX_FRAME_WIDTH),
        maxHeight: intParam(params, "maxHeight", 800, MAX_FRAME_HEIGHT),
        quality: intParam(params, "quality", DEFAULT_QUALITY, 100),
        ...(paused ? { paused: true } : {}),
      };
      const attached = yield* browser
        .attachViewer({ threadId, ...attachInput })
        .pipe(
          Effect.catchTag("ServerBrowserTabNotFoundError", (error) =>
            resolveStreamThreadId(threads, threadId).pipe(
              Effect.flatMap((sharedThreadId) =>
                sharedThreadId === threadId
                  ? Effect.fail(error)
                  : browser.attachViewer({ threadId: sharedThreadId, ...attachInput }),
              ),
            ),
          ),
          Effect.map((viewer) => ({ _tag: "attached" as const, viewer })),
          Effect.catchTags({
            ServerBrowserTabNotFoundError: () => Effect.succeed({ _tag: "gone" as const }),
            ServerBrowserLaunchError: (error) => {
              const setup = hostSetup(error.cause);
              if (setup !== undefined) return Effect.succeed({ _tag: "hostSetup" as const, setup });
              return isBrowserUnavailable(error.cause)
                ? Effect.succeed({ _tag: "unavailable" as const, message: error.cause.message })
                : Effect.fail(error);
            },
          }),
        );
      const incoming = NodeHttpServerRequest.toIncomingMessage(request);
      // JPEGs are already compressed. Disabling deflate also keeps all
      // pending writes in the socket buffer we bound below, not a zlib queue.
      delete incoming.headers["sec-websocket-extensions"];
      const transport = incoming.socket;
      const socket = yield* request.upgrade;
      const reader = yield* socket.reader;
      const writer = yield* socket.writer;
      // A refused upgrade reads as an auth failure to ticket clients, so a
      // missing tab is a close code they stop on.
      const gone = writer.write(new Socket.CloseEvent(TAB_GONE_CODE, "tab closed"));
      if (attached._tag === "gone") {
        yield* gone;
        return HttpServerResponse.empty();
      }
      if (attached._tag === "hostSetup") {
        yield* writer.write(encodeJson({ type: "hostSetup", ...attached.setup }));
        yield* writer.write(
          new Socket.CloseEvent(PREVIEW_STREAM_HOST_SETUP_CLOSE_CODE, closeReason(attached.setup)),
        );
        return HttpServerResponse.empty();
      }
      if (attached._tag === "unavailable") {
        yield* writer.write(encodeJson({ type: "unavailable", message: attached.message }));
        yield* writer.write(
          new Socket.CloseEvent(
            PREVIEW_STREAM_UNAVAILABLE_CLOSE_CODE,
            Buffer.byteLength(attached.message) <= 123
              ? attached.message
              : "Seszat's headless browser is not available.",
          ),
        );
        return HttpServerResponse.empty();
      }
      const viewer = attached.viewer;
      // `write` returns once the frame is queued, so the viewer's `ack` messages say when
      // the link is done with it. One frame is on the wire and only the newest waits behind
      // it, so replies never queue behind stale images on a slow link. Only a link measured
      // as fast carries several unacked frames.
      const window = makePreviewFrameWindow();
      let streamPaused = paused;
      let pending: Frame | null = null;
      let lastSentOrigin: string | null | undefined = undefined;
      // Chromium's ack for each unacked frame, or null once it has been released.
      const held: Array<Effect.Effect<void> | null> = [];
      const disconnectSlowViewer = Effect.sync(() => transport.destroy()).pipe(
        Effect.andThen(Effect.interrupt),
      );
      const writeAll = (messages: Parameters<typeof writer.writeAll>[0]) =>
        Effect.suspend(() => {
          let bytes = 0;
          for (const data of messages) {
            bytes += (typeof data === "string" ? Buffer.byteLength(data) : data.byteLength) + 14;
          }
          if (transport.writableLength + bytes > MAX_SOCKET_BUFFER_BYTES) {
            return disconnectSlowViewer;
          }
          return writer.writeAll(messages);
        });
      const write = (data: Uint8Array | string) => writeAll([data]);
      // Clients older servers never told this keep reconnecting to change the cap.
      if (!viewer.geckoGeneration) yield* write(FRAME_CAP_SUPPORTED);
      const transfer = viewer.geckoGeneration
        ? makeGeckoTransfer(viewer, canOperate, write, disconnectSlowViewer)
        : undefined;
      // Frames are frequent and share the session span.
      const sendFrame = Effect.fnUntraced(function* (frame: Frame, now: number) {
        // Viewers ack every binary message and cannot decode an empty one, so it paints
        // nothing and its ack times the link without an image on it.
        const probing = window.idle();
        if (probing) window.sent(now, true);
        window.sent(now, false);
        // On a fast link Chromium is released at once: waiting for the viewer would cap
        // capture at the frames Chromium leaves unacked per round trip.
        const release = window.fast();
        held.push(release ? null : frame.ack);
        const origin = frame.origin ?? null;
        const originChanged = lastSentOrigin !== origin;
        if (originChanged) lastSentOrigin = origin;
        const messages: [Uint8Array | string, ...(Uint8Array | string)[]] = probing
          ? originChanged
            ? [LATENCY_PROBE, JSON.stringify({ type: "origin", origin }), frame.data]
            : [LATENCY_PROBE, frame.data]
          : originChanged
            ? [JSON.stringify({ type: "origin", origin }), frame.data]
            : [frame.data];
        // One write, so no other frame can come between the probe/origin and its image.
        yield* writeAll(messages);
        if (release) yield* Effect.forkScoped(frame.ack);
      });
      const sendOutput = Effect.zip(Queue.take(viewer.output), Clock.currentTimeMillis).pipe(
        Effect.flatMap(([output, now]) => {
          switch (output._tag) {
            case "gecko":
              return transfer ? transfer.send(output) : disconnectSlowViewer;
            case "frame": {
              if (streamPaused) {
                return Effect.forkScoped(output.ack).pipe(Effect.asVoid);
              }
              // A waiting frame is older, so a newer one replaces it and never follows it.
              const superseded = pending;
              const sending = window.canSend(now);
              pending = sending ? null : output;
              // Never sent, but Chromium still waits for its ack.
              return Effect.andThen(
                superseded ? Effect.forkScoped(superseded.ack) : Effect.void,
                sending ? sendFrame(output, now) : Effect.void,
              );
            }
            case "control": {
              lastSentOrigin = undefined;
              const { _tag: type, ...data } = output;
              return write(JSON.stringify({ type, ...data }));
            }
            case "geckoRefresh":
            case "viewport":
            case "clipboard":
            case "element":
            case "download":
            case "fileChooser":
            case "fileChooserClosed":
            case "selectMenu":
            case "selectMenuClosed":
            case "popup":
            case "pointer":
            case "probe": {
              const { _tag: type, ...data } = output;
              return write(JSON.stringify({ type, ...data }));
            }
            case "gone":
              return gone.pipe(Effect.andThen(Effect.interrupt));
            case "reconnect":
              return writer
                .write(new Socket.CloseEvent(1012, "reconnect"))
                .pipe(Effect.andThen(Effect.interrupt));
          }
        }),
      );
      // Incoming messages share the session span; frame acknowledgements are frequent.
      const receive = Effect.fnUntraced(function* (chunk: Uint8Array | string) {
        const message = parseMessage(chunk);
        if (transfer) return yield* transfer.receive(message, chunk.length);
        if (isPause(message) || isResume(message)) {
          const nextPaused = isPause(message);
          streamPaused = nextPaused;
          const dropped = nextPaused ? pending : null;
          if (nextPaused) pending = null;
          return yield* Effect.andThen(
            dropped ? Effect.forkScoped(dropped.ack) : Effect.void,
            viewer.setPaused(nextPaused).pipe(Effect.forkScoped, Effect.asVoid),
          );
        }
        const frameCap = asFrameCap(message);
        if (frameCap !== null) {
          if (frameCap.maxWidth === 0 || frameCap.maxHeight === 0) return;
          return yield* viewer
            .setFrameCap(frameCap.maxWidth, frameCap.maxHeight)
            .pipe(Effect.forkScoped, Effect.asVoid);
        }
        // Ownership serializes actions in the service. Keep reading so dialog
        // replies and takeover can unblock an action already waiting on the page.
        if (!isAck(message))
          return yield* canOperate
            ? viewer.input(message).pipe(Effect.ignore, Effect.forkScoped, Effect.asVoid)
            : Effect.void;
        const now = yield* Clock.currentTimeMillis;
        const ack = window.acked(now) === "frame" ? held.shift() : null;
        const next = !streamPaused && window.canSend(now) ? pending : null;
        if (next !== null) pending = null;
        // Forked: Chromium acks are paced and must not hold up input.
        return yield* Effect.andThen(
          ack ? Effect.forkScoped(ack) : Effect.void,
          next ? sendFrame(next, now) : Effect.void,
        );
      });
      const receiveInput = reader.pull.pipe(
        Effect.flatMap((chunks) => Effect.forEach(chunks, receive, { discard: true })),
      );
      return yield* Effect.raceFirst(Effect.forever(sendOutput), Effect.forever(receiveInput)).pipe(
        Effect.onInterrupt(() => Effect.sync(() => transport.destroy())),
      );
    }),
  ).pipe(
    Effect.catchTags({
      ServerBrowserLaunchError: (error) =>
        Effect.logWarning("server preview browser failed to start", { cause: error.cause }).pipe(
          Effect.as(HttpServerResponse.text("Service Unavailable", { status: 503 })),
        ),
    }),
    Effect.orElseSucceed(() => HttpServerResponse.empty()),
  );
  return yield* Effect.raceFirst(
    stream,
    sessions.awaitInvalidation(session.sessionId).pipe(
      Effect.as(HttpServerResponse.empty()),
      Effect.catchTags({
        SessionCredentialVerificationError: (error) =>
          failEnvironmentInternal("internal_error", error),
      }),
    ),
  );
});

const hostSetup = (cause: unknown): PreviewStreamHostSetup | undefined =>
  isSandboxError(cause)
    ? { need: "sandbox", command: cause.setupCommand }
    : isLibrariesError(cause)
      ? { need: "libraries", command: cause.setupCommand }
      : undefined;
const isSandboxError = Schema.is(PreviewBrowserHost.PreviewBrowserSandboxError);
const isLibrariesError = Schema.is(PreviewBrowserHost.PreviewBrowserLibrariesError);
const isBrowserUnavailable = Schema.is(
  Schema.Union([
    PreviewBrowser.PreviewBrowserInstallError,
    PreviewBrowser.PreviewBrowserInstallingError,
    PreviewBrowser.PreviewBrowserUnsupportedError,
  ]),
);
const encodeHostSetup = Schema.encodeSync(Schema.fromJsonString(PreviewStreamHostSetup));
const encodeJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));
// ws throws on a close reason over 123 bytes; the full command goes ahead as a message.
const closeReason = (setup: PreviewStreamHostSetup) => {
  const reason = encodeHostSetup(setup);
  return Buffer.byteLength(reason) <= 123
    ? reason
    : encodeHostSetup({ need: setup.need, command: "sudo npx @seszat/server browser setup" });
};

// The request span already covers this download route.
const serveDownload = Effect.fnUntraced(function* (
  browser: ServerBrowser.ServerBrowser["Service"],
  threads: Option.Option<ThreadManagementService.ThreadManagementService["Service"]>,
  params: URLSearchParams,
) {
  yield* requireEnvironmentOwner(yield* authenticateMediaRequest(AuthOrchestrationReadScope));
  const threadId = params.get("threadId") ?? "";
  const tabId = params.get("tabId") ?? "";
  const downloadId = params.get("id") ?? "";
  let download = yield* browser.openDownload({ threadId, tabId, downloadId });
  if (Option.isNone(download)) {
    const sharedThreadId = yield* resolveStreamThreadId(threads, threadId);
    if (sharedThreadId !== threadId) {
      download = yield* browser.openDownload({ threadId: sharedThreadId, tabId, downloadId });
    }
  }
  if (Option.isNone(download)) return HttpServerResponse.text("Not Found", { status: 404 });
  return yield* HttpServerResponse.file(download.value.path, {
    headers: assetResponseHeaders(download.value.path, {
      download: true,
      fileName: download.value.fileName,
    }),
  });
});

const UPLOAD_MAX_FILE_BYTES = 100 * 1024 * 1024;
const UPLOAD_MAX_FILES = 20;

// The request span already covers this upload route.
const receiveUpload = Effect.fnUntraced(
  function* (
    browser: ServerBrowser.ServerBrowser["Service"],
    threads: Option.Option<ThreadManagementService.ThreadManagementService["Service"]>,
    params: URLSearchParams,
  ) {
    yield* requireEnvironmentOwner(yield* authenticateMediaRequest(AuthPreviewOperateScope));
    const request = yield* HttpServerRequest.HttpServerRequest;
    const fs = yield* FileSystem.FileSystem;
    const parts = yield* request.multipart.pipe(
      Effect.provideContext(
        Multipart.limitsServices({
          maxParts: UPLOAD_MAX_FILES,
          maxFileSize: UPLOAD_MAX_FILE_BYTES,
          maxTotalSize: UPLOAD_MAX_FILE_BYTES,
          // By default a JSON part is read as a field, which would drop an uploaded `.json` file.
          fieldMimeTypes: [],
        }),
      ),
    );
    const files = yield* Effect.forEach(
      Object.values(parts).flatMap((value) =>
        Array.isArray(value) ? value.filter(Multipart.isPersistedFile) : [],
      ),
      (file) =>
        fs.readFile(file.path).pipe(
          Effect.map((bytes) => ({
            name: file.name,
            mimeType: file.contentType,
            buffer: Buffer.from(bytes),
          })),
        ),
    );
    const threadId = params.get("threadId") ?? "";
    const tabId = params.get("tabId") ?? "";
    const chooserId = params.get("chooser") ?? "";
    let answered = yield* browser.answerFileChooser({ threadId, tabId, chooserId, files });
    if (!answered) {
      const sharedThreadId = yield* resolveStreamThreadId(threads, threadId);
      if (sharedThreadId !== threadId) {
        answered = yield* browser.answerFileChooser({
          threadId: sharedThreadId,
          tabId,
          chooserId,
          files,
        });
      }
    }
    return answered
      ? HttpServerResponse.empty({ status: 204 })
      : HttpServerResponse.text("The page's file picker is no longer open.", { status: 409 });
  },
  (effect, _browser, _threads, _params) => effect.pipe(Effect.scoped),
);

export const routeLayer = HttpRouter.use((router) =>
  Effect.gen(function* () {
    const browser = yield* ServerBrowser.ServerBrowser;
    const threads = yield* Effect.serviceOption(ThreadManagementService.ThreadManagementService);
    const platform = yield* Effect.context<
      HttpPlatform.HttpPlatform | FileSystem.FileSystem | Path.Path
    >();
    const handler = makeHandler(browser, threads).pipe(Effect.provideContext(platform));
    yield* router.add("GET", `${PREVIEW_STREAM_ROUTE_PREFIX}/*`, handler);
    yield* router.add("POST", `${PREVIEW_STREAM_ROUTE_PREFIX}/upload`, handler);
  }),
);
