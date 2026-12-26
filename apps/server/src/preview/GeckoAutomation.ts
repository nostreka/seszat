import {
  PreviewClearProfileError,
  SERVER_BROWSER_AUTOMATION_CLIENT_ID as clientId,
  type EnvironmentId,
  type PreviewAutomationRequest as Request,
} from "@seszat/contracts";
import { geckoAutomation as automation, geckoOperations } from "@seszat/sdk/gecko";
import { normalizePreviewUrl } from "@seszat/shared/preview";
import { resolvePreviewViewport } from "@seszat/sdk/previewViewport";
import { Deferred, Effect, Option, Stream } from "effect";
import {
  PreviewAutomationBroker,
  type PreviewAutomationConnectOptions,
} from "../mcp/PreviewAutomationBroker.ts";
import { ServerBrowserOperationError, toOperationError } from "./ServerBrowserPage.ts";
import { BrowserControlInterrupted } from "./SessionControl.ts";
import { answerPicker } from "./GeckoUpload.ts";
import type { ServerBrowser } from "./ServerBrowser.ts";
export { viewport } from "@seszat/sdk/gecko";
export const unsupported = (
  message = "Unsupported by remote Firefox. Use a public HTTPS URL and aria-ref from the latest viewport snapshot.",
) => new ServerBrowserOperationError({ tag: "PreviewAutomationUnsupportedClientError", message });
export const missing = () =>
  new ServerBrowserOperationError({
    tag: "PreviewAutomationTabNotFoundError",
    message: "Firefox tab no longer available.",
  });
export const changed = () =>
  new BrowserControlInterrupted({
    reason: "targetChanged",
    message: "Firefox target changed. Take a fresh snapshot.",
  });

// A fresh namespace prevents a stale locator from aliasing a new tab or run.
export const geckoAutomation = (tabId: string, namespace = "") =>
  automation(tabId, namespace, {
    unsupported,
    normalizeUrl: normalizePreviewUrl,
    resolveViewport: resolvePreviewViewport,
    upload: answerPicker,
  });
export const serveGeckoAutomation = Effect.fn("GeckoAutomation.serve")(function* (
  environmentId: EnvironmentId,
  options: PreviewAutomationConnectOptions,
  execute: (req: Request) => Promise<unknown>,
  connected: (id: string) => void,
) {
  const broker = yield* PreviewAutomationBroker;
  const ready = yield* Deferred.make<void>();
  const session = yield* broker.connect(
    {
      clientId,
      environmentId,
      supportedOperations: [
        "open",
        "status",
        "navigate",
        "close",
        ...geckoOperations,
        ...(options.personalBrowser ? (["requestTakeover"] as const) : []),
      ],
    },
    { preferred: true, remoteFirefox: true, ...options },
  );
  yield* session.pipe(
    Stream.runForEach((event) => {
      if (event.type === "connected") {
        connected(event.connectionId);
        return Deferred.succeed(ready, undefined).pipe(Effect.asVoid);
      }
      const { request } = event;
      return Effect.tryPromise({ try: () => execute(request), catch: toOperationError }).pipe(
        Effect.match({
          onSuccess: (result) => ({ ok: true as const, result }),
          onFailure: (e) => ({
            ok: false as const,
            error: {
              _tag: e.tag,
              message: e.message,
              ...(e.detail === undefined ? {} : { detail: e.detail }),
            },
          }),
        }),
        Effect.flatMap((outcome) =>
          broker.respond({
            clientId,
            connectionId: event.connectionId,
            requestId: request.requestId,
            ...outcome,
          }),
        ),
        Effect.ignore,
        Effect.forkScoped,
        Effect.asVoid,
      );
    }),
    Effect.forkScoped,
  );
  yield* Deferred.await(ready);
});
export const geckoFeatures = {
  answerFileChooser: () => Effect.succeed(false),
  openDownload: () => Effect.succeed(Option.none()),
  downloadLink: () => Effect.fail(unsupported()),
  clearProfile: (profileId: string) =>
    Effect.fail(new PreviewClearProfileError({ profileId, cause: unsupported() })),
  profileReporter: Effect.succeed(() => Effect.void),
} satisfies Omit<ServerBrowser["Service"], "attachViewer">;
