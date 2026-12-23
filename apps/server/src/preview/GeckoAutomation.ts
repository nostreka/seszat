import {
  PreviewClearProfileError,
  SERVER_BROWSER_AUTOMATION_CLIENT_ID as clientId,
  type EnvironmentId,
  type PreviewAutomationDragInput,
  type PreviewAutomationRequest as Request,
  type PreviewAutomationResizeInput,
  type PreviewAutomationResizeResult,
  type PreviewAutomationSnapshotMetadata,
} from "@seszat/contracts";
import { normalizePreviewUrl } from "@seszat/shared/preview";
import { resolvePreviewViewport } from "@seszat/shared/previewViewport";
import { Deferred, Effect, Option, Stream } from "effect";
import {
  PreviewAutomationBroker,
  type PreviewAutomationConnectOptions,
} from "../mcp/PreviewAutomationBroker.ts";
import {
  checkViewportPoint,
  ServerBrowserOperationError,
  toOperationError,
} from "./ServerBrowserPage.ts";
import { BrowserControlInterrupted } from "./SessionControl.ts";
import type { Command, Reply, Scene, Target } from "./GeckoConnection.ts";
import { answerPicker } from "./GeckoUpload.ts";
import type { ServerBrowser } from "./ServerBrowser.ts";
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
const asking = () =>
  new BrowserControlInterrupted({
    reason: "dialogPending",
    message: "The page is asking a question. Read preview_status and answer with preview_dialog.",
  });
export function viewport(scene?: Partial<Scene>) {
  const [width, height] = scene?.size ?? [1280, 800];
  return { width, height };
}

// A fresh namespace prevents a stale locator from aliasing a new tab or run.
export function geckoAutomation(tabId: string, namespace = "") {
  const scene: Partial<Scene> = {};
  let serial = 0;
  let coordinates: { rev: number; y: number; shape: number; runId: Request["runId"] } | undefined;
  const refs = new Map<string, Target>();
  let focus: Scene["focus"];
  let rich: number | undefined;
  let keyTarget: number | undefined;
  function invalidate() {
    refs.clear();
    coordinates = undefined;
    focused({});
  }
  function focused(meta: Partial<Scene>) {
    focus = meta.focus;
    rich = meta.rich?.id;
    keyTarget = focus?.id ?? rich ?? meta.tabstop?.id;
  }

  function update(command: Command, m: Partial<Scene>) {
    if (
      (m.rev !== undefined && scene.rev !== m.rev) ||
      (m.y !== undefined && scene.y !== m.y) ||
      (m.shape !== undefined && scene.shape !== m.shape) ||
      (m.url !== undefined && scene.url !== m.url) ||
      // The targets of an earlier snapshot are somewhere else now.
      (m.size !== undefined && scene.size && String(scene.size) !== String(m.size)) ||
      command.op === "go"
    )
      invalidate();
    for (const field of [
      "url",
      "title",
      "rev",
      "height",
      "y",
      "loading",
      "back",
      "forward",
      "loginScope",
      "newTabScope",
      "size",
      "pinned",
      "clickModifiers",
      "canvasInput",
      "shape",
    ] as const)
      if (m[field] !== undefined) Object.assign(scene, { [field]: m[field] });
    Object.assign(scene, { dialog: m.dialog, picker: m.picker, passkey: m.passkey });
  }
  async function action(
    req: Request,
    send: (command: Command) => Promise<Pick<Reply, "meta" | "pixels">>,
  ) {
    const input = req.input as Record<string, unknown>;
    const call = async (command: Command) => {
      if (
        [
          "go",
          "point",
          "hover",
          "mouseDrag",
          "key",
          "sync",
          "select",
          "wheel",
          "insert",
          "dialog",
          "resize",
        ].includes(command.op)
      )
        command.metadataOnly = true;
      const reply = await send(command);
      if (reply.meta.outcome === "unknown") {
        const reason = reply.meta.dialog
          ? "Answer the dialog with preview_dialog. "
          : reply.meta.refused === "htmlDrag"
            ? "Firefox cancelled native HTML drag and drop. "
            : "";
        throw new Error(
          reason +
            "Part of the gesture may already have reached the page. Take a fresh preview_snapshot before trying again.",
        );
      }
      // Either the page was already asking, or this action made it ask.
      if (reply.meta.dialog && !["inspect", "snapshot", "dialog"].includes(command.op))
        throw asking();
      if (reply.meta.refused) {
        invalidate();
        if (reply.meta.refused === "htmlDrag")
          throw unsupported(
            "Firefox cancelled native HTML drag and drop. Only mouse drags are supported.",
          );
        throw new Error(
          `Firefox refused the action (${reply.meta.refused}). Refresh the snapshot.`,
        );
      }
      return reply;
    };
    if (req.pageGuard) {
      const { meta } = await call({ op: "inspect" });
      const { url, origin } = req.pageGuard;
      if (
        !meta.url ||
        (url !== undefined && url !== meta.url) ||
        (origin !== undefined && URL.parse(meta.url)?.origin !== origin)
      )
        throw changed();
    }
    const requireCanvas = () => {
      if (scene.canvasInput === false)
        throw unsupported(
          "Update Browser to click at coordinates, click more than once or drag the mouse.",
        );
      if (!coordinates || coordinates.runId !== req.runId) throw changed();
    };
    const position = (end: PreviewAutomationDragInput["source"]) => {
      if (typeof end === "string") {
        const target = refs.get(end);
        if (!target) throw changed();
        return target;
      }
      checkViewportPoint(end, viewport(scene));
      if (!Number.isInteger(end.x) || !Number.isInteger(end.y))
        throw new Error("Use whole CSS pixels in Firefox.");
      return { x: end.x, v: end.y };
    };
    const at = async (start: { id?: number; x: number; v: number }) => {
      const snapshot = coordinates;
      const { rev, y, shape } = snapshot ?? scene;
      const pos = { rev, y, shape, x: start.x, v: start.v };
      if (start.id !== undefined) return { ...pos, id: start.id };
      const { meta } = await call({ op: "hover", ...pos });
      if (meta.hit?.blocked)
        throw new Error("Firefox blocked this point. It may be a protected field.");
      if (!meta.hit?.id || coordinates !== snapshot) throw changed();
      return { ...pos, id: meta.hit.id };
    };
    switch (req.operation) {
      case "status":
        if (!req.pageGuard) await call({ op: "inspect" });
        return;
      case "open":
      case "navigate": {
        const target = input.target as { kind: string; url?: string } | undefined;
        const url = target?.kind === "url" ? target.url : input.url;
        if (req.operation === "navigate" && typeof url !== "string") throw unsupported();
        if (typeof url === "string")
          await call({ op: "go", url: normalizePreviewUrl(url), thread: true, jxl: false });
        else await call({ op: "inspect" });
        return;
      }
      case "dialog": {
        const { accept, promptText, authChallengeId } = input;
        // Answer only the question the agent has read, never one that replaced it.
        const question = scene.dialog;
        if (!question || authChallengeId !== undefined)
          throw new Error("No such dialog is pending. Read preview_status.");
        await call({
          op: "dialog",
          rev: scene.rev,
          id: question.id,
          accept,
          text: promptText,
          frame: 0,
        });
        return;
      }
      case "upload": {
        const deadline = performance.now() + req.timeoutMs;
        const { locator, selector, paths } = input;
        if (selector !== undefined) throw unsupported();
        if (locator !== undefined) {
          const target = refs.get(String(locator));
          if (!target) throw changed();
          const before = scene.picker?.id;
          const { id, x, v } = target;
          await call({ op: "point", rev: scene.rev, id, x, v, y: scene.y, frame: 0 });
          for (let tries = 0; tries < 20; tries++) {
            await call({ op: "inspect" });
            if (scene.picker && scene.picker.id !== before) break;
            await new Promise((resolve) => setTimeout(resolve, 100));
          }
          if (scene.picker?.id === before) throw new Error("This control opens no file picker.");
        } else await call({ op: "inspect" });
        if (!scene.picker)
          throw new Error(
            "No file picker is open. Click the page's upload control first, or pass the file input's locator.",
          );
        await answerPicker(scene.picker, paths as string[], deadline, call);
        invalidate();
        return;
      }
      case "snapshot": {
        const image = input.pixelsRequired !== false;
        const { meta, pixels } = await call({ op: image ? "snapshot" : "inspect" });
        refs.clear();
        const { rev, y, shape } = meta;
        scene.canvasInput = meta.canvasInput === true;
        coordinates =
          rev !== undefined && y !== undefined && shape !== undefined
            ? { rev, y, shape, runId: req.runId }
            : undefined;
        const snapshot = ++serial;
        const accessibilityTree = (meta.controls ?? [])
          .map((t) => {
            const ref = `t3-${namespace}${snapshot}-e${t.id}`;
            refs.set(`aria-ref=${ref}`, t);
            if (t.options) {
              const lines = [`- combobox ${JSON.stringify(t.name)} [ref=${ref}]`];
              for (const option of t.options) {
                const flags =
                  (option.selected ? " [selected]" : "") + (option.disabled ? " [disabled]" : "");
                lines.push(
                  `  - option ${JSON.stringify(option.label)} value=${JSON.stringify(option.value)}${flags}`,
                );
              }
              if (t.truncated) lines.push("  - … (options truncated)");
              return lines.join("\n");
            }
            return `- ${t.field || t.rich ? "textbox" : t.link ? "link" : "button"} ${JSON.stringify(t.name)} [ref=${ref}]${t.selected ? " [selected]" : ""}`;
          })
          .join("\n");
        const { width, height } = viewport(meta);
        const density = meta.size?.[2] ?? 2;
        const info: PreviewAutomationSnapshotMetadata = {
          tabId: tabId,
          url: meta.url ?? "",
          title: meta.title ?? "",
          loading: !!meta.loading,
          visibleText: meta.text ?? "",
          accessibilityTree,
          consoleEntries: [],
          networkEntries: [],
          actionTimeline: [],
          viewport: { width, height },
          screenshot: { width: width * density, height: height * density },
        };
        if (!image) return info;
        if (pixels.length < 24 || pixels.readUInt32BE() !== 0x89504e47)
          throw new Error("Missing Firefox screenshot.");
        return {
          ...info,
          screenshot: {
            mimeType: "image/png",
            data: pixels.toString("base64"),
            width: pixels.readUInt32BE(16),
            height: pixels.readUInt32BE(20),
          },
        };
      }
      case "resize": {
        if (!scene.size) await call({ op: "inspect" });
        if (!scene.size)
          throw unsupported("This Browser keeps every tab at 1280 × 800. Update it to resize one.");
        const setting = resolvePreviewViewport(input as PreviewAutomationResizeInput);
        await call(
          setting._tag === "fill"
            ? { op: "resize", fill: true }
            : { op: "resize", width: setting.width, height: setting.height },
        );
        invalidate();
        return {
          tabId,
          setting,
          viewport: viewport(scene),
        } satisfies PreviewAutomationResizeResult;
      }
      case "scroll": {
        if (input.deltaX || input.selector || typeof input.deltaY !== "number") throw unsupported();
        if (input.locator !== undefined) {
          const target = refs.get(String(input.locator));
          if (!target) throw changed();
          const { id, x, v } = target;
          await call({
            op: "wheel",
            rev: scene.rev,
            id,
            x,
            v,
            y: scene.y,
            frame: 0,
            deltaY: input.deltaY,
          });
          invalidate();
          return;
        }
        const { meta } = await call({ op: "inspect" });
        const y = Math.max(
          0,
          Math.min((meta.height ?? 0) - viewport(meta).height, (meta.y ?? 0) + input.deltaY),
        );
        await call({ op: "sync", rev: meta.rev, y, frame: 0, scroll: true });
        invalidate();
        return;
      }
      case "select": {
        const { values, locator } = input;
        if (typeof locator !== "string" || !Array.isArray(values) || values.length > 1)
          throw unsupported();
        const target = refs.get(locator);
        if (!target) throw changed();
        const { id, x, v, options } = target;
        if (!options) throw unsupported();
        let option: number | null = null;
        if (values.length) {
          const [entry] = values;
          if (typeof entry !== "string") throw unsupported();
          // Match the existing preview_act precedence, including duplicate values.
          const choice =
            options.find((o) => o.value === entry) ??
            options.find((o) => o.label === entry) ??
            options.find((o) => o.label.trim() === entry.trim());
          if (!choice || choice.disabled) throw new Error("Missing or disabled Firefox option.");
          option = choice.id;
        }
        const { meta } = await call({ op: "select", rev: scene.rev, id, x, v, y: scene.y, option });
        if (!meta.selected) throw changed();
        return { selected: meta.selected };
      }
      case "press": {
        const modifiers = new Set(input.modifiers as string[] | undefined);
        const ctrl = modifiers.has("Control") || modifiers.has("Meta");
        if (modifiers.has("Alt") || typeof input.key !== "string") throw unsupported();
        const key = input.key.length === 1 ? input.key.toLowerCase() : input.key;
        const { meta } = await call(
          rich !== undefined && !ctrl && key.length === 1
            ? { op: "insert", rev: scene.rev, id: rich, text: input.key }
            : {
                op: "key",
                rev: scene.rev,
                key,
                shift: modifiers.has("Shift"),
                ...(ctrl ? { ctrl } : {}),
                id: key === "Tab" ? undefined : keyTarget,
                frame: 0,
              },
        );
        focused(meta);
        return;
      }
      case "drag": {
        requireCanvas();
        const { source, target } = req.input as PreviewAutomationDragInput;
        const start = position(source);
        const end = position(target);
        if (start.x === end.x && start.v === end.v)
          throw new Error("Choose two different drag points.");
        const pos = await at(start);
        await call({
          op: "mouseDrag",
          ...pos,
          endX: end.x,
          endY: end.v,
          ...("id" in end ? { endId: end.id } : {}),
        });
        invalidate();
        return;
      }
      case "type":
      case "hover":
      case "click": {
        const modifiers = new Set(input.modifiers as string[] | undefined);
        const ctrl = modifiers.has("Control") || modifiers.has("Meta");
        const shift = modifiers.has("Shift");
        if (
          input.selector ||
          (input.x !== undefined && req.operation !== "click") ||
          (input.button && input.button !== "left") ||
          (req.operation !== "click" && modifiers.size > 0) ||
          modifiers.has("Alt")
        )
          throw unsupported();
        const multiple =
          req.operation === "click" && input.clickCount !== undefined && input.clickCount !== 1;
        if (input.x !== undefined || multiple) requireCanvas();
        if ((ctrl || shift) && !scene.clickModifiers)
          throw unsupported(
            "This Browser does not support modifier clicks. Update it to click with Control, Meta, or Shift.",
          );
        if (req.operation !== "type" || input.locator !== undefined) {
          const target = position(
            input.x !== undefined
              ? { x: input.x as number, y: input.y as number }
              : String(input.locator),
          );
          if (req.operation === "type" && !("id" in target && (target.field || target.rich)))
            throw unsupported();
          const pos = await at(target);
          const { meta } = await call({
            op: req.operation === "hover" ? "hover" : "point",
            ...pos,
            ...(multiple ? { clickCount: input.clickCount } : {}),
            frame: 0,
            ...(ctrl ? { ctrl } : {}),
            ...(shift ? { shift } : {}),
          });
          if (req.operation === "hover") return;
          focused(meta);
          if (req.operation === "click") return;
          if ((focus?.id ?? rich) !== pos.id) throw changed();
        }
        if (typeof input.text !== "string") throw changed();
        if (rich !== undefined) {
          const editor = { rev: scene.rev, id: rich };
          if (input.clear) {
            await call({ op: "key", ...editor, key: "a", ctrl: true, frame: 0 });
            await call({ op: "key", ...editor, key: "Delete", frame: 0 });
          }
          // Typing costs a page task per character, so a longer text goes in as a paste.
          const paste = input.text.includes("\n") || input.text.length > 200;
          const characters = Array.from(input.text);
          for (let at = 0; at < characters.length; at += 8_000) {
            const text = characters.slice(at, at + 8_000).join("");
            const { meta } = await call({ op: "insert", ...editor, text, paste });
            if (meta.changed) throw changed();
          }
          return;
        }
        if (!focus) throw changed();
        const prefix = input.clear ? "" : focus.value.slice(0, focus.start);
        const value = prefix + input.text + (input.clear ? "" : focus.value.slice(focus.end));
        const end = prefix.length + input.text.length;
        await call({ op: "edit", rev: scene.rev, id: focus.id, value, start: end, end });
        focus = { ...focus, value, start: end, end };
        return;
      }
      default:
        throw unsupported();
    }
  }

  return {
    scene,
    update,
    invalidate,
    action: (...args: Parameters<typeof action>) =>
      action(...args).catch((error: unknown) => {
        coordinates = undefined;
        throw error;
      }),
  };
}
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
        "snapshot",
        "click",
        "drag",
        "hover",
        "select",
        "scroll",
        "type",
        "press",
        "dialog",
        "upload",
        "resize",
        "close",
      ],
    },
    { preferred: true, ...options },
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
