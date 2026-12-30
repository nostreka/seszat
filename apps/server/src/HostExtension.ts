import * as Context from "effect/Context";
import type * as Layer from "effect/Layer";
import type { HttpRouter } from "effect/http";
import type * as McpHttpServer from "./mcp/McpHttpServer.ts";
import type { HostServices } from "./server.ts";

/** The host owns the grant and must check it on each request, including after reconnects. */
export interface HostPeerLink {
  /** Stable across reconnects. Change when replacing the grant or receiving session. */
  readonly id: string;
  readonly environmentId: string;
  readonly label: string;
  /** Epoch milliseconds. */
  readonly linkedAt: number;
  readonly expiresAt: number;
  /** Omit while offline. The path includes the query, and the response may be a live stream. */
  readonly fetch?: (path: string, init: RequestInit) => Promise<Response>;
}

/** Private to the receiving host. Never forward the session or its bearer to another host. */
export interface HostPeerSessions {
  readonly issue: (
    label: string,
  ) => Promise<{ sessionId: string; token: string; expiresAt: number }>;
  /** After fencing and draining the grant. Only a confirmed revocation should stop running work. */
  readonly revoke: (sessionId: string) => Promise<void>;
}

export class HostPeerLinks extends Context.Reference<() => ReadonlyArray<HostPeerLink>>(
  "seszat/HostPeerLinks",
  { defaultValue: () => () => [] },
) {}

/** Private loopback endpoint for preferences, attachment retention or file deliveries. Its token must not outlive the service. */
export interface HostSettingsService {
  /** An http://127.0.0.1 origin. */
  readonly url: string;
  readonly token: string;
}

/** Read for every request, because the endpoint can move. Undefined while it is not running. */
export class HostFileService extends Context.Reference<
  (() => HostSettingsService | undefined) | undefined
>("seszat/HostFileService", { defaultValue: () => undefined }) {}

export class HostSettingsServiceReader extends Context.Reference<
  () => HostSettingsService | undefined
>("seszat/HostSettingsServiceReader", { defaultValue: () => () => undefined }) {}

/**
 * Set while the embedding application keeps files from threads. A deleted thread's files then wait
 * until it has them. `service` is missing while it cannot take any.
 */
export interface HostAttachmentKeeper {
  readonly service: HostSettingsService | undefined;
}

export class HostAttachmentKeeperReader extends Context.Reference<
  () => HostAttachmentKeeper | undefined
>("seszat/HostAttachmentKeeperReader", { defaultValue: () => () => undefined }) {}

/** One public link to a development server on this machine. `label` is its only secret; never log it. */
export interface HostDevLink {
  readonly id: string;
  readonly label: string;
  readonly port: number;
  readonly expiresAt: number;
}

export interface HostDevLinksPublisher {
  /**
   * Full replacement of the published list. Resolves with the current public host once the gateway
   * accepted it, e.g. "link.nostreka.org"; an empty list disconnects. Rejects with an Error whose
   * `code` is "unavailable" | "forbidden".
   */
  readonly publish: (links: ReadonlyArray<HostDevLink>) => Promise<{ readonly host: string }>;
  readonly close: () => void;
}

export interface HostDevLinksContext {
  /**
   * One raw connection to the link's loopback port. Refuses a revoked/expired/unknown id, the
   * server's own port and a disabled preview tunnel, with a `DevLinkError` whose `reason` says
   * which. The stream is destroyed when the link ends.
   */
  readonly dial: (linkId: string, signal: AbortSignal) => Promise<import("node:stream").Duplex>;
  /** Gateway connection went up or down. The host reconnects by itself with the last published list. */
  readonly onStatus: (online: boolean) => void;
}

/** Undefined where nothing publishes links, which hides the feature. */
export class HostDevLinks extends Context.Reference<
  ((context: HostDevLinksContext) => HostDevLinksPublisher) | undefined
>("seszat/HostDevLinks", { defaultValue: () => undefined }) {}

// Only the embedding executable supplies these layers. Standalone launches never
// resolve code from the user's working directory, environment or saved settings.
export interface HostLayers {
  readonly peerLinks?: () => ReadonlyArray<HostPeerLink>;
  /** Authenticated loopback origin for /files/deliveries. Resolve again on every call. */
  readonly fileService?: () => HostSettingsService | undefined;
  /** Used only after the owner runs `settings-sync connect --host`. */
  readonly settingsService?: () => HostSettingsService | undefined;
  /** Read before a deleted thread's files are removed. */
  readonly attachmentKeeper?: () => HostAttachmentKeeper | undefined;
  /** Finish locally recorded revocations before recovery starts. Return the shutdown hook. */
  readonly peerSessions?: (sessions: HostPeerSessions) => Promise<() => void>;
  /** Called once per server start. Without it, public links to development servers are unavailable. */
  readonly devLinks?: (context: HostDevLinksContext) => HostDevLinksPublisher;
  readonly routes?: Layer.Layer<never, never, HostServices | HttpRouter.HttpRouter>;
  readonly tools?: (
    register: typeof McpHttpServer.seszatToolkitRegistration,
  ) => Layer.Layer<never, never, HostServices | Layer.Services<typeof McpHttpServer.layerTools>>;
}

export type LoadHost = () => Promise<HostLayers>;

export class HostExtension extends Context.Reference<HostLayers | undefined>(
  "seszat/HostExtension",
  {
    defaultValue: () => undefined,
  },
) {}
