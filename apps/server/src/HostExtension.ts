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

/** Where the embedding application serves `/v1/preferences`. The token must not outlive the endpoint. */
export interface HostSettingsService {
  /** An http://127.0.0.1 origin. */
  readonly url: string;
  readonly token: string;
}

/** Read for every request, because the endpoint can move. Undefined while it is not running. */
export class HostSettingsServiceReader extends Context.Reference<
  () => HostSettingsService | undefined
>("seszat/HostSettingsServiceReader", { defaultValue: () => () => undefined }) {}

// Only the embedding executable supplies these layers. Standalone launches never
// resolve code from the user's working directory, environment or saved settings.
export interface HostLayers {
  readonly peerLinks?: () => ReadonlyArray<HostPeerLink>;
  /** Used only after the owner runs `settings-sync connect --host`. */
  readonly settingsService?: () => HostSettingsService | undefined;
  /** Finish locally recorded revocations before recovery starts. Return the shutdown hook. */
  readonly peerSessions?: (sessions: HostPeerSessions) => Promise<() => void>;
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
