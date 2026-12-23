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

// Only the embedding executable supplies these layers. Standalone launches never
// resolve code from the user's working directory, environment or saved settings.
export interface HostLayers {
  readonly peerLinks?: () => ReadonlyArray<HostPeerLink>;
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
