import * as Context from "effect/Context";
import type * as Layer from "effect/Layer";
import type { HttpRouter } from "effect/http";
import type * as McpHttpServer from "./mcp/McpHttpServer.ts";
import type { HostServices } from "./server.ts";

// Only the embedding executable supplies these layers. Standalone launches never
// resolve code from the user's working directory, environment or saved settings.
export interface HostLayers {
  readonly routes: Layer.Layer<never, never, HostServices | HttpRouter.HttpRouter>;
  readonly tools: (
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
