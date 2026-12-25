// @effect-diagnostics nodeBuiltinImport:off - Node's IP subnet matcher handles IPv4-mapped IPv6 without custom address parsing.
import * as NodeNet from "node:net";
import {
  DEFAULT_PROVIDER_HEALTH_REFRESH_INTERVAL,
  EnvironmentHttpApi,
  EnvironmentHttpForbiddenError,
} from "@seszat/contracts";
import { collectUsageLimits } from "@seszat/shared/usageLimits";
import { resolveServerBackgroundActivitySettings } from "@seszat/shared/backgroundActivitySettings";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Semaphore from "effect/Semaphore";
import { HttpEffect, HttpServerRequest, HttpServerResponse } from "effect/http";
import * as HttpApiBuilder from "effect/http-api/HttpApiBuilder";

import { ServerConfig } from "../config.ts";
import { annotateEnvironmentRequest } from "../auth/http.ts";
import { loopbackBindAddress } from "../auth/utils.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import { ServerSettingsService } from "../serverSettings.ts";
import { UsageLimitSources } from "./UsageLimitSources.ts";

const tailnetAddresses = new NodeNet.BlockList();
tailnetAddresses.addSubnet("100.64.0.0", 10, "ipv4");
tailnetAddresses.addSubnet("fd7a:115c:a1e0::", 48, "ipv6");

const loopbackAddresses = new NodeNet.BlockList();
loopbackAddresses.addSubnet("127.0.0.0", 8, "ipv4");
loopbackAddresses.addAddress("::1", "ipv6");

const isIn = (addresses: NodeNet.BlockList, address: string) => {
  const family = NodeNet.isIP(address);
  return family !== 0 && addresses.check(address, family === 4 ? "ipv4" : "ipv6");
};

const isTailnetAddress = (address: string) => isIn(tailnetAddresses, address);

/**
 * Whether a usage limits request comes from a tailnet client. An engine bound to its tailnet
 * address trusts only the transport peer. A loopback engine, such as stock Nostreka AI, is reached
 * through a local reverse proxy (Caddy, Tailscale Serve) and trusts only the client that proxy
 * appended to X-Forwarded-For. A loopback relay that appends nothing, a Cloudflare tunnel, or a
 * browser page never counts as a tailnet client.
 */
export const isTailnetUsageClient = (input: {
  readonly host: string | undefined;
  readonly peer: string;
  readonly headers: Readonly<Record<string, string | undefined>>;
}) => {
  if (input.headers.origin !== undefined) return false;
  if (isTailnetAddress(input.host ?? "")) return isTailnetAddress(input.peer);
  if (
    loopbackBindAddress(input.host) === undefined ||
    !isIn(loopbackAddresses, input.peer) ||
    input.headers["cf-ray"] !== undefined
  ) {
    return false;
  }
  return isTailnetAddress(input.headers["x-forwarded-for"]?.split(",").at(-1)?.trim() ?? "");
};

export const usageHttpApiLayer = HttpApiBuilder.group(
  EnvironmentHttpApi,
  "usage",
  Effect.fnUntraced(function* (handlers) {
    const config = yield* ServerConfig;
    const providers = yield* ProviderRegistry.ProviderRegistry;
    const sources = yield* UsageLimitSources;
    const settings = yield* ServerSettingsService;
    const scope = yield* Effect.scope;
    const refreshLock = yield* Semaphore.make(1);
    // Indicator reads must not wait for probes or cancel them when the client disconnects.
    // Skip concurrent refreshes instead of queueing one worker per poll.
    const refreshIfStale = Effect.gen(function* () {
      const interval = yield* settings.getSettings.pipe(
        Effect.map(
          (value) => resolveServerBackgroundActivitySettings(value).providerHealthRefreshInterval,
        ),
        Effect.orElseSucceed(() => DEFAULT_PROVIDER_HEALTH_REFRESH_INTERVAL),
      );
      const intervalMs = Duration.toMillis(interval);
      if (intervalMs <= 0) return;
      const cutoff = DateTime.toEpochMillis(yield* DateTime.now) - intervalMs;
      const stale = (yield* providers.getProviders).filter(
        (provider) => provider.enabled && Date.parse(provider.checkedAt) < cutoff,
      );
      const staleSources = (yield* sources.current).some(
        (source) => Date.parse(source.checkedAt) < cutoff,
      );
      yield* Effect.all(
        [
          Effect.forEach(
            stale,
            (provider) => providers.refreshInstance(provider.instanceId, { background: true }),
            {
              concurrency: 4,
              discard: true,
            },
          ),
          staleSources ? sources.refresh : Effect.void,
        ],
        { concurrency: "unbounded", discard: true },
      );
    }).pipe(refreshLock.withPermitsIfAvailable(1), Effect.ignoreCause({ log: true }));
    return handlers.handle(
      "limits",
      Effect.fn("environment.usage.limits")(function* (args) {
        yield* annotateEnvironmentRequest(args.endpoint.name);
        const request = yield* HttpServerRequest.HttpServerRequest;
        if (
          !isTailnetUsageClient({
            host: config.host,
            peer: Option.getOrElse(request.remoteAddress, () => ""),
            headers: request.headers,
          })
        ) {
          return yield* new EnvironmentHttpForbiddenError({
            message: "Usage limits require a tailnet connection.",
          });
        }
        yield* HttpEffect.appendPreResponseHandler((_request, response) =>
          Effect.succeed(HttpServerResponse.setHeader(response, "cache-control", "no-store")),
        );
        yield* refreshIfStale.pipe(Effect.forkIn(scope));
        return collectUsageLimits(
          yield* providers.getProviders,
          yield* sources.current,
          DateTime.toEpochMillis(yield* DateTime.now),
        );
      }),
    );
  }),
);
