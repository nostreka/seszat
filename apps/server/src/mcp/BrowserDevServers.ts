import {
  AuthOrchestrationOperateScope,
  EnvironmentAuthorizationError,
  EnvironmentPortTarget,
  type PreviewAutomationStreamEvent,
} from "@seszat/contracts";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import type * as Socket from "effect/socket/Socket";
import type { PreviewTunnel } from "../preview/PreviewTunnel.ts";

type Target = { readonly threadId: string; readonly requestId: string };
type Connection = Target & { readonly streamId: string };
type Route = {
  owner: symbol | undefined;
  readonly threadId: string;
  readonly port: number;
  readonly closed: Deferred.Deferred<void>;
  readonly sockets: Map<string, Socket.Writer | undefined>;
};

const isPort = Schema.is(EnvironmentPortTarget);
const denied = () =>
  new EnvironmentAuthorizationError({
    message: "Open this development server in an authorized agent tab.",
    requiredScope: AuthOrchestrationOperateScope,
  });

// Each authenticated RPC socket owns its routes. Only a broker request on an
// approved browser stream can name the port. The client can only refer back to it.
export function browserDevServers(
  tunnel: Pick<PreviewTunnel["Service"], "connect" | "watchTurnedOff"> | undefined,
  servedPort: number | undefined,
) {
  const routes = new Map<string, Route>();
  const close = ({ threadId, requestId }: Target) => {
    const route = routes.get(requestId);
    if (route?.threadId !== threadId) return;
    routes.delete(requestId);
    Deferred.doneUnsafe(route.closed, Effect.void);
  };
  // A confirmed page belongs to this socket until the tab closes. Only the
  // automation stream expires with the run. Pending opens still die with it.
  const retain = (requestId: string) => {
    const route = routes.get(requestId);
    if (route) route.owner = undefined;
  };
  function track<E>(source: Stream.Stream<PreviewAutomationStreamEvent, E>) {
    const owner = Symbol();
    return source.pipe(
      Stream.map((event) => {
        if (event.type !== "request" || !tunnel || routes.size >= 36) return event;
        const { threadId, requestId, operation, input } = event.request;
        if (
          (operation === "open" || operation === "navigate") &&
          typeof input === "object" &&
          input !== null &&
          "target" in input &&
          isPort(input.target)
        ) {
          routes.set(requestId, {
            owner,
            threadId,
            port: input.target.port,
            closed: Deferred.makeUnsafe(),
            sockets: new Map(),
          });
        }
        return event;
      }),
      Stream.ensuring(
        Effect.sync(() => {
          for (const [requestId, route] of routes) {
            if (route.owner === owner) close({ threadId: route.threadId, requestId });
          }
        }),
      ),
    );
  }
  const subscribe = ({ threadId, requestId, streamId }: Connection) =>
    Stream.unwrap(
      Effect.gen(function* () {
        const active = routes.get(requestId);
        if (
          !tunnel ||
          !active ||
          active.threadId !== threadId ||
          active.sockets.has(streamId) ||
          active.sockets.size >= 32
        )
          return yield* denied();
        active.sockets.set(streamId, undefined);
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => {
            active.sockets.delete(streamId);
          }),
        );
        const off = yield* tunnel.watchTurnedOff;
        const { reader, writer } = yield* tunnel
          .connect({ port: active.port, servedPort })
          .pipe(Effect.mapError(denied));
        if (routes.get(requestId) !== active) return yield* denied();
        active.sockets.set(streamId, writer);
        // The first empty chunk acknowledges the dial before the browser writes its HTTP request.
        return Stream.make(new Uint8Array(0)).pipe(
          Stream.concat(
            Stream.fromPull(Effect.succeed(reader.pull)).pipe(
              Stream.map((chunk) =>
                typeof chunk === "string" ? new TextEncoder().encode(chunk) : chunk,
              ),
              Stream.catch(() => Stream.empty),
            ),
          ),
          Stream.interruptWhen(Deferred.await(active.closed)),
          Stream.interruptWhen(off),
        );
      }),
    );
  const write = Effect.fn("BrowserDevServers.write")(function* ({
    threadId,
    requestId,
    streamId,
    data,
  }: Connection & { readonly data: Uint8Array }) {
    const route = routes.get(requestId);
    const writer = route?.sockets.get(streamId);
    if (!writer || route?.threadId !== threadId) return yield* denied();
    yield* writer.write(data).pipe(Effect.mapError(denied));
  });
  return {
    track,
    retain,
    subscribe,
    write,
    close: (target: Target) => Effect.sync(() => close(target)),
  };
}
