import { PeerConnectionAuthorization, PeerConnectionError } from "@seszat/contracts";
import * as Effect from "effect/Effect";
import * as ByteSize from "effect/ByteSize";
import * as Layer from "effect/Layer";
import { HttpRouter, HttpServerRequest, HttpServerResponse } from "effect/http";

import { PEER_SESSION_PATH, PeerConnections } from "./PeerConnections.ts";

const receive = Effect.gen(function* () {
  const peers = yield* PeerConnections;
  const request = yield* HttpServerRequest.HttpServerRequest;
  const body = yield* request.json.pipe(
    Effect.mapError(
      () =>
        new PeerConnectionError({
          reason: "forbidden",
          message: "Invalid peer session request.",
        }),
    ),
  );
  const session = yield* peers.exchange(request.headers.authorization, body);
  return yield* HttpServerResponse.schemaJson(PeerConnectionAuthorization)(session, {
    headers: { "Cache-Control": "no-store" },
  }).pipe(
    Effect.mapError(
      () =>
        new PeerConnectionError({
          reason: "unavailable",
          message: "Peer authorization is temporarily unavailable.",
        }),
    ),
  );
}).pipe(
  Effect.catchTags({
    PeerConnectionError: (error) =>
      Effect.succeed(
        HttpServerResponse.text(error.message, {
          status: error.reason === "unavailable" ? 503 : 403,
          headers: { "Cache-Control": "no-store" },
        }),
      ),
  }),
  Effect.provideService(HttpServerRequest.MaxBodySize, ByteSize.bytes(64 * 1024)),
);

export const peerSessionRouteLayer = Layer.effectDiscard(
  Effect.gen(function* () {
    const peers = yield* PeerConnections;
    const router = yield* HttpRouter.HttpRouter;
    yield* router.add(
      "POST",
      PEER_SESSION_PATH,
      receive.pipe(Effect.provideService(PeerConnections, peers)),
    );
  }),
);
