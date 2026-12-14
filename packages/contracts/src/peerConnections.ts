import * as Schema from "effect/Schema";

import { EnvironmentId, TrimmedNonEmptyString } from "./baseSchemas.ts";

export const PeerConnectionMember = Schema.Struct({
  environmentId: EnvironmentId,
  name: TrimmedNonEmptyString,
  url: TrimmedNonEmptyString,
});
export type PeerConnectionMember = typeof PeerConnectionMember.Type;

export const PeerConnections = Schema.Struct({
  groupId: TrimmedNonEmptyString,
  members: Schema.Array(PeerConnectionMember),
});
export type PeerConnections = typeof PeerConnections.Type;

export const AuthorizePeerConnectionInput = Schema.Struct({
  environmentId: EnvironmentId,
});
export type AuthorizePeerConnectionInput = typeof AuthorizePeerConnectionInput.Type;

export const PeerConnectionAuthorization = Schema.Struct({
  environmentId: EnvironmentId,
  bearerToken: TrimmedNonEmptyString,
  expiresAt: Schema.DateTimeUtc,
});
export type PeerConnectionAuthorization = typeof PeerConnectionAuthorization.Type;

export class PeerConnectionError extends Schema.TaggedError<PeerConnectionError>()(
  "PeerConnectionError",
  {
    reason: Schema.Literals(["not-configured", "forbidden", "unavailable"]),
    message: Schema.String,
  },
) {}
