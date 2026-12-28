import * as Schema from "effect/Schema";

import { IsoDateTime, ThreadId, TrimmedNonEmptyString } from "./baseSchemas.ts";

/**
 * A dev link opens one HTTP port on this server's loopback to anyone who has its URL, until it
 * expires or is revoked. The URL is the credential, so only sessions that could reach the port
 * through the preview tunnel may read it.
 */
export const DEV_LINK_TTL_MS = 24 * 60 * 60 * 1000;
export const DEV_LINK_LIMIT = 16;

const DevLinkPort = Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 65_535 }));

/** Path, query and fragment, always on the link's own host. */
export const DevLinkPath = Schema.String.check(
  Schema.isMaxLength(2_048),
  Schema.isPattern(/^(?!\/[/\\]|\\)[^\r\n\0]*$/),
);

export const DevLink = Schema.Struct({
  /** Not secret, unlike `url`. */
  id: TrimmedNonEmptyString,
  url: TrimmedNonEmptyString,
  threadId: ThreadId,
  port: DevLinkPort,
  path: Schema.String,
  createdAt: IsoDateTime,
  expiresAt: IsoDateTime,
});
export type DevLink = typeof DevLink.Type;

export const DevLinkCreateInput = Schema.Struct({
  threadId: ThreadId,
  port: DevLinkPort,
  /** Defaults to `/`, or to the current path of a link this thread already has for the port. */
  path: Schema.optionalKey(DevLinkPath),
});
export type DevLinkCreateInput = typeof DevLinkCreateInput.Type;

export const DevLinkRevokeInput = Schema.Struct({ id: TrimmedNonEmptyString });
export type DevLinkRevokeInput = typeof DevLinkRevokeInput.Type;

export const DevLinksSnapshot = Schema.Struct({
  /** False when this server has nothing to publish links with. Hide the feature then. */
  available: Schema.Boolean,
  /** Whether the public gateway is connected. False while there are no links. */
  online: Schema.Boolean,
  links: Schema.Array(DevLink),
});
export type DevLinksSnapshot = typeof DevLinksSnapshot.Type;

const DEV_LINK_ERROR_MESSAGES = {
  unavailable: "Public links are not available right now. Try again in a moment.",
  forbidden: "This account may not publish links.",
  disabled: "The preview tunnel is turned off on this Seszat server.",
  own_port: "This is the Seszat server's own port, which cannot be shared.",
  not_listening: "Nothing is listening on this port. Start the development server first.",
  limit: `There are already ${DEV_LINK_LIMIT} public links. Revoke one first.`,
} as const;

export class DevLinkError extends Schema.TaggedError<DevLinkError>()("DevLinkError", {
  reason: Schema.Literals([
    "unavailable",
    "forbidden",
    "disabled",
    "own_port",
    "not_listening",
    "limit",
  ]),
}) {
  override get message(): string {
    return DEV_LINK_ERROR_MESSAGES[this.reason];
  }
}
