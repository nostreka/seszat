import type {
  GuestShareView,
  GuestThreadModel,
  OrchestrationV2AppThread,
  ServerProvider,
} from "@seszat/contracts";
import * as Option from "effect/Option";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";

const decodeJson = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Unknown));

/** The thread's model as the owner's composer labels it, from the configured providers. */
export function guestThreadModel(
  selection: OrchestrationV2AppThread["modelSelection"],
  providers: ReadonlyArray<Pick<ServerProvider, "instanceId" | "driver" | "models">>,
): GuestThreadModel {
  const provider = providers.find((candidate) => candidate.instanceId === selection.instanceId);
  const model = provider?.models.find((candidate) => candidate.slug === selection.model);
  return {
    driver: provider?.driver ?? null,
    name: model?.name ?? selection.model,
    ...(model?.shortName === undefined ? {} : { shortName: model.shortName }),
    ...(model?.subProvider === undefined ? {} : { subProvider: model.subProvider }),
  };
}

/** The share as its guest sees it, or null before the guest has joined. */
export function guestShareView(
  thread: OrchestrationV2AppThread,
  model: GuestThreadModel,
): GuestShareView | null {
  const share = thread.guestShare;
  if (!share || share.guestName === null) return null;
  return {
    shareId: share.id,
    title: thread.title,
    guestName: share.guestName,
    expiresAt: share.expiresAt,
    messages: share.messages,
    model,
  };
}

/**
 * A copy without any `fileRef`, whose ids name the owner's Space and project. References sit on
 * messages, answers and tool results, some of which providers keep as JSON text, so this walks all
 * plain data and such text. Untouched parts stay the same objects.
 */
export function withoutFileRefs<T>(value: T): T {
  if (typeof value === "string") {
    if (!value.includes("fileRef")) return value;
    const parsed = Option.getOrUndefined(decodeJson(value));
    const kept = withoutFileRefs(parsed);
    return kept === parsed ? value : (JSON.stringify(kept) as T);
  }
  if (Array.isArray(value)) {
    const items = value.map(withoutFileRefs);
    return items.some((item, index) => item !== value[index]) ? (items as T) : value;
  }
  if (!Predicate.isObject(value) || Object.getPrototypeOf(value) !== Object.prototype) return value;
  const entries = Object.entries(value);
  const kept = entries
    .filter(([key]) => key !== "fileRef")
    .map(([key, entry]) => [key, withoutFileRefs(entry)] as const);
  return kept.length < entries.length ||
    kept.some(([key, entry]) => entry !== (value as Record<string, unknown>)[key])
    ? (Object.fromEntries(kept) as T)
    : value;
}
