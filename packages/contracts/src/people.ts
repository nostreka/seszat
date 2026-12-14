import * as Schema from "effect/Schema";

import { TrimmedNonEmptyString } from "./baseSchemas.ts";

/** A person this environment admits through a OIDC account. */
const EnvironmentPerson = Schema.Struct({
  subject: TrimmedNonEmptyString,
  /** The owner directory's name for them; null when the configuration names nobody. */
  name: Schema.NullOr(TrimmedNonEmptyString),
});

/**
 * Who the environment admits and who the caller is. Admission lets a person
 * in; `threadVisibleTo` decides which threads they then reach.
 */
export const EnvironmentPeople = Schema.Struct({
  /** Whom ownerless threads and local or paired sessions belong to; null without account login. */
  environmentOwnerSubject: Schema.NullOr(TrimmedNonEmptyString),
  /** The person this connection acts for; equals `environmentOwnerSubject` for the owner. */
  selfSubject: Schema.NullOr(TrimmedNonEmptyString),
  /** Everyone admitted, the environment owner included. */
  people: Schema.Array(EnvironmentPerson),
});
export type EnvironmentPeople = typeof EnvironmentPeople.Type;

/**
 * Whether `person` sees a thread. The environment owner (null) sees every
 * thread; anyone else sees their own and the ones shared with them.
 */
export function threadVisibleTo(
  thread: {
    readonly ownerSubject?: string | null | undefined;
    readonly sharedWith?: ReadonlyArray<string> | undefined;
  },
  person: string | null | undefined,
): boolean {
  return (
    person == null ||
    thread.ownerSubject === person ||
    (thread.sharedWith?.includes(person) ?? false)
  );
}

/**
 * Whether `person` drives a thread: sends it messages, stops it, changes or deletes it. A thread
 * runs as its owner, so only they do, and the environment owner (null) for any thread.
 */
export function threadDrivenBy(
  thread: { readonly ownerSubject?: string | null | undefined },
  person: string | null | undefined,
): boolean {
  return person == null || thread.ownerSubject === person;
}
