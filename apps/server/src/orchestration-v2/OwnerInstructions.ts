import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as NodeOS from "node:os";

import * as OidcAuth from "../auth/OidcAuth.ts";

export class OwnerInstructionsReadError extends Schema.TaggedError<OwnerInstructionsReadError>()(
  "OwnerInstructionsReadError",
  {
    path: Schema.String,
    cause: Schema.Defect(),
  },
) {
  override get message(): string {
    return `Cannot read the thread owner's instructions from ${this.path}. Check that the local instruction profile file exists and is readable.`;
  }
}

/**
 * The personal instructions of whoever owns a thread, which every session of it
 * starts with. OIDC configuration names each person's local profile under
 * `~/.agents/people/<profile>.md`.
 */
export class OwnerInstructions extends Context.Service<
  OwnerInstructions,
  {
    /**
     * The owner's instructions, the environment owner's for an ownerless thread.
     * Undefined when admission names no profile for them.
     */
    readonly forOwner: (
      ownerSubject: string | null | undefined,
    ) => Effect.Effect<string | undefined, OwnerInstructionsReadError>;
  }
>()("@seszat/server/orchestration-v2/OwnerInstructions") {}

const make = Effect.fn("OwnerInstructions.make")(function* (
  env: Readonly<Record<string, string | undefined>> = process.env,
) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  // Read once, like account login itself: admission changes apply on the next launch.
  const people = yield* OidcAuth.loadPeople(env);
  const directory = path.join(NodeOS.homedir(), ".agents", "people");

  const forOwner: OwnerInstructions["Service"]["forOwner"] = Effect.fn(
    "OwnerInstructions.forOwner",
  )(function* (ownerSubject) {
    if (people === null) return undefined;
    const profile = people.profiles[ownerSubject ?? people.environmentOwnerSubject];
    if (profile === undefined) return undefined;
    const file = path.join(directory, `${profile}.md`);
    const text = yield* fs
      .readFileString(file)
      .pipe(Effect.mapError((cause) => new OwnerInstructionsReadError({ path: file, cause })));
    return text.trim() || undefined;
  });

  return OwnerInstructions.of({ forOwner });
});

export const layer = Layer.effect(OwnerInstructions, make());
