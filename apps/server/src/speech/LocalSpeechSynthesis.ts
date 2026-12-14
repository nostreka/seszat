import {
  EMPTY_SPEECH_SYNTHESIS_CATALOG,
  SpeechSynthesisError,
  type SpeechSynthesisCatalog,
  type SpeechSynthesisModelInstall,
  type SpeechSynthesisRequest,
} from "@seszat/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import type { SpeechSynthesisPart } from "./CloudSpeech.ts";

export class LocalSynthesisUnknownModel extends Schema.TaggedError<LocalSynthesisUnknownModel>()(
  "LocalSynthesisUnknownModel",
  { modelId: Schema.String },
) {}

export class LocalSynthesisModelNotFound extends Schema.TaggedError<LocalSynthesisModelNotFound>()(
  "LocalSynthesisModelNotFound",
  { path: Schema.String },
) {}

export class LocalSynthesisBusy extends Schema.TaggedError<LocalSynthesisBusy>()(
  "LocalSynthesisBusy",
  { modelId: Schema.String },
) {}

export class LocalSynthesisUnsupportedPlatform extends Schema.TaggedError<LocalSynthesisUnsupportedPlatform>()(
  "LocalSynthesisUnsupportedPlatform",
  {},
) {}

export class LocalSynthesisInstallFailed extends Schema.TaggedError<LocalSynthesisInstallFailed>()(
  "LocalSynthesisInstallFailed",
  { cause: Schema.Defect() },
) {}

export type LocalSynthesisInstallError =
  | LocalSynthesisUnknownModel
  | LocalSynthesisModelNotFound
  | LocalSynthesisBusy
  | LocalSynthesisUnsupportedPlatform
  | LocalSynthesisInstallFailed;

const UNAVAILABLE_CATALOG: SpeechSynthesisCatalog = {
  ...EMPTY_SPEECH_SYNTHESIS_CATALOG,
  wordTimings: "estimated",
};

/**
 * Local speech synthesis is unavailable in the standalone Seszat distribution without a
 * local synthesis runtime; provider-backed read-aloud works
 * through `CloudSpeech`.
 */
export class LocalSpeechSynthesis extends Context.Service<
  LocalSpeechSynthesis,
  {
    readonly catalog: Effect.Effect<SpeechSynthesisCatalog>;
    readonly wordTiming: Effect.Effect<SpeechSynthesisModelInstall | undefined>;
    readonly prepare: (modelId: string) => Effect.Effect<void>;
    readonly download: (
      modelId: string,
    ) => Effect.Effect<SpeechSynthesisCatalog, LocalSynthesisInstallError>;
    readonly cancel: (modelId: string) => Effect.Effect<SpeechSynthesisCatalog>;
    readonly link: (
      directory: string,
    ) => Effect.Effect<SpeechSynthesisCatalog, LocalSynthesisInstallError>;
    readonly remove: (
      modelId: string,
    ) => Effect.Effect<SpeechSynthesisCatalog, LocalSynthesisInstallError>;
    readonly stream: (
      request: SpeechSynthesisRequest,
    ) => Stream.Stream<SpeechSynthesisPart, SpeechSynthesisError>;
  }
>()("@seszat/server/speech/LocalSpeechSynthesis") {}

export const layer = Layer.succeed(
  LocalSpeechSynthesis,
  LocalSpeechSynthesis.of({
    catalog: Effect.succeed(UNAVAILABLE_CATALOG),
    wordTiming: Effect.undefined,
    prepare: Effect.fn("LocalSpeechSynthesis.prepare")(() => Effect.void),
    download: Effect.fn("LocalSpeechSynthesis.download")(() =>
      Effect.fail(new LocalSynthesisUnsupportedPlatform()),
    ),
    cancel: Effect.fn("LocalSpeechSynthesis.cancel")(() => Effect.succeed(UNAVAILABLE_CATALOG)),
    link: Effect.fn("LocalSpeechSynthesis.link")(() =>
      Effect.fail(new LocalSynthesisUnsupportedPlatform()),
    ),
    remove: Effect.fn("LocalSpeechSynthesis.remove")(() =>
      Effect.fail(new LocalSynthesisUnsupportedPlatform()),
    ),
    stream: () =>
      Stream.fail(new SpeechSynthesisError({ provider: "local", reason: "unavailable" })),
  }),
);
