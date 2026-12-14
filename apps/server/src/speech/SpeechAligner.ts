import type { SpeechSynthesisWord } from "@seszat/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

export type SpeechSpan = {
  readonly text?: string;
  readonly start: number;
  readonly end: number;
};

/** Mono 16-bit PCM at `rate`, starting `startSeconds` into the reply's MP3, speaking `span`. */
export type AlignmentAudio = {
  readonly pcm: Int16Array;
  readonly rate: number;
  readonly startSeconds: number;
  readonly span: SpeechSpan;
};

/** Times one reply's words from its audio, a stretch of text at a time as the audio arrives. */
export type AlignmentSession = {
  readonly push: (audio: AlignmentAudio) => Effect.Effect<ReadonlyArray<SpeechSynthesisWord>>;
  readonly finish: Effect.Effect<ReadonlyArray<SpeechSynthesisWord>>;
};

/**
 * The standalone build has no local alignment model. Callers use
 * provider-supplied character timings or audio duration.
 */
export class SpeechAligner extends Context.Service<
  SpeechAligner,
  {
    readonly session: (
      text: string,
      language: string,
    ) => Effect.Effect<AlignmentSession | undefined>;
  }
>()("@seszat/server/speech/SpeechAligner") {}

export const layer = Layer.succeed(
  SpeechAligner,
  SpeechAligner.of({
    session: Effect.fn("SpeechAligner.session")(() => Effect.undefined),
  }),
);
