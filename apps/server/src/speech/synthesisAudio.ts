// oxlint-disable effecttsgo/node-builtin-import -- lamejs loads from disk outside the bundle.
import * as NodeFSP from "node:fs/promises";
import * as NodeModule from "node:module";
import * as NodePath from "node:path";
import * as NodeURL from "node:url";

interface LamejsModule {
  readonly Mp3Encoder: new (
    channels: number,
    sampleRate: number,
    kbps: number,
  ) => {
    encodeBuffer(samples: Int16Array): Uint8Array;
    flush(): Uint8Array;
  };
}

// lamejs stays external, and single-executables cannot import disk packages. Its `require`
// entry is an IIFE that exports nothing, so import its ES module by path instead.
let lamejs: Promise<LamejsModule> | undefined;
const loadLamejs = () =>
  (lamejs ??= (async () => {
    const packagePath = NodeModule.findPackageJSON("@breezystack/lamejs", import.meta.url);
    if (!packagePath) throw new Error("The MP3 encoder package is unavailable.");
    const { module } = JSON.parse(await NodeFSP.readFile(packagePath, "utf8")) as {
      readonly module: string;
    };
    const entry = NodePath.join(NodePath.dirname(packagePath), module);
    return (await import(NodeURL.pathToFileURL(entry).href)) as LamejsModule;
  })());

export const MAX_SYNTHESIS_BYTES = 32 * 1024 * 1024;

/**
 * The lowest bitrate at which LAME keeps the input rate: lamejs's resampler turns speech into
 * near-silence. Self-contained so the synthesis worker can inline it with `toString()`.
 */
function mp3Kbps(sampleRate: number) {
  return sampleRate > 32000 ? 64 : 48;
}
const MP3_SAMPLE_RATES = [8000, 11025, 12000, 16000, 22050, 24000, 32000, 44100, 48000];
// About half a second at 44.1 kHz, which encodes in about 15 ms.
const ENCODE_SLICE_SAMPLES = 1152 * 20;

/**
 * Downmixes to mono 16-bit PCM, clipping out-of-range and non-finite samples.
 * Self-contained so the synthesis worker can inline it with `toString()`.
 */
function pcm16Mono(samples: Float32Array, channels: number) {
  const pcm = new Int16Array(Math.floor(samples.length / channels));
  for (let frame = 0; frame < pcm.length; frame++) {
    let sum = 0;
    for (let channel = 0; channel < channels; channel++)
      sum += samples[frame * channels + channel]!;
    const sample = Math.max(-1, Math.min(1, sum / channels || 0));
    pcm[frame] = sample < 0 ? sample * 0x8000 : sample * 0x7fff;
  }
  return pcm;
}

export function isEncodableFormat(rate: number, channels: number) {
  return MP3_SAMPLE_RATES.includes(rate) && (channels === 1 || channels === 2);
}

/**
 * Encodes little-endian 16-bit PCM to MP3 as it arrives, so audio plays before the provider
 * finishes. Network chunks can split a sample or frame; the remainder waits for the next one.
 */
export async function streamingMp3Encoder(rate: number, channels: number) {
  const { Mp3Encoder } = await loadLamejs();
  const encoder = new Mp3Encoder(1, rate, mp3Kbps(rate));
  const frame = channels * 2;
  let pending = new Uint8Array(0);
  return {
    /** The mono samples of whole frames received so far, and their MP3. */
    push: (bytes: Uint8Array) => {
      const joined = pending.length ? concat([pending, bytes]) : bytes;
      const whole = joined.length - (joined.length % frame);
      pending = joined.slice(whole);
      const pcm = monoPcm16(joined.subarray(0, whole), channels);
      const parts: Uint8Array[] = [];
      for (let start = 0; start < pcm.length; start += ENCODE_SLICE_SAMPLES)
        parts.push(encoder.encodeBuffer(pcm.subarray(start, start + ENCODE_SLICE_SAMPLES)));
      return { pcm, mp3: concat(parts) };
    },
    flush: () => concat([encoder.flush()]),
  };
}

/** Little-endian 16-bit PCM bytes as mono samples. */
function monoPcm16(pcm: Uint8Array, channels: number) {
  const view = new DataView(pcm.buffer, pcm.byteOffset, pcm.byteLength);
  const samples = new Float32Array(Math.floor(pcm.length / 2));
  for (let index = 0; index < samples.length; index++)
    samples[index] = view.getInt16(index * 2, true) / 0x8000;
  return pcm16Mono(samples, channels);
}

// lamejs returns Int8Array despite its types; copying into Uint8Array keeps byte values unsigned.
function concat(parts: readonly Uint8Array[]) {
  const bytes = new Uint8Array(parts.reduce((size, part) => size + part.length, 0));
  let offset = 0;
  for (const part of parts) {
    bytes.set(part, offset);
    offset += part.length;
  }
  return bytes;
}
