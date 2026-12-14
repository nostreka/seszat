/**
 * The SDK selects its home from process-wide CLAUDE_CONFIG_DIR, so each call
 * runs in a child to avoid redirecting providers spawned by concurrent work.
 * Only session ids and timestamps cross the pipe; transcripts stay on disk.
 * @module provider/NativeHistory/ClaudeHistoryAdapter
 */
import { ProviderDriverKind } from "@seszat/contracts";
import * as NodeOS from "node:os";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import { ChildProcess, ChildProcessSpawner } from "effect/process";

import { expandHomePath } from "@seszat/provider-core/server/pathExpansion";
import { collectUint8StreamText } from "@seszat/provider-core/server/collectStreamText";
import { NativeHistoryAdapterError, type NativeHistoryAdapter } from "./NativeHistoryAdapter.ts";

/**
 * Runs in the child. Reads one command from `SESZAT_CLAUDE_HISTORY_COMMAND`, imports
 * the SDK from the URL the parent resolved, and prints one JSON line. Listing
 * projects each session down to an id and a timestamp before printing so a large
 * history never crosses the pipe as transcripts.
 */
const WORKER_SOURCE = `
const sdkUrl = process.env.SESZAT_CLAUDE_HISTORY_SDK;
const command = JSON.parse(process.env.SESZAT_CLAUDE_HISTORY_COMMAND);
const sdk = await import(sdkUrl);
if (command.op === "list") {
  const sessions = await sdk.listSessions({ includeWorktrees: true });
  const reduced = sessions.map((session) => ({
    sessionId: session.sessionId,
    lastModified: session.lastModified,
  }));
  process.stdout.write(JSON.stringify({ ok: true, sessions: reduced }));
} else {
  try {
    await sdk.deleteSession(command.sessionId);
    process.stdout.write(JSON.stringify({ ok: true }));
  } catch (cause) {
    const text = String(cause && cause.message ? cause.message : cause);
    // An absent session is the state this asked for; a retried purge converges.
    const absent = text.includes("ENOENT") || /not\\s+found/i.test(text);
    process.stdout.write(JSON.stringify(absent ? { ok: true } : { ok: false, error: text }));
  }
}
`;

const WorkerResult = Schema.Struct({
  ok: Schema.Boolean,
  sessions: Schema.optional(
    Schema.Array(Schema.Struct({ sessionId: Schema.String, lastModified: Schema.Number })),
  ),
  error: Schema.optional(Schema.String),
});

const decodeWorkerResult = Schema.decodeUnknownEffect(Schema.fromJsonString(WorkerResult));
const encodeCommand = Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown));

/** The child prints exactly one JSON object; anything else is a broken run. */
const parseWorkerResult = (
  output: string,
): Effect.Effect<typeof WorkerResult.Type, NativeHistoryWorkerError> =>
  decodeWorkerResult(output).pipe(
    Effect.mapError(
      (cause) =>
        new NativeHistoryWorkerError({
          reason: `the claude history worker printed no usable result: ${describe(cause)}`,
          cause,
        }),
    ),
  );

/** Bounds a maintenance call so a wedged child cannot stall the sweep. */
const WORKER_TIMEOUT = "60 seconds";

const describe = (cause: unknown): string =>
  cause instanceof globalThis.Error ? cause.message : String(cause);

/** Failure of the child that runs the SDK, kept tagged so it stays typed. */
class NativeHistoryWorkerError extends Schema.TaggedError<NativeHistoryWorkerError>()(
  "provider/NativeHistory/NativeHistoryWorkerError",
  {
    reason: Schema.String,
    cause: Schema.optional(Schema.Defect()),
  },
) {}

export const makeClaudeHistoryAdapter = Effect.gen(function* () {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;

  const runWorker = Effect.fn("ClaudeHistoryAdapter.runWorker")(
    function* (homePath: string, command: Record<string, unknown>) {
      const sdkUrl = yield* Effect.try({
        try: () => import.meta.resolve("@anthropic-ai/claude-agent-sdk"),
        catch: (cause) =>
          new NativeHistoryWorkerError({
            reason: `the installed Claude history SDK could not be resolved: ${describe(cause)}`,
            cause,
          }),
      });
      const encoded = yield* encodeCommand(command);
      const child = yield* spawner.spawn(
        ChildProcess.make(process.execPath, ["--input-type=module", "-e", WORKER_SOURCE], {
          env: {
            CLAUDE_CONFIG_DIR: expandHomePath(homePath, NodeOS.homedir()),
            SESZAT_CLAUDE_HISTORY_SDK: sdkUrl,
            SESZAT_CLAUDE_HISTORY_COMMAND: encoded,
          },
          extendEnv: true,
        }),
      );
      const collected = yield* collectUint8StreamText({ stream: child.stdout });
      const parsed = yield* parseWorkerResult(collected.text);
      if (!parsed.ok) {
        return yield* new NativeHistoryWorkerError({
          reason: parsed.error ?? "the claude history worker reported a failure",
        });
      }
      return parsed;
    },
    Effect.scoped,
    Effect.timeout(WORKER_TIMEOUT),
  );

  const adapter: NativeHistoryAdapter = {
    provider: ProviderDriverKind.make("claudeAgent"),
    // Each Claude session is one self-contained transcript file, and
    // `deleteSession` removes exactly that file, so deleting one cannot take
    // another with it. Just as well: `listSessions` reports no parent link.
    ancestry: "independent",
    // History is JSONL on disk, so there is no database for a caller to vacuum.
    databasePaths: () => Effect.succeed([]),

    listSessions: (instance) =>
      runWorker(instance.homePath, { op: "list" }).pipe(
        Effect.map((result) => result.sessions ?? []),
        Effect.mapError(
          (cause) =>
            new NativeHistoryAdapterError({
              operation: "list",
              instanceId: instance.instanceId,
              reason: `claude sessions could not be listed in ${instance.homePath}: ${describe(cause)}`,
              cause,
            }),
        ),
      ),

    deleteSession: (instance, sessionId) =>
      runWorker(instance.homePath, { op: "delete", sessionId }).pipe(
        Effect.asVoid,
        Effect.mapError(
          (cause) =>
            new NativeHistoryAdapterError({
              operation: "delete",
              instanceId: instance.instanceId,
              sessionId,
              reason: `claude session ${sessionId} was not deleted: ${describe(cause)}`,
              cause,
            }),
        ),
      ),
  };

  return adapter;
});
