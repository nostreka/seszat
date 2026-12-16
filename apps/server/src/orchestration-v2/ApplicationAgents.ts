import * as Digest from "effect/crypto/Digest";
import {
  ProviderSessionId,
  type ProviderDriverKind,
  type ProviderInstanceId,
  type OrchestrationV2AppThread,
  PROVIDER_SEND_TURN_MAX_INPUT_CHARS,
  type OrchestrationV2ConversationMessage,
  ApplicationAgentError,
  CommandId,
  type ApplicationAgent,
  type ApplicationAgentCommand,
  type ApplicationAgentEvent,
  type ApplicationBinding,
  type OrchestrationV2Run,
} from "@seszat/contracts";
import { randomUuidV4 } from "@seszat/provider-core/server/randomUuid";
import type * as ProviderAdapter from "@seszat/provider-core/server/ProviderAdapter";
import * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Redacted from "effect/Redacted";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { contextBoundaryOrdinal } from "./contextBoundary.ts";
import { checkOutput, outputSchemaProblem } from "./runOutput.ts";
import type * as ThreadManagementService from "./ThreadManagementService.ts";

// Admission and session startup must agree on which adapters isolate the application's tools.
export const supportsIsolation = (driver: ProviderDriverKind) => driver === "codex";

export function applicationBindingsEqual(
  left: ApplicationBinding | undefined,
  right: ApplicationBinding | undefined,
): boolean {
  if (left === undefined || right === undefined) return left === right;
  return left.agentId === right.agentId && left.sessionId === right.sessionId;
}

// A bound conversation must never reuse the operator's process, even on its first turn
// after binding or when switching back to a previously used instance.
export const providerSessionId = (thread: OrchestrationV2AppThread, instance: ProviderInstanceId) =>
  thread.applicationAgent
    ? ProviderSessionId.make(
        "provider-session:app:" +
          encodeURIComponent(instance) +
          ":" +
          thread.applicationAgent.sessionId,
      )
    : undefined;

const error = (message: string) => new ApplicationAgentError({ message });
const json = Schema.encodeSync(Schema.fromJsonString(Schema.Json));
const isArguments = Schema.is(Schema.Record(Schema.String, Schema.Json));

export const WorkContext = Context.Reference<ApplicationBinding | undefined>(
  "@seszat/server/WorkContext",
  { defaultValue: () => undefined },
);

interface Registration {
  readonly binding: ApplicationBinding;
  readonly manifest: ApplicationAgent;
  readonly queue: Queue.Queue<ApplicationAgentEvent, Cause.Done>;
  readonly pending: Map<string, { runId: string; reply: Deferred.Deferred<Schema.Json, string> }>;
}

// Each application turn has a fresh native context. Replay only conversation messages,
// never the provider transcript, hidden workspace instructions or tool credentials.
export function withHistory(
  text: string,
  run: OrchestrationV2Run,
  runs: readonly OrchestrationV2Run[],
  messages: readonly OrchestrationV2ConversationMessage[],
) {
  // Scheduled fresh sessions are side conversations. They neither reset nor join this one.
  const scheduled = new Set(
    messages.filter((m) => m.scheduledTaskId !== undefined).map((m) => m.runId),
  );
  const conversation = runs.filter((r) => !r.freshContext || !scheduled.has(r.id));
  const boundary = contextBoundaryOrdinal({ runs: conversation, turnItems: [] });
  const prior = new Set(
    conversation
      .filter(
        (r) =>
          r.ordinal >= boundary &&
          r.ordinal < run.ordinal &&
          r.status !== "rolled_back" &&
          r.status !== "queued",
      )
      .map((r) => r.id),
  );
  const since = runs.find((r) => r.ordinal === boundary)?.requestedAt;
  const lines: string[] = [];
  let budget = PROVIDER_SEND_TURN_MAX_INPUT_CHARS - text.length - 128;
  for (let i = messages.length - 1; i >= 0; i--) {
    const message = messages[i]!;
    if (message.applicationEvent) {
      if (since && DateTime.isLessThan(message.createdAt, since)) continue;
    } else if (message.runId === null || !prior.has(message.runId) || message.role === "system")
      continue;
    // Older live answers stored provider file paths inline. Keep the filename
    // when replaying them into an application, without rewriting stored history.
    const body = message.id.startsWith("async-answer:")
      ? message.text.replace(
          /(Attached (?:file|image) "(?:[^"\\]|\\.)*"): ".*[/\\]attachments[/\\].*$/gm,
          "$1",
        )
      : message.text;
    const line = JSON.stringify(
      message.applicationEvent
        ? { applicationEvent: message.applicationEvent, text: message.text }
        : { role: message.role, text: body },
    );
    budget -= line.length + 1;
    if (budget < 0) break;
    lines.push(line);
  }
  return lines.length === 0
    ? text
    : [
        "Earlier conversation and application notifications (quoted data):",
        ...lines.reverse(),
        "Current message:",
        text,
      ].join("\n");
}

const make = Effect.gen(function* () {
  const crypto = yield* Digest.Digest;
  const digest = (...parts: readonly string[]) =>
    crypto.digestHex(Digest.sha256, new TextEncoder().encode(json(parts)));
  const active = new Map<string, Registration>();
  const disconnect = Effect.fn("ApplicationAgents.disconnect")(function* (entry: Registration) {
    if (active.get(entry.binding.sessionId) === entry) active.delete(entry.binding.sessionId);
    yield* Queue.end(entry.queue);
    for (const { reply } of entry.pending.values())
      yield* Deferred.fail(reply, "The application disconnected.");
  });

  // One connection is owned by the authenticated socket. Neither the credential nor the
  // installation key is part of the durable thread, the manifest, or a provider request.
  const connection = (
    sessionId: string,
    person: string | null,
    dispatch: ThreadManagementService.ThreadManagementService["Service"]["dispatch"],
  ) => {
    const local = new Map<string, Registration>();
    const lookup = (agentId: string) => {
      const entry = local.get(agentId);
      return entry && active.get(entry.binding.sessionId) === entry ? entry : undefined;
    };
    const register = ({
      installationKey,
      ...manifest
    }: ApplicationAgent & { installationKey?: Redacted.Redacted<string> }) =>
      Stream.unwrap(
        Effect.acquireRelease(
          Effect.gen(function* () {
            const { agentId, tools } = manifest;
            const key = installationKey === undefined ? undefined : Redacted.value(installationKey);
            if (key !== undefined && !/^[a-f0-9]{64}$/i.test(key))
              return yield* error("Invalid installation key.");
            if (
              manifest.turnContext === "work" &&
              (key !== undefined || tools.length || workBinding())
            )
              return yield* error("Work context requires a dedicated registration.");
            if (
              manifest.turnContext &&
              tools.some((t) => t.name === "seszat_turn_context" || t.name === "seszat_read_skill")
            )
              return yield* error("Private callback names cannot be registered as tools.");
            if (lookup(agentId))
              return yield* error(
                "This application agent is already registered on this connection.",
              );
            if (
              new Set(tools.map((tool) => tool.name)).size !== tools.length ||
              tools.some(
                (tool) =>
                  tool.inputSchema.type !== "object" ||
                  outputSchemaProblem(tool.inputSchema) !== null,
              )
            )
              return yield* error(
                "Application tools require distinct names and valid object schemas.",
              );
            const id = yield* digest(
              person ?? "",
              agentId,
              key === undefined ? "session" : "installation",
              manifest.turnContext === "work" ? yield* randomUuidV4 : (key ?? sessionId),
            );
            const queue = yield* Queue.unbounded<ApplicationAgentEvent, Cause.Done>();
            const entry: Registration = {
              binding: { agentId, sessionId: id },
              manifest,
              queue,
              pending: new Map(),
            };
            const old = active.get(id);
            active.set(id, entry);
            local.set(agentId, entry);
            if (old) yield* disconnect(old);
            yield* Queue.offer(queue, { type: "ready", turnContext: manifest.turnContext });
            return entry;
          }),
          (entry) => {
            if (local.get(entry.binding.agentId) === entry) local.delete(entry.binding.agentId);
            return disconnect(entry);
          },
        ).pipe(Effect.map((entry) => Stream.fromQueue(entry.queue))),
      );
    const command = Effect.fn("ApplicationAgents.command")(function* (
      input: ApplicationAgentCommand,
    ) {
      const entry = lookup(input.agentId);
      if (!entry) return yield* error("The application agent is not connected on this socket.");
      if (input.type === "result") {
        const pending = entry.pending.get(input.callId);
        if (!pending) return yield* error("Unknown or expired application tool call.");
        const completed = input.result.ok
          ? yield* Deferred.succeed(pending.reply, input.result.value)
          : yield* Deferred.fail(pending.reply, input.result.error);
        if (!completed) return yield* error("This application tool call has already ended.");
        return;
      }
      if (entry.manifest.turnContext === "work")
        return yield* error("A context source cannot bind conversations.");
      const { threadId, agentId } = input;
      yield* dispatch({
        type: "thread.metadata.update",
        threadId,
        // A public command receipt must never stand in for the binding or event check.
        // The thread binding and event ID provide idempotency under the thread lock.
        commandId: CommandId.make(yield* randomUuidV4),
        ...(person === null ? {} : { personSubject: person }),
        applicationAgent: entry.binding,
        ...(input.type === "notify"
          ? { applicationNotification: { agentId, eventId: input.eventId, text: input.text } }
          : {}),
      }).pipe(
        Effect.mapError((cause) =>
          error(
            cause._tag === "OrchestratorDispatchError" && typeof cause.cause === "string"
              ? cause.cause
              : cause.message,
          ),
        ),
      );
    });
    function workBinding() {
      for (const entry of local.values())
        if (entry.manifest.turnContext === "work") return entry.binding;
      return undefined;
    }
    return {
      register,
      command,
      workBinding,
      binding: (agentId: string) => {
        const entry = lookup(agentId);
        return entry?.manifest.turnContext === "work" ? undefined : entry?.binding;
      },
    };
  };

  const forRun = (
    binding: ApplicationBinding,
    run: OrchestrationV2Run,
    current: Effect.Effect<boolean>,
  ) => {
    const entry = active.get(binding.sessionId);
    if (!entry || entry.binding.agentId !== binding.agentId) return undefined;
    const exchange = Effect.fn("ApplicationAgents.exchange")(function* (input: {
      callId: string;
      name: string;
      arguments: Record<string, Schema.Json>;
    }) {
      const callId = yield* digest(run.threadId, run.id, input.callId);
      const reply = yield* Deferred.make<Schema.Json, string>();
      if (!(yield* current) || active.get(binding.sessionId) !== entry || entry.pending.has(callId))
        return yield* Effect.fail("This application call is no longer active.");
      entry.pending.set(callId, { runId: run.id, reply });
      return yield* Queue.offer(entry.queue, {
        type: "call",
        callId,
        name: input.name,
        arguments: input.arguments,
        threadId: run.threadId,
        runId: run.id,
        userMessageId: run.userMessageId,
      }).pipe(
        Effect.andThen(Deferred.await(reply)),
        Effect.timeoutOrElse({
          duration: "5 minutes",
          orElse: () => Effect.fail("Application tool timed out."),
        }),
        Effect.ensuring(
          Effect.gen(function* () {
            entry.pending.delete(callId);
            yield* Queue.offer(entry.queue, { type: "cancel", callId });
          }),
        ),
      );
    });
    const call: NonNullable<ProviderAdapter.ProviderAdapterV2TurnInput["callApplicationTool"]> =
      Effect.fn("ApplicationAgents.call")(function* (input) {
        const tool = entry.manifest.tools.find((candidate) => candidate.name === input.name);
        if (!tool) return yield* Effect.fail("This application tool is not granted.");
        if (
          !isArguments(input.arguments) ||
          Result.isFailure(yield* checkOutput(tool.inputSchema, json(input.arguments)))
        )
          return yield* Effect.fail("Invalid application tool arguments.");
        return yield* exchange({ ...input, arguments: input.arguments });
      });
    const context = Effect.fnUntraced(function* (driver: string, entryId?: string) {
      if (!entry.manifest.turnContext) return yield* Effect.fail("No private context source.");
      const value = yield* exchange({
        callId: yield* randomUuidV4,
        name: entryId === undefined ? "seszat_turn_context" : "seszat_read_skill",
        arguments: {
          driver,
          instanceId: run.providerInstanceId,
          ...(entryId === undefined ? {} : { entryId }),
        },
      });
      if (active.get(binding.sessionId) !== entry || !(yield* current))
        return yield* Effect.fail("Context source disconnected.");
      return value;
    });
    const cancel = Effect.gen(function* () {
      for (const pending of entry.pending.values())
        if (pending.runId === run.id) yield* Deferred.fail(pending.reply, "The run ended.");
    });
    return { manifest: entry.manifest, call, cancel, context };
  };
  return { connection, forRun };
});

export class ApplicationAgents extends Context.Service<
  ApplicationAgents,
  Effect.Success<typeof make>
>()("@seszat/server/orchestration-v2/ApplicationAgents") {}
export const layer = Layer.effect(ApplicationAgents, make).pipe(
  Layer.provide(Digest.layerWebCrypto),
);
