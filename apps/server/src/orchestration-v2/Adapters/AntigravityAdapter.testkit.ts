import type * as EffectAcpSchema from "@seszat/effect-acp/compat";
import * as EffectAcpErrors from "@seszat/effect-acp/errors";
import type * as AcpSessionRuntime from "@seszat/provider-acp/server/AcpSessionRuntime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";

import type { AntigravityAdapterRuntimeInput } from "./AntigravityAdapter.ts";

/** What one stubbed `agy acp` process was started with and asked to do. */
export interface FakeAgy {
  readonly input: AntigravityAdapterRuntimeInput;
  readonly append: string | undefined;
  /** Sessions this process opened with `session/new`. */
  readonly created: Array<string>;
  /** Sessions this process continued with `session/resume`. */
  readonly resumed: Array<string>;
  readonly prompts: Array<string>;
  /** Sends what agy would send once its turn has settled, such as a late reply that wakes it. */
  reply?: (sessionId: string, text: string) => Effect.Effect<void, unknown>;
  /** Sends the start of a reply that agy has not finished. */
  startReply?: (sessionId: string, text: string) => Effect.Effect<void, unknown>;
}

/**
 * A stand-in for `agy acp` that answers every prompt at once; `control.failNextStart` makes the
 * next process fail to start and `control.failNextPrompt` makes it refuse the next prompt. Each
 * process records the system prompt append it started with and the sessions it opened, so tests
 * can see when Seszat starts a fresh session and when it resumes one.
 */
export function makeFakeAgy(options: { readonly appendsSystemPrompt: boolean }) {
  const initializeResult = {
    protocolVersion: 1,
    agentInfo: { name: "agy", version: "1.5.28" },
    agentCapabilities: {
      sessionCapabilities: { resume: {} },
      ...(options.appendsSystemPrompt
        ? { _meta: { antigravity: { systemPrompt: { append: true } } } }
        : {}),
    },
    authMethods: [],
  } as unknown as EffectAcpSchema.InitializeResponse;
  const started = (sessionId: string): AcpSessionRuntime.AcpSessionRuntimeStartResult => ({
    sessionId,
    initializeResult,
    sessionSetupResult: { sessionId } as never,
    modelConfigId: undefined,
  });
  const agys: Array<FakeAgy> = [];
  const control: {
    failNextStart: boolean;
    failNextPrompt: boolean;
    /** Prompts sent while this is set stay open until it completes. */
    holdPrompts?: Deferred.Deferred<void>;
  } = { failNextStart: false, failNextPrompt: false };
  let sessions = 0;
  const makeRuntime = (input: AntigravityAdapterRuntimeInput) =>
    Effect.sync(() => {
      const agy: FakeAgy = {
        input,
        append: input.sessionSystemPromptAppend,
        created: [],
        resumed: [],
        prompts: [],
      };
      agys.push(agy);
      const failsToStart = control.failNextStart;
      control.failNextStart = false;
      const create = () => {
        const sessionId = `agy-session-${++sessions}`;
        agy.created.push(sessionId);
        return started(sessionId);
      };
      const resume = (sessionId: string) => {
        agy.resumed.push(sessionId);
        return started(sessionId);
      };
      const ignore = () => Effect.void;
      return {
        handleRequestPermission: ignore,
        handleElicitation: ignore,
        handleMcpConnect: ignore,
        handleMcpMessage: ignore,
        handleMcpDisconnect: ignore,
        handleMcpNotification: ignore,
        handleReadTextFile: ignore,
        handleWriteTextFile: ignore,
        handleCreateTerminal: ignore,
        handleTerminalOutput: ignore,
        handleTerminalWaitForExit: ignore,
        handleTerminalKill: ignore,
        handleTerminalRelease: ignore,
        handleSessionUpdate: (
          handler: (
            notification: EffectAcpSchema.SessionNotification,
          ) => Effect.Effect<void, unknown>,
        ) =>
          Effect.sync(() => {
            const send = (sessionId: string, update: object) =>
              handler({ sessionId, update } as EffectAcpSchema.SessionNotification);
            agy.startReply = (sessionId, text) =>
              send(sessionId, {
                sessionUpdate: "agent_message_chunk",
                content: { type: "text", text },
              });
            // agy closes every reply with a usage_update.
            agy.reply = (sessionId, text) =>
              agy.startReply!(sessionId, text).pipe(
                Effect.andThen(
                  send(sessionId, { sessionUpdate: "usage_update", used: 1_000, size: 1_000_000 }),
                ),
              );
          }),
        handleElicitationComplete: ignore,
        handleUnknownExtRequest: ignore,
        handleUnknownExtNotification: ignore,
        handleExtRequest: ignore,
        handleExtNotification: ignore,
        initialize: () => Effect.succeed(initializeResult),
        start: () =>
          failsToStart
            ? Effect.fail(EffectAcpErrors.AcpRequestError.invalidParams("agy failed to start"))
            : Effect.sync(() =>
                input.resumeSessionId === undefined ? create() : resume(input.resumeSessionId),
              ),
        getEvents: () => Stream.empty,
        drainEvents: Effect.void,
        getModeState: Effect.succeed(undefined),
        getConfigOptions: Effect.succeed([]),
        configOptionChanges: Stream.make([]),
        newSession: () => Effect.sync(create),
        loadSession: (sessionId: string) => Effect.sync(() => resume(sessionId)),
        resumeSession: (sessionId: string) => Effect.sync(() => resume(sessionId)),
        forkSession: () => Effect.die("unused"),
        listSessions: () => Effect.succeed({ sessions: [] }),
        closeSession: () => Effect.succeed({}),
        deleteSession: () => Effect.succeed({}),
        listProviders: Effect.succeed({ providers: [] }),
        setProvider: () => Effect.succeed({}),
        disableProvider: () => Effect.succeed({}),
        logout: Effect.succeed({}),
        prompt: (
          payload: { readonly prompt: ReadonlyArray<EffectAcpSchema.ContentBlock> },
          promptOptions?: { readonly dispatched?: Deferred.Deferred<void> },
        ) =>
          Effect.gen(function* () {
            if (control.failNextPrompt) {
              control.failNextPrompt = false;
              return yield* EffectAcpErrors.AcpRequestError.internalError("Model quota exhausted");
            }
            agy.prompts.push(
              payload.prompt.map((block) => (block.type === "text" ? block.text : "")).join("\n"),
            );
            if (promptOptions?.dispatched) {
              yield* Deferred.succeed(promptOptions.dispatched, undefined);
            }
            if (control.holdPrompts !== undefined) yield* Deferred.await(control.holdPrompts);
            return { stopReason: "end_turn" as const };
          }),
        cancel: Effect.void,
        setMode: () => Effect.succeed({}),
        setSessionModel: () => Effect.succeed({}),
        setConfigOption: () => Effect.succeed({ configOptions: [] }),
        setModel: () => Effect.void,
        request: () => Effect.succeed({}),
        notify: () => Effect.void,
      } as unknown as AcpSessionRuntime.AcpSessionRuntime["Service"];
    });
  return { agys, control, makeRuntime };
}
