import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as TestConsole from "effect/testing/TestConsole";
import * as ServerConfig from "./config.ts";
import * as ServerLogger from "./serverLogger.ts";

// A failed WebSocket upgrade must not print its ticket, including inside a structured log.
it.effect("redacts request credentials from local error logs", () =>
  Effect.gen(function* () {
    const cause = Cause.die(
      new Error("RequestParseError (GET /ws?wsTicket=ticket-test&dpop=proof-test)"),
    );
    yield* Effect.logError(cause);
    yield* Effect.logError("Upgrade failed", { cause });
    const output = [...(yield* TestConsole.logLines), ...(yield* TestConsole.errorLines)]
      .map((line) => JSON.stringify(line))
      .join("\n");
    assert.include(output, "wsTicket=<redacted>&dpop=<redacted>");
    assert.notInclude(output, "ticket-test");
    assert.notInclude(output, "proof-test");
  }).pipe(
    Effect.provide(
      ServerLogger.layer.pipe(
        Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "seszat-logger-" })),
        Layer.provideMerge(TestConsole.layer),
        Layer.provide(NodeServices.layer),
      ),
    ),
  ),
);
