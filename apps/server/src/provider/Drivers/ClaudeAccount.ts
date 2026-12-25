import type { ClaudeSettings } from "@seszat/contracts";
import * as HostProcess from "@seszat/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

// Local identifiers for matching usage reports and synced skills. Authentication stays with Claude Code.
const decodeAccount = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Struct({
      oauthAccount: Schema.optional(
        Schema.Struct({
          organizationUuid: Schema.optional(Schema.String),
          accountUuid: Schema.optional(Schema.Unknown),
        }),
      ),
    }),
  ),
);

export const readClaudeAccountIds = Effect.fn("readClaudeAccountIds")(function* (
  config: Pick<ClaudeSettings, "homePath">,
  configDir: string,
  environment: NodeJS.ProcessEnv,
) {
  const path = yield* Path.Path;
  const fs = yield* FileSystem.FileSystem;
  const directory =
    config.homePath.trim() || environment.CLAUDE_CONFIG_DIR?.trim()
      ? configDir
      : yield* HostProcess.HomeDirectory;
  return yield* fs.readFileString(path.join(directory, ".claude.json")).pipe(
    Effect.flatMap(decodeAccount),
    Effect.map((config) => config.oauthAccount),
    Effect.orElseSucceed(() => undefined),
  );
});

export const hasSavedClaudeOAuthAccount = Effect.fn("hasSavedClaudeOAuthAccount")(function* (
  config: Pick<ClaudeSettings, "homePath">,
  configDir: string,
  environment: NodeJS.ProcessEnv,
) {
  return (yield* readClaudeAccountIds(config, configDir, environment)) !== undefined;
});
