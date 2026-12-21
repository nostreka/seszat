import { GuidanceForRoles, OrchestratorMcpFailure, TrimmedNonEmptyString } from "@seszat/contracts";
import * as Schema from "effect/Schema";
import { McpSchema, Tool, Toolkit } from "effect/ai";
import { McpProviderSessions } from "@seszat/provider-core/server/McpProviderSessions";

import * as ProjectionStore from "../../../orchestration-v2/ProjectionStore.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as ProviderInstanceRegistry from "../../../provider/ProviderInstanceRegistry.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";

const dependencies = [
  McpInvocationContext.McpInvocationContext,
  McpProviderSessions,
  ProjectionStore.ProjectionStoreV2,
  ProviderInstanceRegistry.ProviderInstanceRegistry,
  ThreadManagementService.ThreadManagementService,
];

export const ReadSkillTool = Tool.make("read_skill", {
  description:
    "Read the full Markdown instructions (SKILL.md) or a relative text file inside one of the skills listed in your Available Skills catalog for this turn.",
  parameters: Schema.Struct({
    skill: TrimmedNonEmptyString.check(Schema.isMaxLength(160)).annotate({
      description: "Exact skill name from the Available Skills catalog.",
    }),
    path: Schema.optional(
      TrimmedNonEmptyString.check(Schema.isMaxLength(512)).annotate({
        description:
          "Optional relative path inside the skill directory (for example, 'technical-design.md' or 'references/api.md'). Defaults to 'SKILL.md'.",
      }),
    ),
  }),
  success: Schema.Struct({
    skill: Schema.String,
    path: Schema.String,
    content: Schema.String,
  }),
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies,
})
  .annotate(Tool.Title, "Read a skill or skill reference file")
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, true)
  .annotate(Tool.OpenWorld, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients)
  .annotate(Tool.Meta, { "anthropic/alwaysLoad": true });

export const EditGuidanceTool = Tool.make("edit_guidance", {
  description:
    "List, save, update, remove, or propose edits to the thread owner's native Rules & Skills (Zasady i umiejętności). Repo-sourced entries are read-only here and must be edited through Git.",
  parameters: Schema.Struct({
    action: Schema.Literals(["list", "save", "remove"]).annotate({
      description: "'list' inspects current entries; 'save' adds or updates one; 'remove' deletes one.",
    }),
    kind: Schema.optional(
      Schema.Literals(["instruction", "skill"]).annotate({
        description: "Required for 'save' and 'remove': 'instruction' (standing rule) or 'skill' (on-demand procedure).",
      }),
    ),
    name: Schema.optional(
      TrimmedNonEmptyString.check(Schema.isMaxLength(160)).annotate({
        description: "Entry name (required for 'save' and 'remove').",
      }),
    ),
    purpose: Schema.optional(
      Schema.String.check(Schema.isMaxLength(320)).annotate({
        description: "Short description of when to use the skill (required when saving a skill).",
      }),
    ),
    instructions: Schema.optional(
      Schema.String.check(Schema.isMaxLength(64_000)).annotate({
        description: "Full rule text or skill Markdown body (required for 'save').",
      }),
    ),
    forRoles: Schema.optional(
      GuidanceForRoles.annotate({
        description:
          "Who receives the entry on 'save': 'tet' (only Tet), 'work' (only coding/work agents), 'all' (both), or per-role delivery such as {\"tet\":\"always\",\"work\":false} where each role is 'always', 'skill' (on demand) or false. Omit to keep the current setting; new rules default to 'all', new skills to 'work'. 'list' shows each entry's forRoles.",
      }),
    ),
    reason: Schema.optional(
      Schema.String.check(Schema.isMaxLength(500)).annotate({
        description: "Brief explanation of why this change is requested or proposed.",
      }),
    ),
  }),
  success: Schema.Json,
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies,
})
  .annotate(Tool.Title, "List or edit the owner's Rules & Skills")
  .annotate(Tool.Readonly, false)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, false)
  .annotate(Tool.OpenWorld, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

export const GuidanceToolkit = Toolkit.make(ReadSkillTool, EditGuidanceTool);
