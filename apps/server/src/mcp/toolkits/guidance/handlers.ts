import { editGuidanceForCaller, readSkillForCaller } from "../../GuidanceResource.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { GuidanceToolkit } from "./tools.ts";

const handlers = {
  read_skill: McpToolAccess.readsAsCaller((input) => readSkillForCaller(input)),
  edit_guidance: McpToolAccess.actsAsCaller((input) => editGuidanceForCaller(input)),
} satisfies McpToolAccess.Handlers<typeof GuidanceToolkit.tools>;

export const layer = McpToolAccess.toLayer(GuidanceToolkit, handlers);
