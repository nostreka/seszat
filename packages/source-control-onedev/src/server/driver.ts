/**
 * The OneDev driver: repository operations, discovery, and pull requests through `tod`.
 *
 * @module source-control-onedev/server/driver
 */
import { SourceControlProviderKind } from "@seszat/contracts";
import {
  defineSourceControlDriver,
  withOwnServices,
} from "@seszat/source-control-core/server/driver";
import * as Effect from "effect/Effect";

import { definition } from "../shared/definition.ts";

import * as OneDevCli from "./OneDevCli.ts";
import * as OneDevPullRequestProvider from "./OneDevPullRequestProvider.ts";
import * as OneDevSourceControlProvider from "./OneDevSourceControlProvider.ts";

export const driver = defineSourceControlDriver({
  kind: SourceControlProviderKind.make("onedev"),
  definition,
  make: withOwnServices(
    Effect.all({
      sourceControl: OneDevSourceControlProvider.make,
      discovery: OneDevSourceControlProvider.makeDiscovery,
      pullRequests: OneDevPullRequestProvider.make,
    }),
    OneDevCli.layer,
  ),
});
