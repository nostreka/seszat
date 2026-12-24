import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import type * as PlatformError from "effect/PlatformError";
import * as ServerConfig from "../config.ts";
import * as GitWorkflow from "../git/GitWorkflowService.ts";
import * as ManagedProjectFolders from "../project/ManagedProjectFolders.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";

export const scratchFoldersIn = (
  config: Layer.Layer<ServerConfig.ServerConfig, PlatformError.PlatformError>,
) =>
  ManagedProjectFolders.layer.pipe(
    Layer.provide(config),
    Layer.provide(
      Layer.mock(GitWorkflow.GitWorkflowService)({ repositoryRoot: () => Effect.succeed(null) }),
    ),
    Layer.provide(Layer.mock(GitVcsDriver.GitVcsDriver)({})),
    Layer.provide(Layer.mock(ProjectService.ProjectService)({})),
    Layer.provide(Layer.merge(NodeServices.layer, NodeCrypto.layer)),
    Layer.orDie,
  );

export const scratchFolders = scratchFoldersIn(
  ServerConfig.layerTest("/test", { prefix: "seszat-delegation-" }).pipe(
    Layer.provide(NodeServices.layer),
  ),
);
