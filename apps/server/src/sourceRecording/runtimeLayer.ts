import * as Layer from "effect/Layer";
import * as CheckpointStore from "../checkpointing/CheckpointStore.ts";
import * as RepositoryIdentityResolver from "../project/RepositoryIdentityResolver.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as VcsDriverRegistry from "../vcs/VcsDriverRegistry.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import * as SourceLocationStore from "./SourceLocationStore.ts";
import * as SourceLocationRegistry from "./SourceLocationRegistry.ts";
import * as SourceRecordingService from "./SourceRecordingService.ts";
import * as SourceLocationRestoreService from "./SourceLocationRestoreService.ts";
import * as SourceHistoryReader from "./SourceHistoryReader.ts";
import * as ConversationChangesService from "../review/ConversationChangesService.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as OneDevCli from "@seszat/source-control-onedev/server/OneDevCli";
import * as ConversationLocationStore from "../conversationLocations/ConversationLocationStore.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as ServerSourceControlHost from "../sourceControl/ServerSourceControlHost.ts";

const git = GitVcsDriver.layer;
const checkpoints = CheckpointStore.layer.pipe(
  Layer.provide(VcsDriverRegistry.layer.pipe(Layer.provide(VcsProcess.layer))),
);
const registry = SourceLocationRegistry.layer.pipe(
  Layer.provide(Layer.mergeAll(SourceLocationStore.layer, git)),
);

/** One durable registry/recorder shared by preparation, execution and retention. */
export const SourceRecordingLive = SourceRecordingService.layer.pipe(
  Layer.provideMerge(registry),
  Layer.provide(
    Layer.mergeAll(SourceLocationStore.layer, git, checkpoints, RepositoryIdentityResolver.layer),
  ),
);

export const SourceLocationRestoreLive = SourceLocationRestoreService.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      SourceRecordingLive,
      registry,
      SourceLocationStore.layer,
      ConversationLocationStore.layer,
      git,
      checkpoints,
      ProcessRunner.layer,
    ),
  ),
);

/** Whole-conversation Changes over the same recorder, projections and forge adapter. */
export const ConversationChangesLive = ConversationChangesService.layer.pipe(
  Layer.provide(
    Layer.mergeAll(
      SourceRecordingLive,
      SourceHistoryReader.layer.pipe(
        Layer.provide(Layer.mergeAll(SourceLocationStore.layer, registry, git)),
      ),
      ProjectionStore.layer,
      OneDevCli.layer.pipe(
        Layer.provide(ServerSourceControlHost.layer),
        Layer.provide(
          Layer.mergeAll(
            VcsProcess.layer,
            git,
            VcsDriverRegistry.layer.pipe(Layer.provide(VcsProcess.layer)),
          ),
        ),
      ),
    ),
  ),
);
