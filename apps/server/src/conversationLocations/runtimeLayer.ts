import * as Layer from "effect/Layer";
import { SourceRecordingWithResolverLive } from "../sourceRecording/runtimeLayer.ts";
import { layer as sourceStoreLayer } from "../sourceRecording/SourceLocationStore.ts";
import { layer as gitLayer } from "../vcs/GitVcsDriver.ts";
import { layer as storeLayer } from "./ConversationLocationStore.ts";
import { layer as instructionLayer } from "./LocationInstructions.ts";
import { layer as contextLayer } from "./ConversationContextService.ts";

export const ConversationContextLive = contextLayer.pipe(
  Layer.provideMerge(storeLayer),
  Layer.provideMerge(instructionLayer.pipe(Layer.provide(gitLayer))),
  Layer.provideMerge(SourceRecordingWithResolverLive),
  Layer.provideMerge(sourceStoreLayer),
);
