import type { ProviderDriverKind, ProviderInstanceId, ServerProvider } from "@seszat/contracts";
import type * as Stream from "effect/Stream";
import type { ManagedServerProvider } from "@seszat/provider-core/server/snapshot";

export type ProviderSnapshotSource = {
  readonly instanceId: ProviderInstanceId;
  readonly driverKind: ProviderDriverKind;
  readonly getSnapshot: ManagedServerProvider["getSnapshot"];
  readonly refresh: ManagedServerProvider["refresh"];
  readonly refreshBackground?: ManagedServerProvider["refresh"];
  readonly streamChanges: Stream.Stream<ServerProvider>;
};
