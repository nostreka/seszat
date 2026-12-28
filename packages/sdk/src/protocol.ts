import {
  ORCHESTRATION_V2_WS_METHODS,
  RpcScopeAuthorization,
  WS_METHODS,
  WsRpcGroup,
} from "@seszat/contracts";
import type * as Effect from "effect/Effect";
import * as Equal from "effect/Equal";
import type * as Stream from "effect/Stream";
import { RpcClient } from "effect/rpc";

export const PING_TIMEOUT = "15 seconds";

export function sameData(left: unknown, right: unknown): boolean {
  if (left === right) return true;
  if (typeof left !== "object" || typeof right !== "object" || left === null || right === null) {
    return false;
  }
  if (Array.isArray(left)) {
    if (!Array.isArray(right) || left.length !== right.length) return false;
    for (let index = 0; index < left.length; index += 1) {
      const leftItem = left[index];
      const rightItem = right[index];
      if (leftItem !== rightItem && !sameData(leftItem, rightItem)) return false;
    }
    return true;
  }
  if (Array.isArray(right)) return false;
  const prototype = Object.getPrototypeOf(left);
  if (prototype !== Object.prototype && prototype !== null) {
    return Equal.isEqual(left) && Equal.equals(left, right);
  }
  if (Object.getPrototypeOf(right) !== prototype) return false;
  const leftRecord = left as Record<string, unknown>;
  const rightRecord = right as Record<string, unknown>;
  for (const key in leftRecord) {
    const leftValue = leftRecord[key];
    const rightValue = rightRecord[key];
    if (leftValue !== rightValue && !sameData(leftValue, rightValue)) return false;
  }
  for (const key in rightRecord) {
    if (rightRecord[key] !== undefined && !Object.hasOwn(leftRecord, key)) return false;
  }
  return true;
}

export const WsRpcClientGroup = WsRpcGroup.middleware(RpcScopeAuthorization);

export const makeWsRpcProtocolClient = RpcClient.make(WsRpcClientGroup);
type RpcClientFactory = typeof makeWsRpcProtocolClient;
export type WsRpcProtocolClient =
  RpcClientFactory extends Effect.Effect<infer Client, any, any> ? Client : never;

export type SdkRpcTag = keyof WsRpcProtocolClient & string;
type RpcMethod<TTag extends SdkRpcTag> = WsRpcProtocolClient[TTag];

export type SdkSubscriptionRpcTag =
  | typeof ORCHESTRATION_V2_WS_METHODS.registerApplicationAgent
  | typeof WS_METHODS.providerAuthSubscribe
  | typeof WS_METHODS.providerInstallSubscribe
  | typeof ORCHESTRATION_V2_WS_METHODS.subscribeShell
  | typeof ORCHESTRATION_V2_WS_METHODS.subscribeThread
  | typeof WS_METHODS.peerLinksSubscribeThread
  | typeof ORCHESTRATION_V2_WS_METHODS.subscribeCommandOutput
  | typeof ORCHESTRATION_V2_WS_METHODS.subscribePromptSuggestion
  | typeof ORCHESTRATION_V2_WS_METHODS.searchThreadStream
  | typeof WS_METHODS.subscribeAuthAccess
  | typeof WS_METHODS.subscribeServerConfig
  | typeof WS_METHODS.subscribeServerLifecycle
  | typeof WS_METHODS.homeWidgetsSubscribe
  | typeof WS_METHODS.devLinksSubscribe
  | typeof WS_METHODS.scheduledTasksSubscribe
  | typeof WS_METHODS.workflowsSubscribe
  | typeof WS_METHODS.workflowsCounts
  | typeof WS_METHODS.serverGetStorageCleanupReport
  | typeof WS_METHODS.serverGetDatabaseStorage
  | typeof WS_METHODS.subscribeTerminalMetadata
  | typeof WS_METHODS.subscribePreviewEvents
  | typeof WS_METHODS.subscribeHtmlPreviewTheme
  | typeof WS_METHODS.subscribeDiscoveredLocalServers
  | typeof WS_METHODS.subscribeDeviceState
  | typeof WS_METHODS.subscribeResourceTelemetry
  | typeof WS_METHODS.pullRequestsSubscribeRefreshes
  | typeof WS_METHODS.pullRequestsSubscribeLinkedThreadRefreshes
  | typeof WS_METHODS.subscribeVcsStatus
  | typeof WS_METHODS.subscribeVcsBranch
  | typeof WS_METHODS.subscribeWorktreeSetup
  | typeof WS_METHODS.subscribeProjectClones
  | typeof WS_METHODS.terminalAttach
  | typeof WS_METHODS.terminalObserve;

export type SdkStreamRpcTag = {
  [K in SdkRpcTag]: RpcMethod<K> extends (
    ...args: ReadonlyArray<any>
  ) => Stream.Stream<any, any, any>
    ? K
    : never;
}[SdkRpcTag];

export type SdkStreamCommandRpcTag = Exclude<SdkStreamRpcTag, SdkSubscriptionRpcTag>;
export type SdkUnaryRpcTag = Exclude<SdkRpcTag, SdkStreamRpcTag>;

export type SdkRpcInput<TTag extends SdkRpcTag> = Parameters<RpcMethod<TTag>>[0];

export type SdkRpcSuccess<TTag extends SdkUnaryRpcTag> =
  RpcMethod<TTag> extends (input: any, options?: any) => Effect.Effect<infer A, any, any>
    ? A
    : never;

export type SdkRpcFailure<TTag extends SdkUnaryRpcTag> =
  RpcMethod<TTag> extends (input: any, options?: any) => Effect.Effect<any, infer E, any>
    ? E
    : never;

export type SdkRpcStreamValue<TTag extends SdkStreamRpcTag> =
  RpcMethod<TTag> extends (input: any, options?: any) => Stream.Stream<infer A, any, any>
    ? A
    : never;

export type SdkRpcStreamFailure<TTag extends SdkStreamRpcTag> =
  RpcMethod<TTag> extends (input: any, options?: any) => Stream.Stream<any, infer E, any>
    ? E
    : never;
