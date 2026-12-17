import {
  applyOrchestrationV2ThreadVisit,
  applyServerProviderDeltas,
  applyServerSettingsWirePatch,
  expandCompactServerConfig,
  expandProviderModelCapabilities,
  isQueuedProviderThreadPlaceholder,
  type CheckpointId,
  type MessageId,
  type NodeId,
  type OrchestrationProjectShell,
  type OrchestrationV2AppThread,
  type OrchestrationV2Checkpoint,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2ProjectedTurnItem,
  type OrchestrationV2Run,
  type OrchestrationV2RunAttempt,
  type OrchestrationV2ShellSnapshot,
  type OrchestrationV2ShellStreamItem,
  type OrchestrationV2Subagent,
  type OrchestrationV2ThreadHistoryPage,
  type OrchestrationV2ThreadProjection,
  type OrchestrationV2ThreadStreamItem,
  type OrchestrationV2ThreadTextDelta,
  type OrchestrationV2ThreadShell,
  type OrchestrationV2ThreadShellPatch,
  type PlanId,
  type OrchestrationV2TurnItem,
  type OrchestrationV2UserMessageInputIntent,
  type OrchestrationV2WireDomainEvent,
  type ReactionEmoji,
  type RunId,
  type ServerConfig,
  type ServerConfigStreamEvent,
  type ThreadPullRequestLink,
  type TurnItemId,
  worstHostPressureLevel,
} from "@seszat/contracts";
import type * as DateTime from "effect/DateTime";
import * as Equal from "effect/Equal";
import * as Option from "effect/Option";

import { sameData } from "./protocol.ts";

export interface ServerConfigProjection {
  readonly config: ServerConfig;
  readonly latestEvent: ServerConfigStreamEvent;
}

export function withoutEphemeralServerConfigFields(config: ServerConfig): ServerConfig {
  if (
    config.environmentThemes === undefined &&
    config.usageLimitSources === undefined &&
    config.hostPressure === undefined
  ) {
    return config;
  }
  const {
    environmentThemes: _themes,
    usageLimitSources: _sources,
    hostPressure: _pressure,
    ...rest
  } = config;
  return rest;
}

export function expandServerConfigStreamEvent(
  event: ServerConfigStreamEvent,
): ServerConfigStreamEvent {
  switch (event.type) {
    case "compactSnapshot":
      return { version: 1, type: "snapshot", config: expandCompactServerConfig(event.config) };
    case "providerStatuses": {
      const { providers, modelCapabilityProfiles: profiles } = event.payload;
      return profiles === undefined
        ? event
        : {
            ...event,
            payload: { providers: expandProviderModelCapabilities(providers, profiles) },
          };
    }
    case "providerStatusDeltas": {
      const { providers, modelCapabilityProfiles: profiles } = event.payload;
      return profiles === undefined
        ? event
        : {
            ...event,
            payload: { providers: expandProviderModelCapabilities(providers, profiles) },
          };
    }
    default:
      return event;
  }
}

export function applyServerConfigProjection(
  current: Option.Option<ServerConfigProjection>,
  event: ServerConfigStreamEvent,
): Option.Option<ServerConfigProjection> {
  switch (event.type) {
    case "snapshot": {
      const carriedThemes = Option.isSome(current)
        ? current.value.config.environmentThemes
        : undefined;
      const carriedSources = Option.isSome(current)
        ? current.value.config.usageLimitSources
        : undefined;
      const heldPressure = Option.isSome(current) ? current.value.config.hostPressure : undefined;
      const carriedPressure =
        heldPressure !== undefined && event.config.environment.capabilities.hostPressure === true
          ? heldPressure
          : undefined;
      return Option.some({
        config: {
          ...event.config,
          ...(carriedThemes === undefined ? {} : { environmentThemes: carriedThemes }),
          ...(carriedSources === undefined ? {} : { usageLimitSources: carriedSources }),
          ...(carriedPressure === undefined ? {} : { hostPressure: carriedPressure }),
        },
        latestEvent: event,
      });
    }
    case "keybindingsUpdated":
      return Option.map(current, (projection) => ({
        config: {
          ...projection.config,
          keybindings: event.payload.keybindings,
          issues: event.payload.issues,
        },
        latestEvent: event,
      }));
    case "providerStatuses":
    case "providerStatusDeltas":
      return Option.map(current, (projection) => ({
        config: {
          ...projection.config,
          providers:
            event.type === "providerStatuses"
              ? event.payload.providers
              : applyServerProviderDeltas(projection.config.providers, event.payload.providers),
        },
        latestEvent: event,
      }));
    case "settingsUpdated":
      return Option.map(current, (projection) => ({
        config: { ...projection.config, settings: event.payload.settings },
        latestEvent: event,
      }));
    case "settingsPatched":
      return Option.map(current, (projection) => ({
        config: {
          ...projection.config,
          settings: applyServerSettingsWirePatch(projection.config.settings, event.payload),
        },
        latestEvent: event,
      }));
    case "discoveryUpdated":
      return Option.map(current, (projection) => ({
        config: {
          ...projection.config,
          ...(event.payload.availableEditors === undefined
            ? {}
            : { availableEditors: event.payload.availableEditors }),
          ...(event.payload.shellRevealInFileManager === undefined
            ? {}
            : { shellRevealInFileManager: event.payload.shellRevealInFileManager }),
          ...(event.payload.shellRevealInFileManagerKind === undefined
            ? {}
            : { shellRevealInFileManagerKind: event.payload.shellRevealInFileManagerKind }),
          ...(event.payload.remoteOpenTargets === undefined
            ? {}
            : { remoteOpenTargets: event.payload.remoteOpenTargets }),
          ...(event.payload.directEndpoints === undefined
            ? {}
            : { directEndpoints: event.payload.directEndpoints }),
        },
        latestEvent: event,
      }));
    case "checkStampsUpdated":
      return Option.map(current, (projection) => ({
        config: projection.config,
        latestEvent: event,
      }));
    case "environmentThemesUpdated":
      return Option.map(current, (projection) => ({
        config: { ...projection.config, environmentThemes: event.payload.themes },
        latestEvent: event,
      }));
    case "hostPressureUpdated":
      return Option.flatMap(current, (projection) => {
        const calm = worstHostPressureLevel(event.payload) === "none";
        if (calm && projection.config.hostPressure === undefined) return current;
        const { hostPressure: _previous, ...config } = projection.config;
        return Option.some({
          config: calm ? config : { ...config, hostPressure: event.payload },
          latestEvent: event,
        });
      });
    case "usageLimitSourcesUpdated":
      return Option.map(current, (projection) => ({
        config: {
          ...projection.config,
          usageLimitSources: event.payload.sources.length > 0 ? event.payload.sources : undefined,
        },
        latestEvent: event,
      }));
    case "compactSnapshot":
      return current;
  }
}

export type ShellStreamEvent = Extract<
  OrchestrationV2ShellStreamItem,
  { readonly sequence: number }
>;

export interface ShellStreamState {
  readonly snapshot: OrchestrationV2ShellSnapshot | null;
  readonly sequence: number;
  readonly synchronized: boolean;
}

export const initialShellStreamState: ShellStreamState = {
  snapshot: null,
  sequence: 0,
  synchronized: false,
};

function upsertById<T extends { readonly id: unknown }>(
  items: ReadonlyArray<T>,
  item: T,
): ReadonlyArray<T> {
  const index = items.findIndex((candidate) => candidate.id === item.id);
  if (index === -1) return [...items, item];
  const next = items.slice();
  next[index] = item;
  return next;
}

function retainRepositoryIdentity(
  previous: OrchestrationProjectShell | undefined,
  next: OrchestrationProjectShell,
): OrchestrationProjectShell {
  if (
    next.repositoryIdentity == null &&
    previous?.repositoryIdentity != null &&
    previous.workspaceRoot === next.workspaceRoot
  ) {
    return { ...next, repositoryIdentity: previous.repositoryIdentity };
  }
  return next;
}

export function sameThreadPullRequests(
  left: OrchestrationV2ThreadShell["pullRequests"],
  right: OrchestrationV2ThreadShell["pullRequests"],
): boolean {
  return left === right || sameData(left, right);
}

/**
 * Links are compared apart from the rest of the row because a deferred snapshot arrives without
 * them; such a row keeps its links until they fill in. Pass `deferredLinks: false` for a snapshot
 * whose rows carry their links, so an omitted field is not filled from the previous row.
 */
export function reuseUnchangedThreadShells(
  previous: OrchestrationV2ShellSnapshot | null,
  next: OrchestrationV2ShellSnapshot,
  deferredLinks = true,
): OrchestrationV2ShellSnapshot {
  if (previous === null || previous.threads.length === 0) return next;
  const previousById = new Map(previous.threads.map((thread) => [thread.id, thread] as const));
  let changed = false;
  const threads = next.threads.map((thread) => {
    const prior = previousById.get(thread.id);
    if (prior === undefined) return thread;
    const candidate =
      deferredLinks && thread.pullRequests === undefined && prior.pullRequests !== undefined
        ? { ...thread, pullRequests: prior.pullRequests }
        : thread;
    const retained = sameData(prior, candidate) ? prior : candidate;
    if (retained !== thread) changed = true;
    return retained;
  });
  return changed ? { ...next, threads } : next;
}

export interface MergeShellSnapshotOptions {
  /**
   * Metadata-only enrichment refresh: structure and sequence never change;
   * listed roots accept identity exactly (including null).
   * Omit this options object for authoritative HTTP/initial WebSocket snapshots.
   */
  readonly resolvedRepositoryIdentityRoots: ReadonlyArray<string>;
}

export function mergeShellSnapshotProjects(
  previous: OrchestrationV2ShellSnapshot | null | undefined,
  next: OrchestrationV2ShellSnapshot,
  options?: MergeShellSnapshotOptions,
): OrchestrationV2ShellSnapshot {
  if (previous === null || previous === undefined) {
    return next;
  }

  const isEnrichment = options !== undefined;
  const resolvedRootSet = isEnrichment ? new Set(options.resolvedRepositoryIdentityRoots) : null;

  if (isEnrichment) {
    const nextById = new Map(next.projects.map((project) => [project.id, project] as const));
    const projects = previous.projects.map((project) => {
      const candidate = nextById.get(project.id);
      if (candidate === undefined || candidate.workspaceRoot !== project.workspaceRoot) {
        return project;
      }
      if (resolvedRootSet?.has(project.workspaceRoot) === true) {
        // Refreshes re-resolve every root; an unchanged identity keeps the project's identity
        // so every subscriber (each pull request row, the sidebar) skips re-rendering.
        if (sameData(project.repositoryIdentity, candidate.repositoryIdentity)) {
          return project;
        }
        return { ...project, repositoryIdentity: candidate.repositoryIdentity };
      }
      if (project.repositoryIdentity == null && candidate.repositoryIdentity != null) {
        return { ...project, repositoryIdentity: candidate.repositoryIdentity };
      }
      return project;
    });
    return projects.every((project, index) => project === previous.projects[index])
      ? previous
      : { ...previous, projects };
  }

  const previousById = new Map(previous.projects.map((project) => [project.id, project] as const));
  // Project atoms and shell persistence compare by reference, so unchanged projects keep their objects.
  const projects = next.projects.map((project) => {
    const prior = previousById.get(project.id);
    const merged = retainRepositoryIdentity(prior, project);
    return prior !== undefined && sameData(prior, merged) ? prior : merged;
  });
  const unchanged =
    projects.length === previous.projects.length &&
    projects.every((project, index) => project === previous.projects[index]);
  return { ...next, projects: unchanged ? previous.projects : projects };
}

export function applyShellStreamThreadPatch(
  existing: OrchestrationV2ThreadShell,
  patch: OrchestrationV2ThreadShellPatch,
): OrchestrationV2ThreadShell {
  let next: Record<string, unknown> | undefined;
  for (const [key, value] of Object.entries(patch)) {
    if (value === undefined) continue;
    next ??= { ...existing };
    next[key] = value;
  }
  if (next === undefined) return existing;
  const patched = next as OrchestrationV2ThreadShell;
  return sameData(existing, patched) ? existing : patched;
}

export function applyShellStreamEvent(
  snapshot: OrchestrationV2ShellSnapshot,
  event: ShellStreamEvent,
): OrchestrationV2ShellSnapshot {
  if (event.sequence <= snapshot.snapshotSequence) return snapshot;

  switch (event.kind) {
    case "cursor":
      return { ...snapshot, snapshotSequence: event.sequence };
    case "project.updated": {
      // Enrichment is async. A project mutation can land with null
      // repositoryIdentity while an earlier snapshot already resolved it.
      // Keep the prior identity for the same workspace root so multi-env
      // grouping does not split until a full snapshot refresh arrives.
      const previous = snapshot.projects.find((project) => project.id === event.project.id);
      const project = retainRepositoryIdentity(previous, event.project);
      return {
        ...snapshot,
        projects: upsertById(snapshot.projects, project),
        snapshotSequence: event.sequence,
      };
    }
    case "project.removed":
      return {
        ...snapshot,
        projects: snapshot.projects.filter((project) => project.id !== event.projectId),
        snapshotSequence: event.sequence,
      };
    case "thread.updated": {
      const existing =
        event.location === "active"
          ? snapshot.threads.find((thread) => thread.id === event.thread.id)
          : undefined;
      if (existing !== undefined && sameData(existing, event.thread)) {
        return { ...snapshot, snapshotSequence: event.sequence };
      }
      const withoutThread = (threads: OrchestrationV2ShellSnapshot["threads"]) =>
        threads.filter((thread) => thread.id !== event.thread.id);
      return {
        ...snapshot,
        threads:
          event.location === "active"
            ? upsertById(snapshot.threads, event.thread)
            : withoutThread(snapshot.threads),
        // The archive has its own bounded query/subscription. Older servers may
        // still send archive-located deltas here; remove them from the normal
        // shell instead of growing its persisted cache again.
        archivedThreads: withoutThread(snapshot.archivedThreads),
        snapshotSequence: event.sequence,
      };
    }
    case "thread.patched": {
      if (event.location !== "active") {
        const withoutThread = (threads: OrchestrationV2ShellSnapshot["threads"]) =>
          threads.filter((thread) => thread.id !== event.threadId);
        return {
          ...snapshot,
          threads: withoutThread(snapshot.threads),
          archivedThreads: withoutThread(snapshot.archivedThreads),
          snapshotSequence: event.sequence,
        };
      }
      const existing = snapshot.threads.find((thread) => thread.id === event.threadId);
      if (existing === undefined) return snapshot;
      const patched = applyShellStreamThreadPatch(existing, event.patch);
      if (patched === existing) {
        return { ...snapshot, snapshotSequence: event.sequence };
      }
      return {
        ...snapshot,
        threads: upsertById(snapshot.threads, patched),
        archivedThreads: snapshot.archivedThreads.filter((thread) => thread.id !== event.threadId),
        snapshotSequence: event.sequence,
      };
    }
    case "thread.removed":
      return {
        ...snapshot,
        threads: snapshot.threads.filter((thread) => thread.id !== event.threadId),
        archivedThreads: snapshot.archivedThreads.filter((thread) => thread.id !== event.threadId),
        snapshotSequence: event.sequence,
      };
    default:
      return snapshot;
  }
}

/** Index a collection lazily and materialize it only if a delta changes its rows. */
function batchRows<T extends { readonly id: unknown }>(rows: ReadonlyArray<T>) {
  let byId: Map<T["id"], T> | undefined;
  let changed = false;
  const index = () => {
    if (byId === undefined) {
      byId = new Map();
      for (const row of rows) byId.set(row.id, row);
    }
    return byId;
  };
  return {
    get: (id: T["id"]) => index().get(id),
    set: (row: T) => {
      index().set(row.id, row);
      changed = true;
    },
    remove: (id: T["id"]) => {
      if (index().delete(id)) changed = true;
    },
    finish: () => (changed ? Array.from(index().values()) : rows),
  };
}

/** Apply ordered deltas and report if a patch arrived for a thread absent from the local snapshot. */
export function applyShellStreamEventsWithStatus(
  snapshot: OrchestrationV2ShellSnapshot,
  events: ReadonlyArray<ShellStreamEvent>,
): {
  readonly snapshot: OrchestrationV2ShellSnapshot;
  readonly missingPatchTarget: boolean;
} {
  if (events.length === 1) {
    const event = events[0]!;
    if (
      event.kind === "thread.patched" &&
      event.location === "active" &&
      event.sequence > snapshot.snapshotSequence &&
      !snapshot.threads.some((thread) => thread.id === event.threadId)
    ) {
      return { snapshot, missingPatchTarget: true };
    }
    return { snapshot: applyShellStreamEvent(snapshot, event), missingPatchTarget: false };
  }
  const projects = batchRows(snapshot.projects);
  const threads = batchRows(snapshot.threads);
  const archivedThreads = batchRows(snapshot.archivedThreads);
  let sequence = snapshot.snapshotSequence;
  let missingPatchTarget = false;
  for (const event of events) {
    if (event.sequence <= sequence) continue;
    switch (event.kind) {
      case "cursor":
        break;
      case "project.updated":
        projects.set(retainRepositoryIdentity(projects.get(event.project.id), event.project));
        break;
      case "project.removed":
        projects.remove(event.projectId);
        break;
      case "thread.updated": {
        const id = event.thread.id;
        if (event.location === "active") {
          const previous = threads.get(id);
          if (previous !== undefined && sameData(previous, event.thread)) break;
          threads.set(event.thread);
        } else {
          threads.remove(id);
        }
        // Legacy archive deltas remove rows from the shell; the archive is queried separately.
        archivedThreads.remove(id);
        break;
      }
      case "thread.patched": {
        const id = event.threadId;
        if (event.location === "active") {
          const previous = threads.get(id);
          if (previous === undefined) {
            missingPatchTarget = true;
            break;
          }
          const patched = applyShellStreamThreadPatch(previous, event.patch);
          if (patched !== previous) threads.set(patched);
        } else {
          threads.remove(id);
        }
        archivedThreads.remove(id);
        break;
      }
      case "thread.removed":
        threads.remove(event.threadId);
        archivedThreads.remove(event.threadId);
        break;
      default:
        continue;
    }
    if (missingPatchTarget) break;
    sequence = event.sequence;
  }
  if (sequence === snapshot.snapshotSequence) {
    return { snapshot, missingPatchTarget };
  }
  return {
    snapshot: {
      ...snapshot,
      snapshotSequence: sequence,
      projects: projects.finish(),
      threads: threads.finish(),
      archivedThreads: archivedThreads.finish(),
    },
    missingPatchTarget,
  };
}

/** Apply ordered deltas with one index and at most one new array per collection. */
export function applyShellStreamEvents(
  snapshot: OrchestrationV2ShellSnapshot,
  events: ReadonlyArray<ShellStreamEvent>,
): OrchestrationV2ShellSnapshot {
  return applyShellStreamEventsWithStatus(snapshot, events).snapshot;
}

export function applyShellStreamItem(
  state: ShellStreamState,
  item: OrchestrationV2ShellStreamItem,
): ShellStreamState {
  switch (item.kind) {
    case "snapshot":
      if (item.resolvedRepositoryIdentityRoots !== undefined) {
        if (state.snapshot === null) return state;
        const snapshot = mergeShellSnapshotProjects(state.snapshot, item.snapshot, {
          resolvedRepositoryIdentityRoots: item.resolvedRepositoryIdentityRoots,
        });
        return snapshot === state.snapshot ? state : { ...state, snapshot };
      }
      return {
        snapshot: item.snapshot,
        sequence: item.snapshot.snapshotSequence,
        synchronized: state.synchronized,
      };
    case "synchronized":
      return state.synchronized ? state : { ...state, synchronized: true };
    case "snapshot-required":
      return { ...state, synchronized: false };
    case "cursor":
    case "project.updated":
    case "project.removed":
    case "thread.updated":
    case "thread.patched":
    case "thread.removed": {
      if (state.snapshot === null) return state;
      const next = applyShellStreamEvent(state.snapshot, item);
      return next === state.snapshot
        ? state
        : { ...state, snapshot: next, sequence: next.snapshotSequence };
    }
  }
}

interface DedupedBodySource {
  readonly messageText: (id: MessageId) => string | undefined;
  readonly checkpointFiles: (id: CheckpointId) => OrchestrationV2Checkpoint["files"] | undefined;
  readonly subagent: (id: NodeId) => WithSubagentBodies | undefined;
}

type SubagentBodies = Pick<OrchestrationV2Subagent, "prompt" | "result">;
type WithSubagentBodies = SubagentBodies & {
  readonly promptOmitted?: true;
  readonly resultOmitted?: true;
};

export function restoreSubagentBodies<T extends WithSubagentBodies>(
  value: T,
  previous: WithSubagentBodies | undefined,
): T {
  if (previous === undefined) return value;
  const prompt = value.promptOmitted === true && previous.promptOmitted !== true;
  const result = value.resultOmitted === true && previous.resultOmitted !== true;
  if (!prompt && !result) return value;
  const { promptOmitted, resultOmitted, ...rest } = value;
  return {
    ...rest,
    ...(prompt ? { prompt: previous.prompt } : promptOmitted === true ? { promptOmitted } : {}),
    ...(result ? { result: previous.result } : resultOmitted === true ? { resultOmitted } : {}),
  } as T;
}

export function restoreTurnItemBodies(
  item: OrchestrationV2TurnItem,
  source: DedupedBodySource,
): OrchestrationV2TurnItem {
  switch (item.type) {
    case "user_message":
    case "assistant_message": {
      const text = item.textOmitted === true ? source.messageText(item.messageId) : undefined;
      if (text === undefined) return item;
      const { textOmitted: _textOmitted, ...rest } = item;
      return { ...rest, text };
    }
    case "checkpoint": {
      const files =
        item.filesOmitted === true ? source.checkpointFiles(item.checkpointId) : undefined;
      if (files === undefined) return item;
      const { filesOmitted: _filesOmitted, ...rest } = item;
      return { ...rest, files };
    }
    case "subagent":
      return item.promptOmitted === true || item.resultOmitted === true
        ? restoreSubagentBodies(item, source.subagent(item.subagentId))
        : item;
    default:
      return item;
  }
}

function restoreSnapshotBodies(
  projection: OrchestrationV2ThreadProjection,
): OrchestrationV2ThreadProjection {
  let messages: Map<MessageId, string> | undefined;
  let checkpoints: Map<CheckpointId, OrchestrationV2Checkpoint["files"]> | undefined;
  let subagents: Map<NodeId, OrchestrationV2Subagent> | undefined;
  const source: DedupedBodySource = {
    messageText: (id) =>
      (messages ??= new Map(projection.messages.map((message) => [message.id, message.text]))).get(
        id,
      ),
    checkpointFiles: (id) =>
      (checkpoints ??= new Map(
        projection.checkpoints.map((checkpoint) => [checkpoint.id, checkpoint.files]),
      )).get(id),
    subagent: (id) =>
      (subagents ??= new Map(projection.subagents.map((subagent) => [subagent.id, subagent]))).get(
        id,
      ),
  };
  const mapped = new Map<OrchestrationV2TurnItem, OrchestrationV2TurnItem>();
  let changed = false;
  const once = (item: OrchestrationV2TurnItem) => {
    let next = mapped.get(item);
    if (next === undefined) {
      next = restoreTurnItemBodies(item, source);
      mapped.set(item, next);
      changed ||= next !== item;
    }
    return next;
  };
  const visibleTurnItems = projection.visibleTurnItems.map((row) => {
    if (row.visibility !== "local" && row.sourceThreadId !== projection.thread.id) return row;
    const item = once(row.item);
    return item === row.item ? row : { ...row, item };
  });
  const turnItems = projection.turnItems.map(once);
  return changed ? { ...projection, visibleTurnItems, turnItems } : projection;
}

export function boundedSnapshotProjection(snapshot: {
  readonly projection: OrchestrationV2ThreadProjection;
  readonly turnItemsOmitLocalVisible?: true | undefined;
}): OrchestrationV2ThreadProjection {
  const withLocal =
    snapshot.turnItemsOmitLocalVisible === true
      ? (() => {
          const local = snapshot.projection.visibleTurnItems
            .filter(
              (row) =>
                row.visibility === "local" || row.sourceThreadId === snapshot.projection.thread.id,
            )
            .map((row) => row.item);
          return local.length === 0
            ? snapshot.projection
            : { ...snapshot.projection, turnItems: [...local, ...snapshot.projection.turnItems] };
        })()
      : snapshot.projection;
  return restoreSnapshotBodies(withLocal);
}

type TimelineRun = Pick<OrchestrationV2Run, "id" | "status"> &
  Partial<Pick<OrchestrationV2Run, "startedAt">>;
type TimelineRunAttempt = Pick<OrchestrationV2RunAttempt, "runId" | "rootNodeId" | "status">;
type TimelineTurnItem = Pick<OrchestrationV2TurnItem, "type" | "runId" | "nodeId"> & {
  readonly status?: OrchestrationV2TurnItem["status"];
  readonly inputIntent?: OrchestrationV2UserMessageInputIntent;
};

function isHeldRun(run: TimelineRun): boolean {
  return run.status === "queued" || (run.status === "cancelled" && run.startedAt == null);
}

export function isOrchestrationV2TurnItemVisible(input: {
  readonly item: TimelineTurnItem;
  readonly runs: ReadonlyArray<TimelineRun>;
  readonly attempts: ReadonlyArray<TimelineRunAttempt>;
  readonly items: ReadonlyArray<TimelineTurnItem>;
}): boolean {
  const { item } = input;
  if (
    item.runId !== null &&
    input.runs.some((run) => run.id === item.runId && run.status === "rolled_back")
  ) {
    return false;
  }
  if (
    item.type === "user_message" &&
    item.inputIntent === "queued_turn" &&
    item.runId !== null &&
    input.runs.some((run) => run.id === item.runId && isHeldRun(run))
  ) {
    return false;
  }
  if (item.type !== "run_interrupt_result" || item.runId === null || item.nodeId === null) {
    return true;
  }
  const isSuperseded = input.attempts.some(
    (attempt) =>
      attempt.runId === item.runId &&
      attempt.rootNodeId === item.nodeId &&
      attempt.status === "superseded",
  );
  if (!isSuperseded) return true;
  return input.items.some(
    (candidate) =>
      candidate.type === "run_interrupt_request" &&
      candidate.status !== "cancelled" &&
      candidate.runId === item.runId,
  );
}

function createTurnItemVisibility(input: {
  readonly runs: ReadonlyArray<TimelineRun>;
  readonly attempts: ReadonlyArray<TimelineRunAttempt>;
  readonly items: ReadonlyArray<TimelineTurnItem>;
}): (item: TimelineTurnItem) => boolean {
  const statuses = new Map<TimelineRun["id"], TimelineRun["status"]>();
  for (const run of input.runs) {
    if (run.status === "rolled_back" || isHeldRun(run)) statuses.set(run.id, run.status);
    else statuses.delete(run.id);
  }
  const supersededRoots = new Map<
    TimelineRunAttempt["runId"],
    Set<TimelineRunAttempt["rootNodeId"]>
  >();
  for (const attempt of input.attempts) {
    if (attempt.status !== "superseded") continue;
    let roots = supersededRoots.get(attempt.runId);
    if (roots === undefined) supersededRoots.set(attempt.runId, (roots = new Set()));
    roots.add(attempt.rootNodeId);
  }
  if (statuses.size === 0 && supersededRoots.size === 0) return () => true;
  const interruptRuns = new Set<TimelineTurnItem["runId"]>();
  if (supersededRoots.size > 0) {
    for (const item of input.items) {
      if (item.type === "run_interrupt_request" && item.status !== "cancelled") {
        interruptRuns.add(item.runId);
      }
    }
  }
  return (item) => {
    const status = item.runId === null ? undefined : statuses.get(item.runId);
    if (status === "rolled_back") return false;
    if (
      (status === "queued" || status === "cancelled") &&
      item.type === "user_message" &&
      item.inputIntent === "queued_turn"
    ) {
      return false;
    }
    return !(
      item.type === "run_interrupt_result" &&
      item.runId !== null &&
      item.nodeId !== null &&
      supersededRoots.get(item.runId)?.has(item.nodeId) === true &&
      !interruptRuns.has(item.runId)
    );
  };
}

export interface ApplyOrchestrationV2ProjectionEventOptions {
  readonly partialTimeline?: boolean;
  readonly latestLocalTurnOrdinal?: number | null;
}

const UNFINISHED_RUN_STATUSES: ReadonlySet<OrchestrationV2Run["status"]> = new Set([
  "preparing",
  "queued",
  "starting",
  "running",
  "waiting",
]);

function latestBodies(projection: OrchestrationV2ThreadProjection): DedupedBodySource {
  return {
    messageText: (id) => projection.messages.findLast((message) => message.id === id)?.text,
    checkpointFiles: (id) =>
      projection.checkpoints.findLast((checkpoint) => checkpoint.id === id)?.files,
    subagent: (id) => projection.subagents.findLast((subagent) => subagent.id === id),
  };
}

function renumberVisibleItems(
  rows: ReadonlyArray<OrchestrationV2ProjectedTurnItem>,
): Array<OrchestrationV2ProjectedTurnItem> {
  return rows.map((row, position) => (row.position === position ? row : { ...row, position }));
}

function removeVisibleItem(
  rows: OrchestrationV2ThreadProjection["visibleTurnItems"],
  sourceItemId: TurnItemId,
): OrchestrationV2ThreadProjection["visibleTurnItems"] {
  const index = rows.findIndex((row) => row.sourceItemId === sourceItemId);
  if (index === -1) return rows;
  return renumberVisibleItems([...rows.slice(0, index), ...rows.slice(index + 1)]);
}

function activeVisibleTurnItems(
  projection: OrchestrationV2ThreadProjection,
): OrchestrationV2ThreadProjection["visibleTurnItems"] {
  const rows = projection.visibleTurnItems;
  const isVisible = createTurnItemVisibility({
    runs: projection.runs,
    attempts: projection.attempts,
    items: projection.turnItems,
  });
  let next: Array<(typeof rows)[number]> | null = null;
  for (let index = 0; index < rows.length; index += 1) {
    const row = rows[index]!;
    const keep = row.visibility !== "local" || isVisible(row.item);
    if (!keep) {
      next ??= rows.slice(0, index);
      continue;
    }
    next?.push(row);
  }
  return next === null ? rows : renumberVisibleItems(next);
}

function oldestLocalTurnOrdinal(
  rows: OrchestrationV2ThreadProjection["visibleTurnItems"],
): number | null {
  let oldest: number | null = null;
  for (const row of rows) {
    if (row.visibility !== "local") continue;
    if (oldest === null || row.item.ordinal < oldest) oldest = row.item.ordinal;
  }
  return oldest;
}

function isBelowPartialWindow(
  projection: OrchestrationV2ThreadProjection,
  item: OrchestrationV2TurnItem,
  latestLocalTurnOrdinal: number | null | undefined,
): boolean {
  if (
    latestLocalTurnOrdinal !== null &&
    latestLocalTurnOrdinal !== undefined &&
    item.ordinal <= latestLocalTurnOrdinal
  ) {
    return true;
  }
  const oldest = oldestLocalTurnOrdinal(projection.visibleTurnItems);
  return oldest !== null && item.ordinal < oldest;
}

function shouldDropMissingPartialTurnItem(
  projection: OrchestrationV2ThreadProjection,
  item: OrchestrationV2TurnItem,
  latestLocalTurnOrdinal: number | null | undefined,
): boolean {
  if (projection.visibleTurnItems.some((row) => row.sourceItemId === item.id)) return false;
  if (item.runId === null) {
    return isBelowPartialWindow(projection, item, latestLocalTurnOrdinal);
  }
  if (
    projection.runs.some((run) => run.id === item.runId && UNFINISHED_RUN_STATUSES.has(run.status))
  ) {
    return false;
  }
  if (
    projection.visibleTurnItems.some(
      (row) =>
        row.visibility === "local" &&
        row.item.runId === item.runId &&
        row.item.ordinal <= item.ordinal,
    )
  ) {
    return false;
  }
  return isBelowPartialWindow(projection, item, latestLocalTurnOrdinal);
}

function upsertVisibleTurnItem(
  projection: OrchestrationV2ThreadProjection,
  item: OrchestrationV2TurnItem,
  partialTimeline: boolean,
  latestLocalTurnOrdinal: number | null | undefined,
): OrchestrationV2ThreadProjection["visibleTurnItems"] {
  const rows = projection.visibleTurnItems;
  let index = rows.length - 1;
  while (index >= 0 && rows[index]!.sourceItemId !== item.id) index -= 1;
  const next = {
    position: 0,
    visibility: "local" as const,
    sourceThreadId: item.threadId,
    sourceItemId: item.id,
    item,
  };
  const previous = index === -1 ? undefined : rows[index]!;
  if (
    previous !== undefined &&
    previous.visibility === next.visibility &&
    previous.sourceThreadId === next.sourceThreadId
  ) {
    if (previous.item === item) return rows;
    if (previous.item.ordinal === item.ordinal) {
      const replaced = rows.slice();
      replaced[index] = { ...next, position: previous.position };
      return replaced;
    }
  }
  if (
    index === -1 &&
    partialTimeline &&
    shouldDropMissingPartialTurnItem(projection, item, latestLocalTurnOrdinal)
  ) {
    return rows;
  }
  let insertion = rows.length;
  for (let candidate = 0; candidate < rows.length; candidate += 1) {
    const row = rows[candidate]!;
    if (
      candidate !== index &&
      row.visibility === "local" &&
      (row.item.ordinal > item.ordinal ||
        (row.item.ordinal === item.ordinal &&
          String(row.item.id).localeCompare(String(item.id)) > 0))
    ) {
      insertion = candidate;
      break;
    }
  }
  const updated: Array<(typeof rows)[number]> = [];
  for (let source = 0; source < rows.length; source += 1) {
    if (source === insertion) updated.push(next);
    if (source !== index) updated.push(rows[source]!);
  }
  if (insertion === rows.length) updated.push(next);
  return renumberVisibleItems(updated);
}

function restoreQueuedUserItems(
  projection: OrchestrationV2ThreadProjection,
  runId?: RunId,
): OrchestrationV2ThreadProjection["visibleTurnItems"] {
  let visibleTurnItems = projection.visibleTurnItems;
  for (const item of projection.turnItems) {
    if (
      (runId !== undefined && item.runId !== runId) ||
      item.type !== "user_message" ||
      item.inputIntent !== "queued_turn"
    ) {
      continue;
    }
    if (
      !isOrchestrationV2TurnItemVisible({
        item,
        runs: projection.runs,
        attempts: projection.attempts,
        items: projection.turnItems,
      })
    ) {
      continue;
    }
    visibleTurnItems = upsertVisibleTurnItem(
      { ...projection, visibleTurnItems },
      item,
      false,
      null,
    );
  }
  return visibleTurnItems;
}

function samePullRequestLinkKey(
  left: ThreadPullRequestLink,
  right: ThreadPullRequestLink,
): boolean {
  return (
    left.host.toLowerCase() === right.host.toLowerCase() &&
    left.repository.toLowerCase() === right.repository.toLowerCase() &&
    left.number === right.number
  );
}

function applyPullRequestLinkUpdate(
  thread: OrchestrationV2AppThread,
  updated: ThreadPullRequestLink,
): OrchestrationV2AppThread {
  const existing = thread.pullRequests ?? [];
  let replaced = false;
  const pullRequests = existing.flatMap((link) => {
    if (!samePullRequestLinkKey(link, updated)) return [link];
    if (replaced) return [];
    replaced = true;
    return [updated];
  });
  return {
    ...thread,
    pullRequests: replaced ? pullRequests : [...pullRequests, updated],
  };
}

export function applyOrchestrationV2ProjectionEvent(
  projection: OrchestrationV2ThreadProjection | null,
  event: OrchestrationV2WireDomainEvent,
  options?: ApplyOrchestrationV2ProjectionEventOptions,
): OrchestrationV2ThreadProjection | null {
  if (projection === null || event.threadId !== projection.thread.id) return projection;

  const partialTimeline = options?.partialTimeline === true;
  const latestLocalTurnOrdinal = options?.latestLocalTurnOrdinal;
  const base = { ...projection, updatedAt: event.occurredAt };

  switch (event.type) {
    case "thread.pull-request-link-updated":
      return {
        ...projection,
        thread: applyPullRequestLinkUpdate(projection.thread, event.payload),
      };
    case "thread.created":
    case "thread.archived":
    case "thread.unarchived":
    case "thread.deleted":
    case "thread.settled":
    case "thread.unsettled":
    case "thread.snoozed":
    case "thread.unsnoozed":
    case "thread.auto-settle-set":
    case "thread.pinned":
    case "thread.unpinned":
    case "thread.pin-reordered":
    case "thread.metadata-updated":
    case "thread.runtime-mode-updated":
    case "thread.interaction-mode-updated":
    case "thread.model-selection-updated":
    case "thread.provider-switched":
    case "thread.guest-share-updated":
      return { ...base, thread: event.payload };
    case "thread.active-reordered":
    case "thread.pull-request-synced":
    case "thread.issue-synced":
      return { ...base, thread: event.payload, updatedAt: event.payload.updatedAt };
    case "thread.visited":
    case "thread.tags-updated":
    case "thread.tool-overrides-updated":
    case "thread.marked-unread":
      return { ...projection, thread: event.payload };
    case "thread.visit-recorded":
      return {
        ...projection,
        thread: applyOrchestrationV2ThreadVisit(projection.thread, event.payload),
      };
    case "run.created":
    case "run.updated": {
      const known = base.runs.find((run) => run.id === event.payload.id);
      const run =
        event.payload.output === undefined && known?.output !== undefined
          ? { ...event.payload, output: known.output }
          : event.payload;
      const next = { ...base, runs: upsertById(base.runs, run) };
      const visible = { ...next, visibleTurnItems: activeVisibleTurnItems(next) };
      const wasQueued = known?.status === "queued";
      return wasQueued && event.payload.status !== "queued"
        ? { ...visible, visibleTurnItems: restoreQueuedUserItems(visible, event.payload.id) }
        : visible;
    }
    case "run.background-work-cancelled":
      return {
        ...base,
        runs: base.runs.map((run) =>
          run.id === event.payload.runId
            ? {
                ...run,
                restartCancelledBackgroundWork: event.payload.restartCancelledBackgroundWork,
              }
            : run,
        ),
      };
    case "run.output-submitted":
      return {
        ...base,
        runs: base.runs.map((run) =>
          run.id === event.payload.runId ? { ...run, output: event.payload.output } : run,
        ),
      };
    case "run-attempt.created":
    case "run-attempt.updated": {
      const next = { ...base, attempts: upsertById(base.attempts, event.payload) };
      return { ...next, visibleTurnItems: activeVisibleTurnItems(next) };
    }
    case "node.updated":
      return { ...base, nodes: upsertById(base.nodes, event.payload) };
    case "subagent.updated":
      return {
        ...base,
        subagents: upsertById(
          base.subagents,
          restoreSubagentBodies(
            event.payload,
            base.subagents.find((subagent) => subagent.id === event.payload.id),
          ),
        ),
      };
    case "provider-session.attached":
    case "provider-session.updated":
      return {
        ...base,
        providerSessions: upsertById(base.providerSessions, event.payload),
      };
    case "provider-session.detached":
      return {
        ...base,
        providerSessions: base.providerSessions.filter(
          (session) => session.id !== event.payload.providerSessionId,
        ),
      };
    case "provider-thread.updated":
      return {
        ...base,
        thread:
          event.payload.appThreadId === base.thread.id &&
          !isQueuedProviderThreadPlaceholder(event.payload)
            ? { ...base.thread, activeProviderThreadId: event.payload.id }
            : base.thread,
        providerThreads: upsertById(base.providerThreads, event.payload),
      };
    case "provider-turn.updated":
      return {
        ...base,
        providerTurns: upsertById(base.providerTurns, {
          ...event.payload,
          ...((event.payload.tokenUsage ??
            base.providerTurns.find((turn) => turn.id === event.payload.id)?.tokenUsage) ===
          undefined
            ? {}
            : {
                tokenUsage:
                  event.payload.tokenUsage ??
                  base.providerTurns.find((turn) => turn.id === event.payload.id)?.tokenUsage,
              }),
        }),
      };
    case "runtime-request.updated":
      return { ...base, runtimeRequests: upsertById(base.runtimeRequests, event.payload) };
    case "message.updated":
      return { ...base, messages: upsertById(base.messages, event.payload) };
    case "plan.updated":
      return { ...base, plans: upsertById(base.plans, event.payload) };
    case "turn-item.updated": {
      let payload = restoreTurnItemBodies(event.payload, latestBodies(projection));
      let itemIndex = projection.turnItems.length - 1;
      while (itemIndex >= 0 && projection.turnItems[itemIndex]!.id !== payload.id) {
        itemIndex -= 1;
      }
      const deferredWork =
        itemIndex === -1 ? undefined : projection.turnItems[itemIndex]?.deferredWork;
      if (deferredWork !== undefined) payload = { ...payload, deferredWork };
      if (
        partialTimeline &&
        itemIndex === -1 &&
        shouldDropMissingPartialTurnItem(projection, payload, latestLocalTurnOrdinal)
      ) {
        return projection;
      }
      const turnItems =
        itemIndex === -1
          ? [...projection.turnItems, payload]
          : (() => {
              const replaced = projection.turnItems.slice();
              replaced[itemIndex] = payload;
              return replaced;
            })();
      const next = { ...base, turnItems };
      const previous = itemIndex === -1 ? undefined : projection.turnItems[itemIndex];
      const visible =
        payload.type === "run_interrupt_request" || previous?.type === "run_interrupt_request"
          ? { ...next, visibleTurnItems: activeVisibleTurnItems(next) }
          : next;
      return {
        ...next,
        visibleTurnItems: isOrchestrationV2TurnItemVisible({
          item: payload,
          runs: next.runs,
          attempts: next.attempts,
          items: next.turnItems,
        })
          ? upsertVisibleTurnItem(visible, payload, partialTimeline, latestLocalTurnOrdinal)
          : removeVisibleItem(visible.visibleTurnItems, payload.id),
      };
    }
    case "checkpoint-scope.created":
      return { ...base, checkpointScopes: upsertById(base.checkpointScopes, event.payload) };
    case "checkpoint.captured":
      return { ...base, checkpoints: upsertById(base.checkpoints, event.payload) };
    case "checkpoint.rollback-requested":
      return base;
    case "context-handoff.updated":
      return { ...base, contextHandoffs: upsertById(base.contextHandoffs, event.payload) };
    case "context-transfer.created":
    case "context-transfer.updated":
      return { ...base, contextTransfers: upsertById(base.contextTransfers, event.payload) };
  }
}

export interface ThreadStreamState {
  readonly projection: OrchestrationV2ThreadProjection | null;
  readonly sequence: number;
  readonly synchronized: boolean;
  readonly partial: { readonly latestLocalTurnOrdinal: number | null } | null;
  readonly historyCursor: string | null;
}

export const initialThreadStreamState: ThreadStreamState = {
  projection: null,
  sequence: 0,
  synchronized: false,
  partial: null,
  historyCursor: null,
};

function replaceProjectionArrayItem<T>(
  items: ReadonlyArray<T>,
  index: number,
  item: T,
): ReadonlyArray<T> {
  const next = items.slice();
  next[index] = item;
  return next;
}

function applyTurnItemTextDelta(
  projection: OrchestrationV2ThreadProjection,
  input: {
    readonly id: TurnItemId;
    readonly expectedType: "any" | "assistant_message" | "proposed_plan";
    readonly expectedRecordId?: MessageId | PlanId;
    readonly offset: number;
    readonly chunk: string;
    readonly occurredAt: DateTime.Utc;
    readonly updatedAt: DateTime.Utc;
    readonly done?: true;
  },
  options?: ApplyOrchestrationV2ProjectionEventOptions,
): OrchestrationV2ThreadProjection | null {
  let itemIndex = projection.turnItems.length - 1;
  while (itemIndex >= 0 && projection.turnItems[itemIndex]!.id !== input.id) {
    itemIndex -= 1;
  }
  if (itemIndex === -1) return null;
  const existing = projection.turnItems[itemIndex]!;
  if (
    existing.type !== "assistant_message" &&
    existing.type !== "reasoning" &&
    existing.type !== "proposed_plan"
  ) {
    return null;
  }
  if (input.expectedType !== "any" && existing.type !== input.expectedType) {
    return null;
  }
  if (
    input.expectedType === "assistant_message" &&
    existing.type === "assistant_message" &&
    existing.messageId !== input.expectedRecordId
  ) {
    return null;
  }
  if (
    input.expectedType === "proposed_plan" &&
    existing.type === "proposed_plan" &&
    existing.planId !== input.expectedRecordId
  ) {
    return null;
  }
  if (!existing.streaming || existing.status !== "running") return null;

  const previousText = existing.type === "proposed_plan" ? existing.markdown : existing.text;
  if (previousText.length !== input.offset) return null;

  const nextText = `${previousText}${input.chunk}`;
  const nextStatus = input.done === true ? ("completed" as const) : existing.status;
  const nextStreaming = input.done === true ? false : existing.streaming;
  const nextCompletedAt = input.done === true ? input.updatedAt : existing.completedAt;
  const nextItem: OrchestrationV2TurnItem =
    existing.type === "proposed_plan"
      ? {
          ...existing,
          status: nextStatus,
          streaming: nextStreaming,
          completedAt: nextCompletedAt,
          markdown: nextText,
          updatedAt: input.updatedAt,
        }
      : {
          ...existing,
          status: nextStatus,
          streaming: nextStreaming,
          completedAt: nextCompletedAt,
          text: nextText,
          updatedAt: input.updatedAt,
        };

  const partialTimeline = options?.partialTimeline === true;
  const latestLocalTurnOrdinal = options?.latestLocalTurnOrdinal;
  const turnItems = replaceProjectionArrayItem(projection.turnItems, itemIndex, nextItem);
  const next = { ...projection, updatedAt: input.occurredAt, turnItems };
  return {
    ...next,
    visibleTurnItems: isOrchestrationV2TurnItemVisible({
      item: nextItem,
      runs: next.runs,
      attempts: next.attempts,
      items: next.turnItems,
    })
      ? upsertVisibleTurnItem(next, nextItem, partialTimeline, latestLocalTurnOrdinal)
      : removeVisibleItem(next.visibleTurnItems, nextItem.id),
  };
}

/** Returns null when the delta's base record or offset does not match so callers can resync. */
export function applyOrchestrationV2ThreadTextDelta(
  projection: OrchestrationV2ThreadProjection | null,
  delta: OrchestrationV2ThreadTextDelta,
  options?: ApplyOrchestrationV2ProjectionEventOptions,
): OrchestrationV2ThreadProjection | null {
  if (projection === null) return null;
  switch (delta.target) {
    case "message": {
      let messageIndex = projection.messages.length - 1;
      while (messageIndex >= 0 && projection.messages[messageIndex]!.id !== delta.id) {
        messageIndex -= 1;
      }
      if (messageIndex === -1) return null;
      const existing = projection.messages[messageIndex]!;
      if (!existing.streaming || existing.text.length !== delta.offset) return null;
      const messageUpdatedAt = delta.updatedAt ?? delta.occurredAt;
      const nextMessage = {
        ...existing,
        text: `${existing.text}${delta.chunk}`,
        updatedAt: messageUpdatedAt,
        streaming: delta.done === true ? false : existing.streaming,
      };
      const messages = replaceProjectionArrayItem(projection.messages, messageIndex, nextMessage);
      const nextProjection: OrchestrationV2ThreadProjection = {
        ...projection,
        updatedAt: delta.occurredAt,
        messages,
      };
      if (delta.mirrorItemId === undefined) return nextProjection;
      return applyTurnItemTextDelta(
        nextProjection,
        {
          id: delta.mirrorItemId,
          expectedType: "assistant_message",
          expectedRecordId: delta.id,
          offset: delta.offset,
          chunk: delta.chunk,
          occurredAt: delta.occurredAt,
          updatedAt: delta.mirrorUpdatedAt ?? messageUpdatedAt,
          ...(delta.done === true ? { done: true as const } : {}),
        },
        options,
      );
    }
    case "turn-item":
      return applyTurnItemTextDelta(
        projection,
        {
          id: delta.id,
          expectedType: "any",
          offset: delta.offset,
          chunk: delta.chunk,
          occurredAt: delta.occurredAt,
          updatedAt: delta.updatedAt ?? delta.occurredAt,
          ...(delta.done === true ? { done: true as const } : {}),
        },
        options,
      );
    case "plan": {
      let planIndex = projection.plans.length - 1;
      while (planIndex >= 0 && projection.plans[planIndex]!.id !== delta.id) {
        planIndex -= 1;
      }
      if (planIndex === -1) return null;
      const existing = projection.plans[planIndex]!;
      if (
        existing.kind !== "proposed_plan" ||
        (existing.status !== "draft" && existing.status !== "active") ||
        existing.markdown.length !== delta.offset
      ) {
        return null;
      }
      const nextPlan = {
        ...existing,
        markdown: `${existing.markdown}${delta.chunk}`,
      };
      const plans = replaceProjectionArrayItem(projection.plans, planIndex, nextPlan);
      const nextProjection: OrchestrationV2ThreadProjection = {
        ...projection,
        updatedAt: delta.occurredAt,
        plans,
      };
      if (delta.mirrorItemId === undefined) return nextProjection;
      return applyTurnItemTextDelta(
        nextProjection,
        {
          id: delta.mirrorItemId,
          expectedType: "proposed_plan",
          expectedRecordId: delta.id,
          offset: delta.offset,
          chunk: delta.chunk,
          occurredAt: delta.occurredAt,
          updatedAt: delta.mirrorUpdatedAt ?? delta.occurredAt,
        },
        options,
      );
    }
  }
}

export function applyThreadStreamItem(
  state: ThreadStreamState,
  item: OrchestrationV2ThreadStreamItem,
): ThreadStreamState {
  if (item.kind === "locations-changed") return state;
  if (item.kind === "snapshot") {
    return {
      projection: boundedSnapshotProjection(item),
      sequence: item.snapshotSequence,
      synchronized: state.synchronized,
      partial:
        item.hasMoreHistory === true || (item.historyCursor ?? null) !== null
          ? { latestLocalTurnOrdinal: item.latestLocalTurnOrdinal ?? null }
          : null,
      historyCursor: item.hasMoreHistory === true ? (item.historyCursor ?? null) : null,
    };
  }
  if (item.kind === "synchronized") {
    return state.synchronized ? state : { ...state, synchronized: true };
  }
  if (item.sequence <= state.sequence) return state;
  if (item.kind === "unknown-event") return { ...state, sequence: item.sequence };
  if (item.kind === "text-delta") {
    const projection = applyOrchestrationV2ThreadTextDelta(
      state.projection,
      item,
      state.partial === null ? undefined : { partialTimeline: true, ...state.partial },
    );
    if (projection === null) return state;
    return {
      ...state,
      projection,
      sequence: item.sequence,
    };
  }
  const projection =
    applyOrchestrationV2ProjectionEvent(
      state.projection,
      item.event,
      state.partial === null ? undefined : { partialTimeline: true, ...state.partial },
    ) ?? state.projection;
  const turnItem = item.event.type === "turn-item.updated" ? item.event.payload : null;
  const watermark = state.partial?.latestLocalTurnOrdinal ?? null;
  return {
    ...state,
    projection,
    sequence: item.sequence,
    partial:
      state.partial !== null &&
      turnItem !== null &&
      (watermark === null || turnItem.ordinal > watermark)
        ? { latestLocalTurnOrdinal: turnItem.ordinal }
        : state.partial,
  };
}

function projectedItemKey(row: OrchestrationV2ProjectedTurnItem): string {
  return `${row.sourceThreadId}:${row.sourceItemId}`;
}

export function mergeOlderHistoryIntoProjection(
  projection: OrchestrationV2ThreadProjection,
  olderItems: ReadonlyArray<OrchestrationV2ProjectedTurnItem>,
): OrchestrationV2ThreadProjection {
  if (olderItems.length === 0) return projection;
  const existingKeys = new Set(projection.visibleTurnItems.map(projectedItemKey));
  const turnItemById = new Map(projection.turnItems.map((item) => [String(item.id), item]));
  const fresh: Array<OrchestrationV2ProjectedTurnItem> = [];
  for (const row of olderItems) {
    const key = projectedItemKey(row);
    if (existingKeys.has(key)) continue;
    existingKeys.add(key);
    fresh.push(row);
    if (
      (row.visibility === "local" || row.sourceThreadId === projection.thread.id) &&
      !turnItemById.has(String(row.sourceItemId))
    ) {
      turnItemById.set(String(row.sourceItemId), row.item);
    }
  }
  if (fresh.length === 0) return projection;
  const merged = [...fresh, ...projection.visibleTurnItems].sort(
    (left, right) => left.item.ordinal - right.item.ordinal,
  );
  return {
    ...projection,
    turnItems: [...turnItemById.values()],
    visibleTurnItems: renumberVisibleItems(merged),
  };
}

export function mergeOlderSubagentsIntoProjection(
  projection: OrchestrationV2ThreadProjection,
  olderSubagents: ReadonlyArray<OrchestrationV2Subagent> | undefined,
): OrchestrationV2ThreadProjection {
  const held = new Set(projection.subagents.map((agent) => agent.id));
  const added = olderSubagents?.filter((agent) => !held.has(agent.id)) ?? [];
  if (added.length === 0) return projection;
  return { ...projection, subagents: [...added, ...projection.subagents] };
}

export function applyThreadHistoryPage(
  state: ThreadStreamState,
  cursor: string,
  page: OrchestrationV2ThreadHistoryPage,
): ThreadStreamState {
  if (state.projection === null || state.historyCursor !== cursor) return state;
  return {
    ...state,
    projection: mergeOlderSubagentsIntoProjection(
      mergeOlderHistoryIntoProjection(state.projection, page.items),
      page.subagents,
    ),
    historyCursor: page.hasMoreHistory ? page.nextCursor : null,
  };
}

export interface ConversationMessageView {
  readonly applicationEvent?: OrchestrationV2ConversationMessage["applicationEvent"];
  readonly reaction?: ReactionEmoji | undefined;
  readonly messageId: MessageId;
  readonly turnItemId: TurnItemId | null;
  readonly runId: RunId | null;
  readonly role: OrchestrationV2ConversationMessage["role"];
  readonly text: string;
  readonly streaming: boolean;
  readonly createdAt: OrchestrationV2ConversationMessage["createdAt"];
  readonly updatedAt: OrchestrationV2ConversationMessage["updatedAt"];
}

export interface MessageContextResult {
  readonly thread: OrchestrationV2AppThread;
  readonly target: ConversationMessageView;
  readonly before: ReadonlyArray<ConversationMessageView>;
  readonly after: ReadonlyArray<ConversationMessageView>;
  readonly messages: ReadonlyArray<ConversationMessageView>;
  readonly targetIndex: number;
  readonly totalMessages: number;
}

export function extractConversationMessages(
  projection: OrchestrationV2ThreadProjection,
): ReadonlyArray<ConversationMessageView> {
  const itemByMessageId = new Map<
    MessageId,
    { id: TurnItemId; reaction?: ReactionEmoji | undefined }
  >();
  for (const row of projection.visibleTurnItems) {
    if (row.item.type === "user_message" || row.item.type === "assistant_message") {
      itemByMessageId.set(row.item.messageId, {
        id: row.sourceItemId,
        reaction: row.item.reaction,
      });
    }
  }
  const fromMessages = projection.messages.map((message) => ({
    ...(message.applicationEvent ? { applicationEvent: message.applicationEvent } : {}),
    messageId: message.id,
    turnItemId: itemByMessageId.get(message.id)?.id ?? null,
    reaction: itemByMessageId.get(message.id)?.reaction,
    runId: message.runId,
    role: message.role,
    text: message.text,
    streaming: message.streaming,
    createdAt: message.createdAt,
    updatedAt: message.updatedAt,
  }));
  if (fromMessages.length > 0) {
    return fromMessages;
  }
  const fromVisible: Array<ConversationMessageView> = [];
  for (const row of projection.visibleTurnItems) {
    if (row.item.type === "user_message" || row.item.type === "assistant_message") {
      fromVisible.push({
        messageId: row.item.messageId,
        turnItemId: row.sourceItemId,
        reaction: row.item.reaction,
        runId: row.item.runId,
        role: row.item.type === "user_message" ? "user" : "assistant",
        text: row.item.text,
        streaming: row.item.status === "running",
        createdAt: row.item.startedAt ?? row.item.updatedAt,
        updatedAt: row.item.updatedAt,
      });
    }
  }
  return fromVisible;
}

export function sliceMessageContext(
  projection: OrchestrationV2ThreadProjection,
  options: {
    readonly messageId?: MessageId;
    readonly turnItemId?: TurnItemId;
    readonly before?: number;
    readonly after?: number;
  },
): MessageContextResult | null {
  const all = extractConversationMessages(projection);
  if (all.length === 0) return null;
  let targetIndex = -1;
  if (options.messageId !== undefined) {
    targetIndex = all.findIndex((message) => Equal.equals(message.messageId, options.messageId));
  } else if (options.turnItemId !== undefined) {
    targetIndex = all.findIndex((message) => Equal.equals(message.turnItemId, options.turnItemId));
  } else {
    targetIndex = all.length - 1;
  }
  if (targetIndex === -1) return null;
  const beforeCount = Math.max(0, options.before ?? 3);
  const afterCount = Math.max(0, options.after ?? 3);
  const start = Math.max(0, targetIndex - beforeCount);
  const end = Math.min(all.length, targetIndex + afterCount + 1);
  const target = all[targetIndex]!;
  const before = all.slice(start, targetIndex);
  const after = all.slice(targetIndex + 1, end);
  return {
    thread: projection.thread,
    target,
    before,
    after,
    messages: all.slice(start, end),
    targetIndex,
    totalMessages: all.length,
  };
}
