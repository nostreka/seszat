import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { EnvironmentId, LocationId, type SourceLocation, ThreadId } from "@seszat/contracts";
import * as HostProcess from "@seszat/shared/HostProcess";
import { OneDevCli } from "@seszat/source-control-onedev/server/OneDevCli";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { ProjectionStoreV2 } from "../orchestration-v2/ProjectionStore.ts";
import { SourceHistoryReader } from "../sourceRecording/SourceHistoryReader.ts";
import {
  SourceLocationStore,
  type StoredSourceLocation,
} from "../sourceRecording/SourceLocationStore.ts";
import { SourceRecordingService } from "../sourceRecording/SourceRecordingService.ts";
import { ConversationChangesService, layer } from "./ConversationChangesService.ts";

const threadId = ThreadId.make("thread:changes-identity-grouping");
const environmentId = EnvironmentId.make("env-test");

const makeStoredLocation = (input: {
  readonly id: string;
  readonly cwd: string;
  readonly gitDirectory: string;
  readonly gitCommonDirectory: string;
  readonly gitCommonDirectoryIdentity: string;
  readonly state?: StoredSourceLocation["health"]["state"];
}): StoredSourceLocation => {
  const location: SourceLocation = {
    id: LocationId.make(input.id),
    environmentId,
    cwd: input.cwd,
    directoryIdentity: `dir:${input.id}`,
    kind: "git-worktree",
    gitDirectory: input.gitDirectory,
    gitCommonDirectory: input.gitCommonDirectory,
    gitCommonDirectoryIdentity: input.gitCommonDirectoryIdentity,
    registeredAt: "2026-12-20T00:00:00.000Z",
  };
  return {
    location,
    releasePending: false,
    health: {
      locationId: location.id,
      state: input.state ?? "ready",
      hasCoverageGaps: false,
      checkedAt: "2026-12-20T00:00:00.000Z",
      error: null,
    },
  };
};

const readChanges = (platform: NodeJS.Platform, locations: ReadonlyArray<StoredSourceLocation>) => {
  const byId = new Map(locations.map((item) => [item.location.id, item]));
  const serviceLayer = layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        Layer.mock(SourceRecordingService)({
          list: () => Effect.succeed(locations),
          read: (input) => {
            const stored = byId.get(input.locationId)!;
            return Effect.succeed({
              location: stored.location,
              health: stored.health,
              events: [],
              nextAfterSequence: 0,
            } as never);
          },
        }),
        Layer.mock(SourceLocationStore)({
          latestObservations: () => Effect.succeed({ latestHead: null, latestSnapshot: null }),
        }),
        Layer.mock(SourceHistoryReader)({
          origin: () => Effect.succeed(null),
          inspect: () =>
            Effect.succeed({
              headCommit: null,
              targetCommit: null,
              ranges: [],
              ancestry: [],
            } as never),
        }),
        Layer.mock(ProjectionStoreV2)({
          readShellSnapshot: () =>
            Effect.succeed(Effect.succeed({ threads: [], archivedThreads: [] } as never)),
        }),
        Layer.mock(OneDevCli)({
          environment: Effect.succeed({}),
        }),
        NodeServices.layer,
      ),
    ),
  );
  return Effect.flatMap(ConversationChangesService, (changes) => changes.read({ threadId })).pipe(
    Effect.provide(serviceLayer),
    Effect.provideService(HostProcess.Platform, platform),
  );
};

it.effect(
  "groups a repository and worktree across Btrfs legacy-to-volume identity transition while keeping distinct repositories separate",
  () =>
    Effect.gen(function* () {
      const legacyRepo = makeStoredLocation({
        id: "location:repo-legacy",
        cwd: "/repos/app",
        gitDirectory: "/repos/app/.git",
        gitCommonDirectory: "/repos/app/.git",
        gitCommonDirectoryIdentity: "42:12345:1700000000000",
        state: "read-only",
      });
      const btrfsWorktree = makeStoredLocation({
        id: "location:worktree-btrfs",
        cwd: "/worktrees/app-1",
        gitDirectory: "/repos/app/.git/worktrees/app-1",
        gitCommonDirectory: "/repos/app/.git",
        gitCommonDirectoryIdentity: "btrfs-9f8e7d6c:12345:1700000000000",
      });
      const otherVolumeSamePath = makeStoredLocation({
        id: "location:other-btrfs-volume",
        cwd: "/worktrees/app-other-vol",
        gitDirectory: "/repos/app/.git/worktrees/app-other-vol",
        gitCommonDirectory: "/repos/app/.git",
        gitCommonDirectoryIdentity: "btrfs-deadbeef:12345:1700000000000",
      });
      const replacedRepoSamePath = makeStoredLocation({
        id: "location:replaced-repo",
        cwd: "/worktrees/app-replaced",
        gitDirectory: "/repos/app/.git/worktrees/app-replaced",
        gitCommonDirectory: "/repos/app/.git",
        gitCommonDirectoryIdentity: "btrfs-9f8e7d6c:99999:1700000099999",
      });
      const nonAnonymousLinux = makeStoredLocation({
        id: "location:non-anonymous-ext4",
        cwd: "/worktrees/app-ext4",
        gitDirectory: "/repos/app/.git/worktrees/app-ext4",
        gitCommonDirectory: "/repos/app/.git",
        gitCommonDirectoryIdentity: "64769:12345:1700000000000",
      });
      const separateCheckout = makeStoredLocation({
        id: "location:other-checkout",
        cwd: "/repos/other",
        gitDirectory: "/repos/other/.git",
        gitCommonDirectory: "/repos/other/.git",
        gitCommonDirectoryIdentity: "btrfs-9f8e7d6c:12345:1700000000000",
      });

      const result = yield* readChanges("linux", [
        legacyRepo,
        btrfsWorktree,
        otherVolumeSamePath,
        replacedRepoSamePath,
        nonAnonymousLinux,
        separateCheckout,
      ]);

      expect(result.repositories).toHaveLength(5);
      expect(result.repositories[0]!.id).toBe("btrfs-9f8e7d6c:12345:1700000000000");
      expect(result.repositories[0]!.locations.map((loc) => loc.locationId)).toEqual([
        legacyRepo.location.id,
        btrfsWorktree.location.id,
      ]);
      expect(
        result.repositories.slice(1).map((repo) => repo.locations.map((loc) => loc.locationId)),
      ).toEqual([
        [otherVolumeSamePath.location.id],
        [replacedRepoSamePath.location.id],
        [nonAnonymousLinux.location.id],
        [separateCheckout.location.id],
      ]);

      // Symmetric order: btrfs-<vol> listed before legacy anonymous record produces the same group.
      const reversed = yield* readChanges("linux", [btrfsWorktree, legacyRepo]);
      expect(reversed.repositories).toHaveLength(1);
      expect(reversed.repositories[0]!.id).toBe("btrfs-9f8e7d6c:12345:1700000000000");
      expect(reversed.repositories[0]!.locations.map((loc) => loc.locationId)).toEqual([
        btrfsWorktree.location.id,
        legacyRepo.location.id,
      ]);
    }),
);

it.effect(
  "groups a repository and worktree on APFS after st_dev renumbering while separating distinct paths and replaced repos",
  () =>
    Effect.gen(function* () {
      const preRebootRepo = makeStoredLocation({
        id: "location:apfs-repo",
        cwd: "/repos/app",
        gitDirectory: "/repos/app/.git",
        gitCommonDirectory: "/repos/app/.git",
        gitCommonDirectoryIdentity: "16777234:12345:1700000000000",
        state: "read-only",
      });
      const postRebootWorktree = makeStoredLocation({
        id: "location:apfs-worktree",
        cwd: "/worktrees/app-1",
        gitDirectory: "/repos/app/.git/worktrees/app-1",
        gitCommonDirectory: "/repos/app/.git",
        gitCommonDirectoryIdentity: "16777235:12345:1700000000000",
      });
      const separateCheckout = makeStoredLocation({
        id: "location:apfs-other-checkout",
        cwd: "/repos/other",
        gitDirectory: "/repos/other/.git",
        gitCommonDirectory: "/repos/other/.git",
        gitCommonDirectoryIdentity: "16777235:12345:1700000000000",
      });
      const replacedRepo = makeStoredLocation({
        id: "location:apfs-replaced",
        cwd: "/worktrees/app-replaced",
        gitDirectory: "/repos/app/.git/worktrees/app-replaced",
        gitCommonDirectory: "/repos/app/.git",
        gitCommonDirectoryIdentity: "16777235:99999:1700000099999",
      });

      const result = yield* readChanges("darwin", [
        preRebootRepo,
        postRebootWorktree,
        separateCheckout,
        replacedRepo,
      ]);

      expect(result.repositories).toHaveLength(3);
      expect(result.repositories[0]!.locations.map((loc) => loc.locationId)).toEqual([
        preRebootRepo.location.id,
        postRebootWorktree.location.id,
      ]);
      expect(
        result.repositories.slice(1).map((repo) => repo.locations.map((loc) => loc.locationId)),
      ).toEqual([[separateCheckout.location.id], [replacedRepo.location.id]]);
    }),
);
