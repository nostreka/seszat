import * as Effect from "effect/Effect";

import {
  SourceControlProviderError,
  SourceControlProviderKind,
  type ChangeRequest,
} from "@seszat/contracts";

import * as OneDevCli from "./OneDevCli.ts";
import * as SourceControlProvider from "@seszat/source-control-core/server/SourceControlProvider";
import {
  combinedAuthOutput,
  firstSafeAuthLine,
  providerAuth,
  type SourceControlCliDiscoverySpec,
} from "@seszat/source-control-core/server/discovery";

function toChangeRequest(summary: OneDevCli.OneDevPullRequestSummary): ChangeRequest {
  return {
    provider: SourceControlProviderKind.make("onedev"),
    number: summary.number,
    title: summary.title,
    url: summary.url,
    baseRefName: summary.baseRefName,
    headRefName: summary.headRefName,
    state: summary.state,
    updatedAt: summary.updatedAt,
    ...(summary.sourceProject && summary.targetProject
      ? {
          isCrossRepository: summary.sourceProject !== summary.targetProject,
          headRepositoryNameWithOwner: summary.sourceProject,
        }
      : {}),
  };
}

export const makeDiscovery = Effect.gen(function* () {
  const cli = yield* OneDevCli.OneDevCli;
  return {
    type: "cli",
    kind: SourceControlProviderKind.make("onedev"),
    label: "OneDev",
    executable: "tod",
    versionArgs: ["version"],
    authArgs: ["get-login-name"],
    environment: cli.environment,
    parseAuth: (input) => {
      const output = combinedAuthOutput(input);
      const account = firstSafeAuthLine(output);
      if (input.exitCode === 0 && account) {
        return providerAuth({ status: "authenticated", account });
      }
      return providerAuth({
        status: "unauthenticated",
        detail: account ?? "OneDev authentication is missing.",
      });
    },
    installHint: "Install `tod` and provide its OneDev access token.",
  } satisfies SourceControlCliDiscoverySpec;
});

export const make = Effect.gen(function* () {
  const cli = yield* OneDevCli.OneDevCli;

  const fail =
    (operation: string, input: { readonly cwd: string }) => (error: OneDevCli.OneDevCliError) =>
      new SourceControlProviderError({
        provider: SourceControlProviderKind.make("onedev"),
        operation,
        command: error.command,
        cwd: input.cwd,
        detail: error.detail,
        cause: error,
      });

  return SourceControlProvider.SourceControlProvider.of({
    kind: SourceControlProviderKind.make("onedev"),
    listChangeRequests: Effect.fn("OneDevSourceControlProvider.listChangeRequests")((input) => {
      const source = SourceControlProvider.sourceControlRefFromInput(input);
      return cli
        .listPullRequests({
          cwd: input.cwd,
          headSelector: SourceControlProvider.sourceBranch(input),
          ...(source ? { source } : {}),
          state: input.state,
          ...(input.limit !== undefined ? { limit: input.limit } : {}),
        })
        .pipe(
          Effect.map((items) => items.map(toChangeRequest)),
          Effect.mapError(fail("listChangeRequests", input)),
        );
    }),
    getChangeRequest: Effect.fn("OneDevSourceControlProvider.getChangeRequest")((input) =>
      cli
        .getPullRequest(input)
        .pipe(Effect.map(toChangeRequest), Effect.mapError(fail("getChangeRequest", input))),
    ),
    createChangeRequest: Effect.fn("OneDevSourceControlProvider.createChangeRequest")((input) => {
      const source = SourceControlProvider.sourceControlRefFromInput(input);
      return cli
        .createPullRequest({
          cwd: input.cwd,
          baseBranch: input.baseRefName,
          headSelector: SourceControlProvider.sourceBranch(input),
          ...(source ? { source } : {}),
          ...(input.target ? { target: input.target } : {}),
          title: input.title,
          bodyFile: input.bodyFile,
        })
        .pipe(Effect.mapError(fail("createChangeRequest", input)));
    }),
    getRepositoryCloneUrls: Effect.fn("OneDevSourceControlProvider.getRepositoryCloneUrls")(
      (input) =>
        cli
          .getRepository(input)
          .pipe(
            Effect.flatMap(cli.cloneUrls),
            Effect.mapError(fail("getRepositoryCloneUrls", input)),
          ),
    ),
    createRepository: Effect.fn("OneDevSourceControlProvider.createRepository")((input) =>
      Effect.fail(
        new SourceControlProviderError({
          provider: SourceControlProviderKind.make("onedev"),
          operation: "createRepository",
          cwd: input.cwd,
          repository: SourceControlProvider.transportSafeSourceControlErrorValue(input.repository),
          detail: "`tod` cannot create OneDev projects.",
        }),
      ),
    ),
    getDefaultBranch: Effect.fn("OneDevSourceControlProvider.getDefaultBranch")((input) =>
      cli.getCurrentRepository(input).pipe(
        Effect.map((repository) => repository.defaultBranch),
        Effect.mapError(fail("getDefaultBranch", input)),
      ),
    ),
    checkoutChangeRequest: Effect.fn("OneDevSourceControlProvider.checkoutChangeRequest")((input) =>
      cli.checkoutPullRequest(input).pipe(Effect.mapError(fail("checkoutChangeRequest", input))),
    ),
  });
});
