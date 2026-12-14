import * as AzureDevOps from "@seszat/source-control-azure-devops/shared/definition";
import * as Bitbucket from "@seszat/source-control-bitbucket/shared/definition";
import { makeSourceControlDefinitionRegistry } from "@seszat/source-control-core/shared/definition";
import * as CursorOrigin from "@seszat/source-control-cursor-origin/shared/definition";
import * as Forgejo from "@seszat/source-control-forgejo/shared/definition";
import * as GitCafe from "@seszat/source-control-gitcafe/shared/definition";
import * as GitHub from "@seszat/source-control-github/shared/definition";
import * as OneDev from "@seszat/source-control-onedev/shared/definition";
import * as GitLab from "@seszat/source-control-gitlab/shared/definition";
import * as TanStackSource from "@seszat/source-control-tanstack-source/shared/definition";

export { canonicalizePullRequestUrl as canonicalizeGitCafePullRequestUrl } from "@seszat/source-control-gitcafe/shared/definition";

/**
 * GitHub comes first as the client default for unknown hosts. GitCafe, TanStack Source and Origin
 * claim URLs first: GitHub and Forgejo accept the same routes on any hostname. GitLab's `/-/` routes
 * claim before GitHub's, which a nested project path can also match. TanStack Source is a
 * private beta: every reader knows its URLs, and only a server with its flag on offers the forge.
 */
export const builtInSourceControlDefinitions = makeSourceControlDefinitionRegistry(
  [
    GitHub.definition,
    CursorOrigin.definition,
    GitLab.definition,
    GitCafe.definition,
    TanStackSource.definition,
    Forgejo.definition,
    Bitbucket.definition,
    AzureDevOps.definition,
    OneDev.definition,
  ],
  {
    claimChangeRequestUrlsFirst: [
      GitCafe.definition.kind,
      TanStackSource.definition.kind,
      CursorOrigin.definition.kind,
      AzureDevOps.definition.kind,
      GitLab.definition.kind,
    ],
    recognizeRemotesIn: [
      GitCafe.definition.kind,
      TanStackSource.definition.kind,
      CursorOrigin.definition.kind,
      Forgejo.definition.kind,
      GitHub.definition.kind,
      GitLab.definition.kind,
      AzureDevOps.definition.kind,
      Bitbucket.definition.kind,
    ],
  },
);
