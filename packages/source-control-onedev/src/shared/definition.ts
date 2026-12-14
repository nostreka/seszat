/**
 * OneDev's client definition. Browser- and React Native-safe.
 *
 * @module source-control-onedev/shared/definition
 */
import { SourceControlProviderKind, type PullRequestAction } from "@seszat/contracts";
import {
  changeRequestUrlBelow,
  defineSourceControl,
  parseChangeRequestPath,
  parseGitRemoteHost,
  projectChangeRequestHost,
  remoteWebOrigin,
  type ChangeRequestHostIdentity,
  isChangeRequestInProjectRepository,
  isChangeRequestOnProjectHost,
} from "@seszat/source-control-core/shared/definition";

const CHECKOUT_COMMAND = /^tod\s+pr\s+checkout\s+(.+)$/i;
const CHANGE_REQUEST_REFERENCE =
  /^https?:\/\/[^/\s]+\/(?:[^/\s]+\/)*[^/\s]+\/~pulls\/(\d+)(?:[/?#].*)?$/i;

const KIND = SourceControlProviderKind.make("onedev");

function changeRequestHost(identity: ChangeRequestHostIdentity): string {
  try {
    const remote = new URL(identity?.locator?.remoteUrl ?? "");
    if (remote.protocol === "http:" || remote.protocol === "https:")
      return remote.host.toLowerCase();
  } catch {
    // SSH remotes do not specify the web server's port.
  }
  return projectChangeRequestHost(identity, KIND);
}

/** Self-hosted OneDev identity comes from server settings, never a hostname guess. */
export function recognizeOneDevRemote(remoteUrl: string, serverUrl: string | undefined) {
  const remote = parseGitRemoteHost(remoteUrl);
  const server = serverUrl === undefined ? null : parseGitRemoteHost(serverUrl);
  if (remote === null || server === null) return null;
  const matches = /^https?:\/\//iu.test(remoteUrl.trim())
    ? remote.host === server.host
    : remote.hostname === server.hostname;
  if (!matches) return null;
  return { kind: KIND, name: "OneDev", baseUrl: serverUrl!.replace(/\/+$/u, "") };
}

export const definition = defineSourceControl({
  kind: KIND,
  label: "OneDev",
  pickerLabel: "OneDev",
  icon: {
    viewBox: "0 0 24 24",
    paths: [
      {
        d: "M18 15v3a3 3 0 0 1-3 3H9a3 3 0 0 1-3-3v-3m12-6V6a3 3 0 0 0-3-3H9a3 3 0 0 0-3 3v3m2 3h8m-3-3 3 3-3 3",
        stroke: "currentColor",
        strokeWidth: 1.8,
      },
    ],
  },
  changeRequest: {
    shortLabel: "PR",
    shortLabelWithArticle: "a PR",
    singular: "pull request",
    plural: "pull requests",
  },
  repositoryPathHint: "project/path",
  // OneDev is self-hosted; the server names its instance through server settings.
  publicHost: null,
  publishDescription: "Your OneDev server",
  publishHost: (signedInHost) => signedInHost ?? "your server",
  // `tod` cannot create OneDev projects, so publishing a new repository is unavailable.
  newRepositoryOwner: () => null,
  defaultCloneTransport: "ssh",
  changeRequestUrl: ({ host, repository, number, remoteUrl, webUrl }) =>
    webUrl
      ? changeRequestUrlBelow(webUrl, `~pulls/${number}`)
      : `${remoteWebOrigin(host, remoteUrl)}/${repository}/~pulls/${number}`,
  parseChangeRequestUrl: (url) => {
    const link = parseChangeRequestPath(url, /^\/([^/]+(?:\/[^/]+)*)\/~pulls\/(\d+)(?:\/|$)/u);
    return link === null
      ? null
      : { ...link, host: url.host.toLowerCase(), authority: url.host.toLowerCase() };
  },
  changeRequestUrlFromReferenceAutolink: () => null,
  // Seszat reads OneDev pull requests; review actions stay in OneDev itself.
  changeRequestActions: new Set<PullRequestAction>(),
  checkoutCommand: ({ number }) => `tod pr checkout ${number}`,
  authorProfileUrl: () => null,
  reviewSummaryRequired: () => false,
  checkoutCommandArgument: (input) => CHECKOUT_COMMAND.exec(input)?.[1]?.trim() ?? null,
  isChangeRequestReference: (url) => CHANGE_REQUEST_REFERENCE.test(url),
  // OneDev servers are addressed with their port, so two on one hostname stay apart.
  changeRequestHost,
  checkoutChangeRequestHost: () => null,
  isChangeRequestInRepository: (identity, link) =>
    isChangeRequestInProjectRepository(changeRequestHost(identity), identity, link),
  canReadChangeRequestOnHost: (identity, link) =>
    isChangeRequestOnProjectHost(changeRequestHost(identity), identity, link),
  recognizeRemote: () => null,
  changeRequestCloseCommand: /\btod\s+pr\s+(?:merge|close)\b/u,
  changeRequestCreateCommand: /\btod\s+pr\s+create\b/u,
});
