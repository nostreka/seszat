import * as NodeOS from "node:os";

import * as Config from "effect/Config";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Match from "effect/Match";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import type * as DateTime from "effect/DateTime";

import { TrimmedNonEmptyString, type VcsError } from "@seszat/contracts";

import * as SourceControlHost from "@seszat/source-control-core/server/SourceControlHost";
import type * as SourceControlProvider from "@seszat/source-control-core/server/SourceControlProvider";

const DEFAULT_TIMEOUT_MS = 30_000;

/**
 * `tod` reads its token only from the environment or its own config, so a token file is read here.
 * Agents inherit the variable, so it is not the ONEDEV_ACCESS_TOKEN_FILE that OneDev tools read.
 */
const accessTokenFile = Config.String("ONEDEV_TOKEN_FILE").pipe(Config.option, Effect.orDie);
const accessToken = Config.String("ONEDEV_ACCESS_TOKEN").pipe(Config.option, Effect.orDie);

const classifyFailure = (stderr: string) =>
  /missing setting 'access-token'/iu.test(stderr) ? ("authentication" as const) : null;

export function normalizeOneDevServerUrl(value: string): string {
  return value.trim().replace(/\/$/u, "");
}

const errorFields = {
  operation: Schema.String,
  command: Schema.Literals(["tod", "git"]),
  cwd: Schema.String,
  detail: Schema.String,
  reason: Schema.Literals(["missing-tool", "unauthenticated", "failed"]),
  cause: Schema.optional(Schema.Defect()),
};

export class OneDevCliError extends Schema.TaggedError<OneDevCliError>()(
  "OneDevCliError",
  errorFields,
) {
  override get message(): string {
    return `OneDev CLI failed in ${this.operation}: ${this.detail}`;
  }
}
const isOneDevCliError = Schema.is(OneDevCliError);

export interface OneDevPullRequestSummary {
  readonly number: number;
  readonly title: string;
  readonly description: string;
  readonly url: string;
  readonly baseRefName: string;
  readonly headRefName: string;
  readonly state: "open" | "closed" | "merged";
  readonly author: string | null;
  readonly sourceProject: string | null;
  readonly targetProject: string | null;
  readonly createdAt: Option.Option<DateTime.Utc>;
  readonly updatedAt: Option.Option<DateTime.Utc>;
  /**
   * Commit identity as `tod pr get` exposes it on the deployed server (verified on
   * tod 4.2.1): the merge base at opening, the last observed source head
   * and the configured strategy. The merge preview (target tip before, resulting commit)
   * is a separate `/~api/pulls/{id}/merge-preview` resource that tod does not surface.
   */
  readonly baseCommit: string | null;
  readonly headCommit: string | null;
  readonly mergeStrategy: string | null;
}

/** A CI build as `tod build list` reports it. */
export interface OneDevBuild {
  readonly number: number;
  readonly jobName: string;
  /** WAITING, PENDING, RUNNING, SUCCESSFUL, FAILED, CANCELLED or TIMED_OUT. */
  readonly status: string;
  readonly url: string;
  readonly submittedAt: Option.Option<DateTime.Utc>;
}

/** A pull request remark as tod reports it, which carries no id of its own. */
export interface OneDevComment {
  readonly user: string;
  readonly date: DateTime.Utc;
  readonly content: string;
}

export interface OneDevCodeComment extends OneDevComment {
  readonly id: number;
  readonly filePath: string;
  readonly replies: ReadonlyArray<OneDevComment>;
}

export interface OneDevRepository {
  readonly path: string;
  readonly link: string;
  readonly defaultBranch: string | null;
}

export interface OneDevProject extends OneDevRepository {
  readonly id: number;
  readonly codeManagement: boolean;
  readonly labels: ReadonlyArray<string>;
}

const RawOneDevPullRequest = Schema.Struct({
  status: Schema.String,
  title: TrimmedNonEmptyString,
  description: Schema.optional(Schema.String),
  targetBranch: TrimmedNonEmptyString,
  sourceBranch: TrimmedNonEmptyString,
  number: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)),
  submitter: Schema.optional(TrimmedNonEmptyString),
  sourceProject: Schema.optional(TrimmedNonEmptyString),
  targetProject: Schema.optional(TrimmedNonEmptyString),
  submitDate: Schema.optional(Schema.DateTimeUtcFromString),
  lastActivityDate: Schema.optional(Schema.DateTimeUtcFromString),
  link: TrimmedNonEmptyString,
  baseCommitHash: Schema.optional(Schema.NullOr(TrimmedNonEmptyString)),
  headCommitHash: Schema.optional(Schema.NullOr(TrimmedNonEmptyString)),
  mergeStrategy: Schema.optional(Schema.NullOr(TrimmedNonEmptyString)),
});

const RawOneDevProject = Schema.Struct({
  path: TrimmedNonEmptyString,
  link: TrimmedNonEmptyString,
  defaultBranch: Schema.optional(Schema.NullOr(TrimmedNonEmptyString)),
});

const RawOneDevProjectListItem = Schema.Struct({
  id: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)),
  path: TrimmedNonEmptyString,
  link: TrimmedNonEmptyString,
  codeManagement: Schema.Boolean,
  defaultBranch: Schema.optional(Schema.NullOr(TrimmedNonEmptyString)),
  labels: Schema.Array(TrimmedNonEmptyString),
});

const RawOneDevBuild = Schema.Struct({
  number: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)),
  jobName: TrimmedNonEmptyString,
  status: Schema.String,
  link: TrimmedNonEmptyString,
  submitDate: Schema.optional(Schema.NullOr(Schema.DateTimeUtcFromString)),
});

const RawOneDevComment = Schema.Struct({
  user: TrimmedNonEmptyString,
  date: Schema.DateTimeUtcFromString,
  content: Schema.String,
});

const RawOneDevCodeComment = Schema.Struct({
  ...RawOneDevComment.fields,
  id: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1)),
  filePath: TrimmedNonEmptyString,
  replies: Schema.Array(RawOneDevComment),
});

const decodeBuilds = Schema.decodeEffect(Schema.fromJsonString(Schema.Array(RawOneDevBuild)));
const decodeComments = Schema.decodeEffect(Schema.fromJsonString(Schema.Array(RawOneDevComment)));
const decodeCodeComments = Schema.decodeEffect(
  Schema.fromJsonString(Schema.Array(RawOneDevCodeComment)),
);
const decodePullRequest = Schema.decodeEffect(Schema.fromJsonString(RawOneDevPullRequest));
const decodePullRequests = Schema.decodeEffect(
  Schema.fromJsonString(Schema.Array(RawOneDevPullRequest)),
);
const decodeProject = Schema.decodeEffect(Schema.fromJsonString(RawOneDevProject));
const decodeProjects = Schema.decodeEffect(
  Schema.fromJsonString(Schema.Array(RawOneDevProjectListItem)),
);

function normalizeState(status: string): OneDevPullRequestSummary["state"] {
  switch (status.toUpperCase()) {
    case "MERGED":
      return "merged";
    case "DISCARDED":
    case "CLOSED":
      return "closed";
    default:
      return "open";
  }
}

function toSummary(raw: typeof RawOneDevPullRequest.Type): OneDevPullRequestSummary {
  return {
    number: raw.number,
    title: raw.title,
    description: raw.description ?? "",
    url: raw.link,
    baseRefName: raw.targetBranch,
    headRefName: raw.sourceBranch,
    state: normalizeState(raw.status),
    author: raw.submitter ?? null,
    sourceProject: raw.sourceProject ?? null,
    targetProject: raw.targetProject ?? null,
    createdAt: raw.submitDate === undefined ? Option.none() : Option.some(raw.submitDate),
    updatedAt:
      raw.lastActivityDate === undefined ? Option.none() : Option.some(raw.lastActivityDate),
    baseCommit: raw.baseCommitHash ?? null,
    headCommit: raw.headCommitHash ?? null,
    mergeStrategy: raw.mergeStrategy ?? null,
  };
}

function quoteQueryValue(value: string): string {
  return value.replaceAll("\\", "\\\\").replaceAll('"', '\\"');
}

function stateQuery(state: "open" | "closed" | "merged" | "all"): string | null {
  switch (state) {
    case "open":
      return "open";
    case "closed":
      return "discarded";
    case "merged":
      return "merged";
    case "all":
      return null;
  }
}

function pullRequestQuery(input: {
  readonly headSelector?: string;
  readonly state: "open" | "closed" | "merged" | "all";
  readonly query?: string;
  readonly involvement?: {
    readonly kind: "all" | "reviewing" | "authored";
    readonly viewer: string;
  };
}): string {
  const criteria: string[] = [];
  if (input.headSelector) {
    criteria.push(`"Source Branch" is "${quoteQueryValue(input.headSelector)}"`);
  }
  if (input.query) {
    criteria.push(`"Title" contains "${quoteQueryValue(input.query)}"`);
  }
  if (input.involvement?.kind === "authored") {
    criteria.push(`submitted by "${quoteQueryValue(input.involvement.viewer)}"`);
  } else if (input.involvement?.kind === "reviewing") {
    criteria.push(`to be reviewed by "${quoteQueryValue(input.involvement.viewer)}"`);
  }
  const state = stateQuery(input.state);
  if (state) criteria.unshift(state);
  return criteria.join(" and ");
}

function projectArgument(
  ref: SourceControlProvider.SourceControlRefSelector | undefined,
): string[] {
  const project = ref?.repository ?? ref?.owner;
  return project ? ["--project", project] : [];
}

export class OneDevCli extends Context.Service<
  OneDevCli,
  {
    readonly environment: Effect.Effect<NodeJS.ProcessEnv>;
    readonly getViewer: (input: { readonly cwd: string }) => Effect.Effect<string, OneDevCliError>;
    readonly listPullRequests: (input: {
      readonly cwd: string;
      readonly headSelector?: string;
      readonly source?: SourceControlProvider.SourceControlRefSelector;
      readonly repository?: string;
      readonly state: "open" | "closed" | "merged" | "all";
      readonly limit?: number;
      readonly offset?: number;
      readonly query?: string;
      readonly involvement?: {
        readonly kind: "all" | "reviewing" | "authored";
        readonly viewer: string;
      };
    }) => Effect.Effect<ReadonlyArray<OneDevPullRequestSummary>, OneDevCliError>;
    readonly getPullRequest: (input: {
      readonly cwd: string;
      readonly reference: string;
    }) => Effect.Effect<OneDevPullRequestSummary, OneDevCliError>;
    /** The builds of one commit, newest first: what OneDev's branch-update triggers ran on it. */
    readonly listCommitBuilds: (input: {
      readonly cwd: string;
      readonly repository: string;
      readonly commit: string;
    }) => Effect.Effect<ReadonlyArray<OneDevBuild>, OneDevCliError>;
    /**
     * The pull request's own builds of its current merge preview, which OneDev's pull request
     * triggers run on a merge commit rather than the head. Builds of earlier heads are left out.
     */
    readonly getPullRequestBuilds: (input: {
      readonly cwd: string;
      readonly reference: string;
    }) => Effect.Effect<ReadonlyArray<OneDevBuild>, OneDevCliError>;
    /** The commit a merge left on the target branch, or null while OneDev names none. */
    readonly getMergeCommit: (input: {
      readonly cwd: string;
      readonly repository: string;
      readonly number: number;
    }) => Effect.Effect<string | null, OneDevCliError>;
    readonly getPullRequestComments: (input: {
      readonly cwd: string;
      readonly reference: string;
    }) => Effect.Effect<ReadonlyArray<OneDevComment>, OneDevCliError>;
    readonly getPullRequestCodeComments: (input: {
      readonly cwd: string;
      readonly reference: string;
    }) => Effect.Effect<ReadonlyArray<OneDevCodeComment>, OneDevCliError>;
    readonly createPullRequest: (input: {
      readonly cwd: string;
      readonly baseBranch: string;
      readonly headSelector: string;
      readonly source?: SourceControlProvider.SourceControlRefSelector;
      readonly target?: SourceControlProvider.SourceControlRefSelector;
      readonly title: string;
      readonly bodyFile: string;
    }) => Effect.Effect<void, OneDevCliError>;
    readonly getRepository: (input: {
      readonly cwd: string;
      readonly repository: string;
    }) => Effect.Effect<OneDevRepository, OneDevCliError>;
    readonly listProjectsPage: (input: {
      readonly cwd: string;
      readonly serverUrl: string;
      readonly query: string;
      readonly count: number;
      readonly offset: number;
    }) => Effect.Effect<ReadonlyArray<OneDevProject>, OneDevCliError>;
    readonly getCurrentRepository: (input: {
      readonly cwd: string;
    }) => Effect.Effect<OneDevRepository, OneDevCliError>;
    readonly checkoutPullRequest: (input: {
      readonly cwd: string;
      readonly reference: string;
    }) => Effect.Effect<void, OneDevCliError>;
    readonly getPatch: (input: {
      readonly cwd: string;
      readonly reference: string;
    }) => Effect.Effect<string, OneDevCliError>;
    readonly cloneUrls: (
      repository: OneDevRepository,
      serverUrlOverride?: string,
    ) => Effect.Effect<
      {
        readonly nameWithOwner: string;
        readonly url: string;
        readonly sshUrl: string;
      },
      OneDevCliError
    >;
  }
>()("@seszat/source-control-onedev/server/OneDevCli") {}

export const make = Effect.gen(function* () {
  const fileSystem = yield* FileSystem.FileSystem;
  const { process, settings } = yield* SourceControlHost.SourceControlHost;

  const serverUrl = settings.get.pipe(
    Effect.map((current) => normalizeOneDevServerUrl(current.oneDevServerUrl)),
    Effect.orElseSucceed(() => ""),
  );
  // Read on every call, so a rotated token applies at once.
  const fileToken = Effect.gen(function* () {
    if (Option.isSome(yield* accessToken)) return null;
    const file = yield* accessTokenFile;
    if (Option.isNone(file)) return null;
    const token = yield* fileSystem
      .readFileString(file.value.replace(/^~(?=\/)/u, NodeOS.homedir()))
      .pipe(Effect.orElseSucceed(() => ""));
    return token.trim() || null;
  });
  const environment = Effect.gen(function* () {
    const url = yield* serverUrl;
    if (!url) return {} as NodeJS.ProcessEnv;
    const token = yield* fileToken;
    return {
      ONEDEV_SERVER_URL: url,
      ...(token === null ? {} : { ONEDEV_ACCESS_TOKEN: token }),
    } as NodeJS.ProcessEnv;
  });

  const mapError = (operation: string, cwd: string) => (cause: VcsError) =>
    new OneDevCliError({
      operation,
      command: "tod",
      cwd,
      reason: Match.valueTags(cause, {
        VcsProcessSpawnError: () => "missing-tool" as const,
        VcsProcessExitError: (error) =>
          error.failureKind === "authentication"
            ? ("unauthenticated" as const)
            : ("failed" as const),
        VcsProcessTimeoutError: () => "failed" as const,
        VcsProcessStdinWriteError: () => "failed" as const,
        VcsProcessOutputReadError: () => "failed" as const,
        VcsProcessOutputLimitError: () => "failed" as const,
        VcsProcessMissingExitCodeError: () => "failed" as const,
        VcsRepositoryDetectionError: () => "failed" as const,
        VcsCheckpointStorageError: () => "failed" as const,
        VcsUnsupportedOperationError: () => "failed" as const,
      }),
      detail: Match.valueTags(cause, {
        VcsProcessSpawnError: () => "`tod` is not available on PATH.",
        VcsProcessExitError: (error) =>
          error.failureKind === "authentication"
            ? "OneDev authentication failed."
            : "OneDev command failed.",
        VcsProcessTimeoutError: () => "OneDev command timed out.",
        VcsProcessStdinWriteError: () => "Could not send input to OneDev command.",
        VcsProcessOutputReadError: () => "Could not read OneDev command output.",
        VcsProcessOutputLimitError: () => "OneDev command returned too much output.",
        VcsProcessMissingExitCodeError: () => "OneDev command did not report an exit code.",
        VcsRepositoryDetectionError: () => "Could not detect the OneDev repository.",
        VcsCheckpointStorageError: () => "OneDev could not access checkpoint storage.",
        VcsUnsupportedOperationError: () => "OneDev operation is unsupported.",
      }),
      cause,
    });

  const execute = (input: {
    readonly operation: string;
    readonly cwd: string;
    readonly args: ReadonlyArray<string>;
    readonly serverUrl?: string;
  }) =>
    (input.serverUrl === undefined
      ? environment
      : Effect.succeed<NodeJS.ProcessEnv>({
          ONEDEV_SERVER_URL: normalizeOneDevServerUrl(input.serverUrl),
        })
    ).pipe(
      Effect.flatMap((env) =>
        process.run({
          operation: input.operation,
          command: "tod",
          args: input.args,
          cwd: input.cwd,
          env,
          timeoutMs: DEFAULT_TIMEOUT_MS,
          classifyFailure,
        }),
      ),
      Effect.mapError(mapError(input.operation, input.cwd)),
    );

  const decodeError = (operation: string, cwd: string, cause: unknown) =>
    new OneDevCliError({
      operation,
      command: "tod",
      cwd,
      detail: "OneDev returned an unexpected response.",
      reason: "failed",
      cause,
    });

  const getRepository = (input: { readonly cwd: string; readonly repository: string }) =>
    execute({
      operation: "OneDevCli.getRepository",
      cwd: input.cwd,
      args: ["project", "get", input.repository],
    }).pipe(
      Effect.flatMap((output) => decodeProject(output.stdout)),
      Effect.mapError((error) =>
        isOneDevCliError(error) ? error : decodeError("OneDevCli.getRepository", input.cwd, error),
      ),
      Effect.map((project) => ({
        path: project.path,
        link: project.link,
        defaultBranch: project.defaultBranch ?? null,
      })),
    );

  const readBuilds = (operation: string, cwd: string, args: ReadonlyArray<string>) =>
    execute({ operation, cwd, args }).pipe(
      Effect.flatMap((output) => decodeBuilds(output.stdout)),
      Effect.mapError((error) =>
        isOneDevCliError(error) ? error : decodeError(operation, cwd, error),
      ),
      Effect.map((builds) =>
        builds.map((build): OneDevBuild => ({
          number: build.number,
          jobName: build.jobName,
          status: build.status,
          url: build.link,
          submittedAt: Option.fromNullishOr(build.submitDate),
        })),
      ),
    );

  const cloneUrls: OneDevCli["Service"]["cloneUrls"] = Effect.fn("OneDevCli.cloneUrls")(
    (repository, serverUrlOverride) =>
      (serverUrlOverride === undefined
        ? serverUrl
        : Effect.succeed(normalizeOneDevServerUrl(serverUrlOverride))
      ).pipe(
        Effect.flatMap((url) => {
          const parsed = URL.parse(url);
          if (!parsed || !["http:", "https:"].includes(parsed.protocol)) {
            return Effect.fail(
              new OneDevCliError({
                operation: "cloneUrls",
                command: "tod",
                cwd: "",
                reason: "failed",
                detail: "Configure a OneDev server URL before cloning.",
              }),
            );
          }
          const suffix = `${repository.path}.git`;
          const basePath = parsed.pathname.replace(/^\/+|\/+$/gu, "");
          const sshPath = [basePath, suffix].filter(Boolean).join("/");
          return Effect.succeed({
            nameWithOwner: repository.path,
            url: `${url}/${suffix}`,
            sshUrl: `ssh://git@${parsed.host}/${sshPath}`,
          });
        }),
      ),
  );

  return OneDevCli.of({
    environment,
    getViewer: Effect.fn("OneDevCli.getViewer")((input) =>
      execute({ operation: "OneDevCli.getViewer", cwd: input.cwd, args: ["get-login-name"] }).pipe(
        Effect.map((output) => output.stdout.trim()),
      ),
    ),
    listPullRequests: Effect.fn("OneDevCli.listPullRequests")((input) =>
      execute({
        operation: "OneDevCli.listPullRequests",
        cwd: input.cwd,
        args: [
          "pr",
          "list",
          "--query",
          pullRequestQuery(input),
          "--count",
          String(Math.min(input.limit ?? 20, 100)),
          ...(input.offset ? ["--offset", String(input.offset)] : []),
          ...(input.repository ? ["--project", input.repository] : projectArgument(input.source)),
        ],
      }).pipe(
        Effect.flatMap((output) => decodePullRequests(output.stdout)),
        Effect.mapError((error) =>
          isOneDevCliError(error)
            ? error
            : decodeError("OneDevCli.listPullRequests", input.cwd, error),
        ),
        Effect.map((items) => items.map(toSummary)),
      ),
    ),
    getPullRequest: Effect.fn("OneDevCli.getPullRequest")((input) =>
      execute({
        operation: "OneDevCli.getPullRequest",
        cwd: input.cwd,
        args: ["pr", "get", input.reference],
      }).pipe(
        Effect.flatMap((output) => decodePullRequest(output.stdout)),
        Effect.mapError((error) =>
          isOneDevCliError(error)
            ? error
            : decodeError("OneDevCli.getPullRequest", input.cwd, error),
        ),
        Effect.map(toSummary),
      ),
    ),
    listCommitBuilds: Effect.fn("OneDevCli.listCommitBuilds")((input) =>
      readBuilds("OneDevCli.listCommitBuilds", input.cwd, [
        "build",
        "list",
        "--project",
        input.repository,
        "--query",
        `"Commit" is "${quoteQueryValue(input.commit)}"`,
        "--count",
        "100",
      ]),
    ),
    getPullRequestBuilds: Effect.fn("OneDevCli.getPullRequestBuilds")((input) =>
      readBuilds("OneDevCli.getPullRequestBuilds", input.cwd, [
        "pr",
        "get-builds",
        input.reference,
      ]),
    ),
    getPullRequestComments: Effect.fn("OneDevCli.getPullRequestComments")((input) =>
      execute({
        operation: "OneDevCli.getPullRequestComments",
        cwd: input.cwd,
        args: ["pr", "get-comments", input.reference],
      }).pipe(
        Effect.flatMap((output) => decodeComments(output.stdout)),
        Effect.mapError((error) =>
          isOneDevCliError(error)
            ? error
            : decodeError("OneDevCli.getPullRequestComments", input.cwd, error),
        ),
      ),
    ),
    getPullRequestCodeComments: Effect.fn("OneDevCli.getPullRequestCodeComments")((input) =>
      execute({
        operation: "OneDevCli.getPullRequestCodeComments",
        cwd: input.cwd,
        args: ["pr", "get-code-comments", input.reference],
      }).pipe(
        Effect.flatMap((output) => decodeCodeComments(output.stdout)),
        Effect.mapError((error) =>
          isOneDevCliError(error)
            ? error
            : decodeError("OneDevCli.getPullRequestCodeComments", input.cwd, error),
        ),
      ),
    ),
    createPullRequest: Effect.fn("OneDevCli.createPullRequest")((input) =>
      fileSystem.readFileString(input.bodyFile).pipe(
        Effect.mapError((cause) => decodeError("OneDevCli.createPullRequest", input.cwd, cause)),
        Effect.flatMap((description) =>
          execute({
            operation: "OneDevCli.createPullRequest",
            cwd: input.cwd,
            args: [
              "pr",
              "create",
              input.title,
              "--description",
              description,
              "--source-branch",
              input.source?.refName ?? input.headSelector,
              "--target-branch",
              input.target?.refName ?? input.baseBranch,
              ...(input.source?.repository ? ["--source-project", input.source.repository] : []),
              ...(input.target?.repository ? ["--target-project", input.target.repository] : []),
            ],
          }),
        ),
        Effect.asVoid,
      ),
    ),
    getRepository,
    listProjectsPage: Effect.fn("OneDevCli.listProjectsPage")((input) =>
      execute({
        operation: "OneDevCli.listProjectsPage",
        cwd: input.cwd,
        serverUrl: input.serverUrl,
        args: [
          "project",
          "list",
          "--query",
          input.query,
          "--count",
          String(Math.min(input.count, 100)),
          "--offset",
          String(input.offset),
        ],
      }).pipe(
        Effect.flatMap((output) => decodeProjects(output.stdout)),
        Effect.mapError((error) =>
          isOneDevCliError(error)
            ? error
            : decodeError("OneDevCli.listProjectsPage", input.cwd, error),
        ),
        Effect.map((projects) =>
          projects.map((project) => ({
            id: project.id,
            path: project.path,
            link: project.link,
            codeManagement: project.codeManagement,
            defaultBranch: project.defaultBranch ?? null,
            labels: project.labels,
          })),
        ),
      ),
    ),
    getCurrentRepository: Effect.fn("OneDevCli.getCurrentRepository")((input) =>
      execute({
        operation: "OneDevCli.getCurrentRepository",
        cwd: input.cwd,
        args: ["project", "current", "--working-dir", input.cwd],
      }).pipe(
        Effect.map((output) => output.stdout.trim()),
        Effect.flatMap((repository) => getRepository({ cwd: input.cwd, repository })),
      ),
    ),
    checkoutPullRequest: Effect.fn("OneDevCli.checkoutPullRequest")((input) =>
      execute({
        operation: "OneDevCli.checkoutPullRequest",
        cwd: input.cwd,
        args: ["pr", "checkout", input.reference],
      }).pipe(Effect.asVoid),
    ),
    getPatch: Effect.fn("OneDevCli.getPatch")((input) =>
      execute({
        operation: "OneDevCli.getPatch",
        cwd: input.cwd,
        args: ["pr", "get-patch", input.reference],
      }).pipe(
        Effect.flatMap((output) =>
          output.stdoutTruncated
            ? Effect.fail(
                new OneDevCliError({
                  operation: "OneDevCli.getPatch",
                  command: "tod",
                  cwd: input.cwd,
                  reason: "failed",
                  detail: "OneDev patch exceeded the output limit.",
                }),
              )
            : Effect.succeed(output.stdout),
        ),
      ),
    ),
    cloneUrls,
    getMergeCommit: Effect.fn("OneDevCli.getMergeCommit")(function* (input) {
      const operation = "OneDevCli.getMergeCommit";
      // `tod` does not report the merge commit; OneDev publishes it as a ref of the target project.
      const { sshUrl } = yield* cloneUrls({
        path: input.repository,
        link: "",
        defaultBranch: null,
      });
      const ref = `refs/pulls/${input.number}/merge`;
      const output = yield* process
        .run({
          operation,
          command: "git",
          args: ["ls-remote", sshUrl, ref],
          cwd: input.cwd,
          env: { GIT_TERMINAL_PROMPT: "0" },
          timeoutMs: DEFAULT_TIMEOUT_MS,
        })
        .pipe(
          Effect.mapError(
            (cause) =>
              new OneDevCliError({
                operation,
                command: "git",
                cwd: input.cwd,
                detail: "Git could not read the merge commit from OneDev over SSH.",
                reason: "failed",
                cause,
              }),
          ),
        );
      return /^([0-9a-f]{40,64})\t/u.exec(output.stdout)?.[1] ?? null;
    }),
  });
});

export const layer = Layer.effect(OneDevCli, make);
