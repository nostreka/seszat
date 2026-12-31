# Seszat

**A self-hosted engine for building applications around coding agents.**

Seszat is an **unofficial fork of [T3 Code](https://github.com/pingdotgg/t3code)**, based on [v0.1.17](https://github.com/pingdotgg/t3code/tree/v0.1.17). It is developed independently by Nostreka. T3 Tools, Inc. is not affiliated with Seszat and does not maintain or endorse it.

> **Seszat 1.2.104** · [Install from GitHub Releases](#install-from-github-releases) or [build from source](#build-from-source).

## Why we forked T3 Code

We wanted to put an agent conversation in a browser tab. Closing the tab should leave the agent running. Reopening it should bring back the conversation, including any questions the agent asked while we were away.

T3 Code already had the foundation we needed. Its server runs agents on your machine, talks to the provider tools you already use, and keeps threads available across clients. Its desktop, web, and mobile apps make that useful out of the box.

We built Seszat to give developers that foundation as a standalone service. We’re using it to build [Nostreka](https://github.com/nostreka/nostreka), a desktop browser for working with coding agents.

## What changes in Seszat

- **Bring your own interface.** The server runs headless. Use the CLI from a terminal or the TypeScript SDK and protocol definitions to build a client. Your app decides how to present conversations, approvals, and results.
- **Start a thread before choosing a repository.** Each new conversation can start in a scratch directory. Attach a folder or Git worktree when the task needs one, then detach it without losing the conversation.
- **Search across conversations.** A client or agent can find a message in an accessible thread, including an archived one, and read the exchange around it. Permission to read a thread does not grant access to its files or control of its agents.
- **Choose the model for a conversation.** Pass `modelSelection` to keep the specified model and its options. Omit it to let the host choose automatically.
- **Give a conversation its own tools.** Register an agent with `client.applicationAgents.register` and pass `applicationAgentId` to `client.threads.create`. Use the registration’s `bind` method for an existing thread.
- **Delegate across machines.** An agent can hand a task to another agent on the same host or a paired host, follow up with the same agent, and collect the result. The receiving host chooses a model under its own routing rules.
- **Share a browser tab across clients.** An agent’s `preview_open` uses the owner’s connected desktop browser or their paired remote Firefox. A client can call `preview.open` with `runtime: "server"` to open an isolated browser on the server. Agents can work in the tabs it opens. Use `preview.list` and `subscribePreviewEvents` to find tabs, including those opened by local subagents. Connect to `/api/preview-stream/ws` to watch or take control. Private control hides the page from agents and other viewers. Disconnecting keeps the agent paused until you explicitly release control.
- **Give someone a temporary link to a development server.** Where the embedding application publishes them, `devLinks.create` opens one loopback HTTP port to anyone who has the link, for 24 hours or until revoked. See [Public links to a development server](#public-links-to-a-development-server).

A single host stores history in SQLite and can run on its own. Seszat sends no product telemetry. Model providers and tools you authorize may still send data to their own services.

Application agents run on Codex, Claude Code, Antigravity, Kiro, fx and agents from the ACP registry. Codex needs CLI 0.177.4 or newer with the official model catalog and instructions. A global `AGENTS.md` stays with your coding threads: the agent's Codex runs in a temporary home linked to the same sign-in and settings. This needs the sign-in in `auth.json`, where Codex keeps it by default. If Codex still reports instruction files, the host refuses the application turn.

Two optional fields on `client.applicationAgents.register` enable the provider's native tools. Both default to `false`.

- `webSearch: true` allows live public searches and opening public URLs through the provider. The provider may send recent conversation text to its search endpoint as context. Instruct your agent to keep private details out of public queries and URLs. Seszat cannot filter them before the provider runs them.
- `requestUserInput: true` permits choice questions in default mode. Match a pending `user_input` runtime request’s `id` to the `requestId` of a `user_input_request` turn item. Pass the selected label to `client.threads.respondToRequest(threadId, { requestId, answers: { [question.id]: option.label } })`.

To reserve a Codex profile, add a separate instance under `providerInstances` in the host's local settings. Point it at an existing, independently signed-in Codex home. Keep the ordinary instance and its settings unchanged.

```json
{
  "app-codex": {
    "driver": "codex",
    "applicationOnly": true,
    "enabled": true,
    "config": { "setupMode": "existing", "homePath": "/path/to/application-codex" }
  }
}
```

With no reserved instance, application agents use the usual eligible providers. Once any instance is marked, automatic selection for application agents stays within that pool, including the next new message in an existing conversation. If the pool is disabled or unavailable, the request fails. This setting does not move running turns or rewrite the queue. Ordinary threads, delegated work, personal guidance and text generation exclude reserved instances. Tool-free runs can use them. Each instance has its own usage readings. Limits imposed by the same subscription can still be shared. Reserved instances stay local and require a separate home without a shadow directory.

`server.runEphemeral` answers one prompt without tools, personal instructions, hooks, MCP servers or a saved session. Codex, Claude Code and Antigravity run it on the person's own subscription through their official commands, and Pi and text generators support it too. The model is `ephemeralModelSelection`, or the text generation model when that is unset. If neither is set to something this host can run, the first signed-in provider that can takes over with its small default model. A published routing policy applies as it does to other work. A request that names a `modelSelection` runs on exactly that model, outside the policy, or fails. The answer includes the token usage Codex and Claude Code report.

An application starts an ephemeral Codex thread in an empty working directory with no execution environment and a read-only sandbox. Its role and selected skills are developer instructions. The model still receives Codex's own policy and may see descriptions of native tools. For example, Codex 0.177.4 can advertise `apply_patch` even though it rejects the operation without an execution environment.

On Claude Code the application's role replaces the coding prompt. The process starts in an empty directory, has no shell, file tools or subagents, and saves no transcript. It keeps the person's sign-in, and leaves out `CLAUDE.md` files, hooks, plugins, skills and other MCP servers. The application's tools reach it through Seszat's MCP server with a credential that opens nothing else. Seszat keeps the process for the application's idle time. After that, or after a restart, the application supplies the context again.

On Antigravity the application becomes a custom agent of its own, defined in an empty directory with [`excludeDefaultComponents`](https://antigravity.google/docs/subagents/). It has no shell, file tools or subagents, and leaves out the person's rules, skills, hooks and MCP servers. With `webSearch` it can search but not open a page. Seszat removes the session Antigravity saved when the process ends.

Kiro, fx and ACP registry agents get the role with the first message and the same private tools, web search and shell as in any other session. They have no setting Seszat could use to take the shell away. Seszat refuses the commands, file reads and edits they ask about, but an agent configured to work without asking can still run them as the account that runs Seszat, and may keep its own transcript. Choose one only if you trust it with that.

If you want a ready-to-use app for working with agents today, we recommend [T3 Code](https://t3.codes).

## Install from GitHub Releases

Use Node.js 24.13.1 or later. Each [GitHub Release](https://github.com/nostreka/seszat/releases) includes `@seszat/server` (with the `seszat` CLI), `@seszat/sdk`, `@seszat/contracts`, the source archive `seszat-1.2.104-source.tar.gz`, and `SHA256SUMS`. Install the three `.tgz` packages together. The packages are not published on npm.

With a current, authenticated GitHub CLI and `sha256sum`, download the release into a new directory. Verify GitHub's signed build provenance for the checksum file and check the archives before installing.

```sh
mkdir seszat-client && cd seszat-client &&
  gh release download v1.2.104 --repo nostreka/seszat --pattern '*.tgz' --pattern '*-source.tar.gz' --pattern SHA256SUMS &&
  gh attestation verify SHA256SUMS --repo nostreka/seszat \
    --signer-workflow nostreka/seszat/.github/workflows/ci.yml &&
  sha256sum --check SHA256SUMS &&
  npm install ./seszat-server-1.2.104.tgz ./seszat-sdk-1.2.104.tgz ./seszat-contracts-1.2.104.tgz
```

## Build from source

For a local build, use pnpm 12.26.0 with Node.js 24.13.1 or later.

```sh
git clone https://github.com/nostreka/seszat.git
cd seszat
pnpm install --frozen-lockfile
pnpm run build
pnpm run pack
mkdir ../seszat-client
cd ../seszat-client
npm install ../seszat/artifacts/*.tgz
```

## Run locally

Install a supported provider such as Codex CLI, sign in through that provider, and make sure its executable is on your `PATH`. From `seszat-client`, start the server.

```sh
./node_modules/.bin/seszat serve
```

Leave the server running. In another terminal, open the same `seszat-client` directory and run the following commands.

```sh
./node_modules/.bin/seszat thread start "Explain what a Git worktree is." --wait
./node_modules/.bin/seszat thread list --json
```

The server exposes its descriptor at `/.well-known/seszat/environment`. It has no web page at `/`. In the examples below, use `./node_modules/.bin/seszat` for `seszat` when working from the local installation.

Use `seszat thread show <thread-id>` to read a conversation and `seszat thread send <thread-id> 'Give me an example.' --wait` to continue it. A busy thread gets the message as its next turn. Add `--steer` to give it the message during the current one, for example from a script. That never answers a question the thread is waiting on. To read a conversation in a linked environment, add `--environment <environment-id>` to `thread show`, with an ID from `seszat environment list`. With no `--project`, a new thread starts in its own scratch folder. Attach or detach locations later. A worktree needs a repository. Use `seszat thread start --help` for explicit model and workspace options.

State defaults to `~/.seszat`. Select another installation with `SESZAT_HOME` or pass the same `--base-dir` to each command. Keep the data directory private. A scratch folder sets the working directory. Isolation depends on the operating system and provider configuration. Review the agent's runtime permissions before granting access to files or commands.

Every six hours, the server checks idle worktrees and provider histories under its own home. It can remove expired clean worktrees while keeping branches, and reclaim old generated files in ignored build directories and directories tagged with [`CACHEDIR.TAG`](https://bford.info/cachedir/). Keep personal files outside build outputs and installed dependency directories. Under disk pressure the oldest idle worktrees go first. New checkouts need 15 GiB free or 15% of the volume, whichever is smaller.

Worktrees that Seszat creates share one pnpm store, `.pnpm-store-<user>-<umask>` in the worktrees folder, for setup scripts and agents. Your own checkouts keep pnpm's usual store, and so does a worktree already installed from it. A `storeDir` in the project's `pnpm-workspace.yaml` or `pnpm_config_store_dir` in the server's or provider's environment takes precedence. A `storeDir` in pnpm's global configuration does not.

## Connect a client

Run `seszat pair` on the server machine. Treat full access to a host as shell access under the account running Seszat. Its pairing URL is a one-time credential. Give it only to the client you intend to authorize. The default loopback address works on the same machine. For another device, use an address it can reach and protect the connection with HTTPS. Use `seszat auth --help` to inspect and revoke access.

A personal server moving off OIDC can keep its existing owner, sessions and local profile.
On the stopped copy, replace `userdata/oidc.json` with a private `userdata/local-owner.json`.
Use the original `environmentId` from `userdata/environment-id`, the single original
`ownerSubjects` entry and its exact `sessionSubjectPrefix` (default `oidc:`).
Only `ownerNames` and `ownerProfiles` for that subject are optional. Keep the database
and signing key together. The local file disables OIDC login even if old service
variables remain. Existing sessions retain their own expiry and revocation rules.
Verify pairing access before the move so you can reconnect after those sessions expire.

The local installation already includes the SDK and contracts. Save this example as `client.mjs` in `seszat-client`, run `node client.mjs` and supply the pairing URL on standard input, followed by end of input. For subsequent connections keep the returned credential in the client's private credential store.

```js
import { text } from "node:stream/consumers";
import { authFromPairedConnection, connectSeszat, pairDirectHost } from "@seszat/sdk";

const paired = await pairDirectHost({ pairingUrl: (await text(process.stdin)).trim() });
const client = await connectSeszat({
  url: paired.httpBaseUrl,
  auth: authFromPairedConnection(paired),
});
try {
  const { threadId } = await client.threads.create();
  const { messageId } = await client.threads.send(threadId, { text: "Explain retention periods." });
  const result = await client.threads.wait(threadId, { messageId });
  console.log(result.status, result.latestAssistantMessage?.text);

  const { matches } = await client.threads.search({ query: "retention" });
  for (const hit of matches) {
    if (!hit.messageId) continue;
    const context = await client.threads.readMessageContext({
      threadId: hit.threadId,
      messageId: hit.messageId,
      before: 2,
      after: 2,
    });
    console.log(hit.threadId, hit.messageId, context.target.text);
  }
} finally {
  await client.close();
}
```

Search covers accessible history, including archived conversations. A title hit can have no message ID. Message hits identify the exact passage even when the title also matches. Reading a conversation grants neither permission to control it nor access to its files. The corresponding agent tools are `seszat_thread_search`, `seszat_thread_context`, `seszat_thread_read`, `seszat_thread_wait` and `seszat_thread_send`.

For a location panel, pass `acceptLocationChanges: true` to `connection.subscribeThread(threadId, options)`. An authorized subscriber receives `{ kind: "locations-changed", threadId }` when it subscribes, reconnects or the stored selection changes. Refresh the location list on this hint. It has no sequence number and leaves the replay cursor unchanged. The list reports the last recorded repository and branch when available. Use VCS status for a visible checkout’s current branch.

## Private turn context for applications

An application can register with `turnContext: "application"` and an optional `idleTimeoutMs` (default 60 minutes). Bound conversations keep one warm in-memory provider session until idle expiry, engine restart, manifest/model change or a send with `freshContext: true`, without writing session files to disk. The server calls its handler with `name: "seszat_turn_context"`, the current thread, run and user message IDs, and `driver`, `instanceId`, and `sessionState` (`"fresh"` or `"warm"`) in `arguments`. Return a string or `{ context?, messageTail? }` (`messageTail` is appended after the user message in memory; warm tails are capped at 2 KiB and application tool results entering the session are capped at 128 KiB). The callback runs when the turn starts, including after a queue wait. The server keeps this text and the application tools’ arguments and results out of the conversation projection. The model still receives them and can quote them. Existing messages keep their original content.

If an earlier version stored private data in a custom message context record, start the host with `SESZAT_PRIVATE_CONTEXT_KIND` set to that record’s `kind`. The host returns `payload: null` for that kind to all conversation clients, even while the application is offline. This preserves the stored records, message text, attachments and other context kinds. It does not redact replies or historical tool results.

A work operator can register with `turnContext: "work"` and no tools or installation key on a dedicated SDK connection. The server binds launches on that connection to that registration. Check the original job, sender, Space and recipient on each callback. Return an array of instructions (`kind`, `name`, `instructions`) and skill descriptions (`kind`, `id`, `name`, `purpose`). Return an empty array for an unselected instance. A later `seszat_read_skill` request (invoked when the agent calls the Seszat MCP `read_skill` tool) includes `entryId` and returns Markdown (`SKILL.md` only; sub-paths are rejected for remote lending). Reject the callback on a lost grant or unavailable required content. A disconnected registration cannot answer a pending turn.

For an asynchronous question (`responseCapability.type === "message"`), call `client.threads.respondToRequest(threadId, { requestId, answers, freshContext: true })` to start the answer in a new provider session. As on a send, the answer waits behind an active turn. The new user message includes each answered question and its answer. Live replies and approvals stay in the turn that requested them. Check `environment.capabilities.freshContextOnAnswer` before relying on rotation with an older server.

### Event turns

An application can start a model turn for something that happened, without a message from the person. Call `registration.startEventTurn(threadId, { eventId, kind, text })` on a bound thread. By default the turn shares the warm session with person turns. Pass `freshContext: true` alongside `text` to start a new provider session without the previous context, just as on a send. The same tool result limits apply. The model receives `text` as the turn's input. Seszat stores no message for it: the text is stored with the accepted run, in the same commit, in a private record that only the turn's start reads, and deleting the thread deletes it. The turn waits for a running turn to end, and a message sent meanwhile waits for the event turn. Starting the same event ID again starts nothing new; starting it with different text fails. An event turn runs once as started, or is cancelled. It cannot be edited, steered into or continued.

The turn speaks only through the application's tools. The server keeps none of the model's own text, reasoning or tool activity from the turn. Of the turn, the person sees only the agent's `say` and an asynchronous choice question; compaction, errors and anything else it records stay out of their timeline, and the application learns of a failure from the run's status. Until the turn shows the person something, it leaves the thread's activity time, thread lists, read state and notifications exactly as they were. Every callback of the turn, including `seszat_turn_context`, carries `event: { eventId, kind }`; a callback without `event` belongs to a person's message. With `requestUserInput`, the turn may ask a choice question only in the asynchronous form, whose answer starts a person turn. A live question that would hold later turns gets no answer.

From a tool call of that event's running turn, call `registration.say(threadId, { eventId, text })` to post an ordinary assistant message from the agent in that turn. The event ID also keys `notify`, so an event has at most one message. Repeating `say` with the same text succeeds and posts nothing new, even after the turn ended or the thread was archived, so a lost acknowledgement can be retried. Different text is always rejected. A first `say` outside the event's running turn fails.

## Owner Rules & Skills library (`turnContext: "owner"`)

An embedding application can register a single unified Rules & Skills library for the authenticated owner via `client.ownerLibrary.register({ snapshot, readSkill, editGuidance })` (backed by `turnContext: "owner"`, no tools or installation key, and requiring an authenticated owner session). Once registered, the owner library takes precedence over legacy file-backed owner instructions and per-instance `local_guidance` storage, and `guidance.edit` rejects new writes for that owner.

On eligible turns (ordinary owner turns, wakes, schedules, same-owner thread sends and same-owner delegated subagents), Seszat requests a snapshot (`{ revision, rules, skills }`), compiles the standing rules and skill catalog into `OwnerInstructions` (developer authority), and binds the turn's pinned revision to the `read_skill` and `edit_guidance` Seszat MCP tools:

- **`read_skill` (`{ skill, path? }`)** reads `SKILL.md` or relative files inside a skill folder from the turn's pinned snapshot revision (64 KiB per read, 256 KiB per turn), re-checking active session, run/attempt, owner, live thread/parent eligibility and `SESZAT_PERSONAL_THREADS_DB` membership on every call. Owner `read_skill` calls remain visible in the owner's transcript, and prompt suggestions remain enabled on owner library turns.
- **`edit_guidance`** is exposed only on direct owner turns (never delegated subagents or automated wakes) and forwards the authentic user turn text to the registered owner library so the application can enforce its own confirmation/approval rules.
- **No destructive session resets:** Codex receives split `<= 4,000 B` `application`-authority entries with a deterministic supersede header so edits refresh in place across turns and server restarts; Claude Code hashes `ownerInstructions` into its query policy key to reopen with `resume` (preserving history and attachments, deferring while background work is active) and injects them into `SubagentStart`.
- **Antigravity sessions follow the instructions:** Antigravity carries them in its ACP session system-prompt append beside the PR-linking instructions (or, when `agy` does not advertise the append, in the prompt's runtime instructions block). `agy` keeps the append a session opened with and stacks a different one on resume, so Antigravity native sessions are keyed by the instructions' digest: unchanged instructions (including skill body edits) resume the same session, while edited, withdrawn or revoked ones and guest or excluded turns move the thread to a fresh session from a new `agy` process, carrying the conversation over in a recovery handoff. A wake the session still owes drains there after an edit, and the next turn moves on; otherwise, while background work is pending, the turn fails instead of ending the work. A rollback's fresh session carries no owner instructions. Antigravity reaches `read_skill` and `edit_guidance` through `tool_call`, and its auto modes run both without asking.
- **Origin and Space boundaries:** Turns from linked senders, foreign `senderSubject` (including the environment owner writing into another OIDC person's thread), `context.excludePersonalGuidance: true`, work grants, guest/shared threads or non-personal Spaces do not receive the owner library, and `excludePersonalGuidance` propagates to delegated subagents and outgoing thread sends from excluded turns.

## Legacy personal guidance for Codex and Claude Code

When no `"owner"` library is registered for a person, `client.rpc("guidance.get", { threadId, instanceId })` and `client.rpc("guidance.edit", { threadId, instanceId, ... })` remain available for per-instance `local_guidance` rows. `guidance.get` also stays readable after an `"owner"` library registers so applications can migrate persisted rows once.

Choose an enabled, installed provider from `(await client.getConfig()).providers` with `driver` set to `codex` or `claudeAgent`. Exclude application-only and unavailable instances. A host advertising `environment.capabilities.scopedGuidance` requires an existing private thread for both calls. Standalone hosts without a space policy also accept the original calls without `threadId`.

Use `client.rpc("guidance.edit", { threadId, instanceId, action: "save", kind: "skill", name, purpose, instructions })` to create or replace an entry (`kind: "instruction"` for an always-on instruction). A name can have up to 160 characters, a purpose up to 320 and Markdown instructions up to 4,000. Only skills require a purpose. Each person can save up to 40 entries and 12,000 characters in total per kind on each instance. To remove an entry, send `action: "remove"` with its instance, kind and name. Both calls return `{ entries, preview }`.

To restrict personal guidance and the owner library to a local personal space, start the host with `SESZAT_PERSONAL_THREADS_DB` pointing to the embedding application's SQLite database. Expose eligible threads through `seszat_personal_threads(environment_id, thread_id)` and issue the `local-home-owner` bearer subject only for the local home owner. This mode checks live membership on editor requests, at turn start and on each `read_skill` / `edit_guidance` call (for delegated subagents, membership is checked against the parent thread). A missing database, view or membership denies access. A client can additionally set `context.excludePersonalGuidance` to `true` to withhold guidance on a send.

For legacy `local_guidance` and remote `turnContext: "work"` lending turns, Seszat isolates native provider histories in `guidance_sessions` (never resuming a remote lending history or importing marked sessions across projects), excludes `read_skill` calls from conversation items and skips prompt suggestions. Threads that previously ran under the owner's own `local_guidance` transition to `"owner"` library turns without resetting their native session.

These calls require a full owner session or an admitted account. A trusted local client without an account can use a bearer session issued with `--subject local-owner --scope orchestration:read --scope orchestration:operate`. Reserve this subject for the owner’s client. Ordinary conversation grants do not authorize guidance.

## Delegation and coordination

An agent can use `delegate_task`, `task_status`, `task_cancel` and `task_close`. To continue with the same child, pass its `taskId` to `delegate_task`. A child cannot delegate again. A routing policy can select models by complexity, remaining capacity and model family exclusions. The local coordinator uses SQLite.

To link another host, generate a fresh pairing code there. Run `seszat environment link --from -` here and supply one line with the remote base URL, a space and the code, then end input. Check `seszat environment list`. Passing the linked `environmentId` to `delegate_task` lets that host select the model within the link's access limits. `seszat environment unlink <environment-id>` removes the link.

An optional shared service can supply preferences and coordinate allocations. It must implement `/v1/preferences` and the `/v1/model-routing` protocol from `@seszat/contracts`. Configure it with `seszat settings-sync connect --url <https-url> --token-file <private-file>`, then restart the server. Add `--preferences-only` to share preferences while this server keeps its own model policy and allocations. `seszat settings-sync status` checks the connection. `seszat settings-sync disconnect` restores local operation after restart.

An application that embeds Seszat can keep the preferences itself. It passes `settingsService` in its host layers, which returns a loopback origin and a token, and serves `/v1/preferences` there. A response adds `record`, a stable ID, and requests then carry `?record=<id>&after=<revision>`. The application answers 204 when nothing changed and 409 for another record. Writes carry `at` (when the edit was made) and `seen` (the last revision its server had), so a late edit from an offline computer need not replace a newer one.

Nothing is shared until the owner runs `seszat settings-sync connect --host`. A running server joins within a minute, and stops as soon after `settings-sync disconnect`. When it joins, it compares its provider, model, keybinding and worktree preferences with the record. If any differ, it changes nothing and `settings-sync status` lists them (`--json` for the application). Connect again with `--use shared` or `--use local` to choose. Disconnect from another service first and restart the server once. Model policy, sign-ins, paths and execution permissions are never part of the record.

## Public links to a development server

A public link opens one HTTP port on the host's loopback to anyone who has the link, in any browser and without signing in. It works for 24 hours or until it is revoked. Nothing else on the host can be reached through it, and Seszat's own port is refused. The page must use relative addresses for its API and hot reload.

Seszat keeps the list and decides every connection. The embedding application owns the public transport. It passes `devLinks` in its host layers, publishes the list on its gateway and opens connections through the `dial` function it receives (see `HostDevLinksContext` in `apps/server/src/HostExtension.ts`). Without it, the environment does not advertise the `devLinks` capability and agents do not see the tools.

- `client.rpc("devLinks.create", { threadId, port, path })` returns the link. Another call for the same thread and port returns the same link with the new path and does not extend it. A host has at most 16 links.
- `client.rpc("devLinks.revoke", { id })` closes open connections at once, even while the gateway is unreachable.
- `client.subscribe("devLinks.subscribe", {})` streams the list and whether the gateway is connected.

These calls need the `orchestration:operate` scope, also to read the list, because the URL is the credential. Only the environment owner's clients can make them. Other people on the host, guests and linked environments cannot. Agents in the owner's own conversations have `share_dev_server` and `stop_sharing_dev_server` for that conversation's links.

Links survive a server restart, and a stopped development server keeps its link. Settling, archiving or deleting the thread ends its links. Turning off `enablePreviewTunnel`, or a managed policy that does, closes connections and refuses new ones until it is on again.

## Personal Work for an assistant

A personal assistant can record an owner's assignments as tasks in a Nostreka Tasks server, read them back and close them. The server offers this only when `userdata/personal-work.json` exists in its data directory when it starts:

```json
{
  "tasks": { "server": "https://tasks.example", "tokenFile": "/path/to/tasks-token" },
  "owners": [
    {
      "subject": "owner-subject",
      "account": "tasks-member-subject",
      "tokenFile": "/path/to/owner-token"
    }
  ]
}
```

Each owner calls `POST /api/internal/tetra/{personal-work, personal-work-read, personal-work-settle, work-projects, work-tasks}` with `Authorization: Bearer <the contents of that owner's tokenFile>` (at least 32 characters). An owner reaches only Tasks projects whose `nostreka.members` metadata names its `account`. The server writes to Tasks as `seszat` with the token in `tasks.tokenFile`. `tasks.server` must use HTTPS, or HTTP to a loopback address. The token files are read for every request, so rotating a token takes effect without a restart. Changes to `personal-work.json` itself take effect only after a restart. An invalid file is logged and leaves the routes off.

## Development

Run `pnpm run typecheck` and `pnpm run test` in the repository root. The server build includes dependency licenses in `dist/server/THIRD_PARTY_NOTICES`.

GitHub Actions runs the checks, build, and packaging on pull requests and branch pushes. Pushing a `vMAJOR.MINOR.PATCH` tag to `nostreka/seszat` runs the same steps and requires all workspace package versions to match the tag. A separate job checks that the tag still points to the tested commit and that the commit belongs to `main`. It attests all four archives and `SHA256SUMS` from that run and publishes them as a GitHub Release.

## Credits and license

Thank you to **T3 Tools, Inc.** and [everyone who contributed to T3 Code](https://github.com/pingdotgg/t3code/graphs/contributors) for the server, provider integrations, and orchestration system at the heart of Seszat. They shared that work under the [MIT license](https://github.com/pingdotgg/t3code/blob/v0.1.17/LICENSE).

Seszat is based on T3 Code commit [`7d83e0c`](https://github.com/pingdotgg/t3code/commit/7d83e0cad934e53da313b1e4e410695d9706669d). The Seszat fork was started by [Kacper Bąk](https://github.com/i-kacba).

Seszat uses the [MIT license](LICENSE) and retains the original copyright notice. The license grants no rights to T3 Tools, Inc.’s names, logos, or branding. See the [upstream trademark policy](https://github.com/pingdotgg/t3code/blob/v0.1.17/TRADEMARK.md).
