# Seszat

**A self-hosted engine for building applications around coding agents.**

Seszat is an **unofficial fork of [T3 Code](https://github.com/pingdotgg/t3code)**, based on [v0.1.16](https://github.com/pingdotgg/t3code/tree/v0.1.16). It is developed independently by Nostreka. T3 Tools, Inc. is not affiliated with Seszat and does not maintain or endorse it.

> **Project status** · Only this overview and the MIT license are public so far. The engine source and npm packages are still unpublished.

## Why we forked T3 Code

We wanted to put an agent conversation in a browser tab. Closing the tab should leave the agent running. Reopening it should bring back the conversation, including any questions the agent asked while we were away.

T3 Code already had the foundation we needed. Its server runs agents on your machine, talks to the provider tools you already use, and keeps threads available across clients. Its desktop, web, and mobile apps make that useful out of the box.

We built Seszat to give developers that foundation as a standalone service. We’re using it to build [Nostreka](https://github.com/nostreka/nostreka), a desktop browser for working with coding agents.

## What changes in Seszat

- **Bring your own interface.** The server runs headless. Use the CLI from a terminal or the TypeScript SDK and protocol definitions to build a client. Your app decides how to present conversations, approvals, and results.
- **Start a thread before choosing a repository.** Each new conversation can start in a scratch directory. Attach a folder or Git worktree when the task needs one, then detach it without losing the conversation.
- **Search across conversations.** A client or agent can find a message in an accessible thread, including an archived one, and read the exchange around it. Permission to read a thread does not grant access to its files or control of its agents.
- **Delegate across machines.** An agent can hand a task to another agent on the same host or a paired host, follow up with the same agent, and collect the result. The receiving host chooses a model under its own routing rules.

A single host stores history in SQLite and can run on its own. Seszat sends no product telemetry. Model providers and tools you authorize may still send data to their own services.

If you want a ready-to-use app for working with agents today, we recommend [T3 Code](https://t3.codes).

## Credits and license

Thank you to **T3 Tools, Inc.** and [everyone who contributed to T3 Code](https://github.com/pingdotgg/t3code/graphs/contributors) for the server, provider integrations, and orchestration system at the heart of Seszat. They shared that work under the [MIT license](https://github.com/pingdotgg/t3code/blob/v0.1.16/LICENSE).

Seszat is based on T3 Code commit [`64fe9a6`](https://github.com/pingdotgg/t3code/commit/64fe9a63cd58b36bf61ef950796c1a2f7fcfcbff). The Seszat fork was started by [Kacper Bąk](https://github.com/i-kacba).

Seszat uses the [MIT license](LICENSE) and retains the original copyright notice. The license grants no rights to T3 Tools, Inc.’s names, logos, or branding. See the [upstream trademark policy](https://github.com/pingdotgg/t3code/blob/v0.1.16/TRADEMARK.md).
