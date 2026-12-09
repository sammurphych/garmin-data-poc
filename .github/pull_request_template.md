<!--
Write for someone who has never seen this repo. They have the diff and this page, nothing else.
Plain technical English: short words, short sentences, active voice. Say who or what acts
(a DAG, the server, CI, Cube). Explain a term the first time you use it. No filler such as
"it's worth noting", and no sections for your own process (Decisions, Notes, Alternatives).
Delete these comments and any section that doesn't apply.
-->

## What

<!-- One or two sentences. Name the part of the system (ingest, transform, Cube, MCP,
dashboards, server, infra), what it did before and what it does now. -->

## Why

<!-- The problem this fixes, or what it lets you do. Drop this section if "What" already says it. -->

## How it works now

<!-- Only for a change in behaviour, such as a DAG, a deploy step or an alert.
Walk through the new behaviour in numbered steps. -->

## Changes

<!-- One short bullet per file or area. Name the file and stop, unless the diff
doesn't show the reason. -->

-

## Testing

<!-- What you ran and what you saw. "CI" alone is fine for a small change. -->

## After merge

<!-- Steps the diff can't show: a server command, a new secret, a `terraform apply`. -->

---

- [ ] No secrets, tokens, health data or personal details in the diff or this description (the repo is public)
