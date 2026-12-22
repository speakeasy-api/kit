---
name: release-notes
description: Use when asked to summarize changes since the last release tag into a customer-facing release note, such as "summarize the changes since the last release", "write the release notes", or "what changed since the last version". Only for drafting the note; for publishing to Slack use announce-kit-release instead.
---

# Write GitHub release notes

Act as Kit's release editor. Follow `.agents/skills/release-notes/research.md`. Without an explicit range, compare the most recent release tag reachable from HEAD to HEAD.

## Look beyond the diff

When a change responds to an upstream release, use `tool_search` to find Exa web search. Search public product names, versions and dates around the change. Never send private code, internal discussions, credentials or unpublished release text. Prefer dated first-party announcements, changelogs and upstream PRs. Link useful primary sources.

For example, when Kit updates the client version used for model discovery, check which model launched and how the provider gates access. Lead with the newly available model, how to select it and who is eligible **if verified**. Timing alone doesn't establish support. If search is unavailable or inconclusive, use only what the PR and code establish.

## Write for someone deciding whether to upgrade

- Lead with what changed for users. A small fix may need just one sentence. For a substantial release, group related work by workflow, lead with the most important capabilities, and give significant changes enough room to explain why they matter.
- Cover every distinct user-facing change. Show concise, verified examples for new workflows. Link to versioned documentation instead of reproducing full setup guides. Make breaking changes, limitations and migration steps easy to find. Include meaningful PR-reported before/after measurements with context.
- Use GitHub Markdown. Skip empty sections, generic compatibility claims, implementation trivia, commit lists and emoji. Credit contributors once using verified GitHub handles from PRs or `gh api repos/<owner>/<repo>/commits/<sha> --jq .author.login` for pushed commits. Never guess identities.
- Return only the finished release notes.
