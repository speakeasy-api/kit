---
name: announce-kit-release
description: Use when asked to announce the latest Kit release, post release notes, or share what changed since the last version in Slack with engineers building and using Kit.
---

# Announce a Kit release to engineers

Confirm HEAD is the published release tag and the base is its immediately preceding release tag. Stop if the checkout or tags don't match. Read `gh release view <tag> --json isDraft,body,url`. Stop if the release is missing or `isDraft` is true. Use the returned URL for the release link and the body for published findings and upstream sources. Follow `.agents/skills/release-notes/research.md` to check the range and PRs independently for engineering details.

## Select what matters today

Write like a teammate to engineers who use and build Kit daily. Start with `*Kit vX.Y.Z*` and the most important takeaway. A small fix can be one sentence and a link. Aim for 150–220 words for a substantial release; expand for significant workflows or essential migration details. No fixed sections or bullet count.

- What should I try in my next session? Give a useful command or short example and any surprising limitation.
- What do I need to change? Name the affected audience and the specific migration or restart step.
- What matters when debugging or maintaining Kit? Explain changes to defaults, failure modes, performance or architecture when they affect a decision. Link directly to the relevant PR for measurements or architectural changes. Never run benchmarks.

Use these questions to select material, not as a checklist of headings. Skip generic install instructions, file tours, emoji and marketing. End with `<release-url|Release notes>` using the published URL.

## Deliver and verify

1. Use the Slack channel ID from `SLACK_CHANNEL_ID` in the environment, or an explicit channel ID supplied in the task. Pass this ID directly to Slack tools; do not search, list, or resolve channels by name. The configured ID remains valid if the channel is renamed. If no channel ID is supplied, stop and ask for one rather than guessing a destination.
2. Inspect the exact payload before drafting or sending. Use Slack `mrkdwn` with single-asterisk bold, inline code for commands and `<url|label>` links. If a code block is needed, put each triple-backtick fence on its own line without a language label. Keep links outside code blocks.
3. If the user explicitly asked to post, send the announcement directly. Otherwise, create a draft for review. Post only to the supplied channel ID; fail if it is invalid or inaccessible, and never substitute another destination.
4. Read the sent message back from Slack and verify that the title, code and release link render correctly. For a restricted bot explicitly known to lack history access, instead inspect the actual message returned in Slack's successful send response: verify the channel matches the supplied channel ID, a message timestamp is present, and the returned text preserves the bold title markers and unlabeled, correctly delimited code blocks. In both paths, require the actual returned message text to contain `<release-url|Release notes>` with the exact published URL outside any code block before accepting the send. The restricted path verifies the send response, not a later history read. A bare success acknowledgement or the original outgoing payload is not sufficient; fail if the response lacks the posted message. If the message is malformed, replace or delete it when Slack tools allow that; otherwise post one corrected copy and report that the malformed message requires manual deletion.
5. For a sent announcement, retrieve its permalink through Slack tools using the verified channel and message timestamp. Return the Slack message or draft link.
