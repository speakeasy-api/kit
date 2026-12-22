# Releasing Kit

Kit's source and binary releases are public at
[`speakeasy-api/kit`](https://github.com/speakeasy-api/kit).
GitHub Actions builds and publishes release artifacts on demand.

## Publish a release

Ordinary pull requests do not update release versions.

Wait for the **ci** push run on the exact `main` commit to succeed. A passing
pull request run alone does not qualify. If the push run failed, fix the failure
or rerun the failed jobs before dispatching the release.

In GitHub, open **Actions > release**, select **Run workflow** on `main`, and run
it. With `sign_macos` enabled by default, the workflow signs and notarizes the
macOS CLI when Apple credentials are configured (an admin must accept all
required Apple agreements in App Store Connect). If notarization fails because
an Apple agreement is pending, `publish` is blocked for every platform; either
have the Apple Account Holder accept the agreement and rerun the failed jobs,
or start a fresh workflow dispatch with `sign_macos` unchecked if an unsigned
macOS release is acceptable (rerunning an existing dispatch reuses its original
inputs). Do not create or push the release tag first.

The workflow checks that the approval environment requires a reviewer. It then
verifies that the version in `Cargo.toml` matches the latest release
tag, then examines commits since that tag. Any breaking commit advances the minor
version; other commits advance the patch version. It prepares a release commit that
updates only `Cargo.toml` and `Cargo.lock`. It reuses the source commit’s CI
results for formatting, Clippy, and tests. Artifact builds and release notes use
the versioned commit. On resume, the workflow checks that the tagged tree matches
the reconstructed version bump.

After every required build succeeds, the workflow atomically advances `main` to the
release commit and creates the release tag. If `main` advances while the workflow is
running, the release stops without updating either ref and must be run again. A
rerun of the failed jobs resumes publication when the release commit and tag were
pushed but a later publishing step failed. If Verify says that the candidate
predates workload token commands, rerun the failed publishing jobs in the original
release workflow run shown in the error. That run already generated release notes
before pushing the tag. If its legacy Slack announcement cannot authenticate,
verify whether Slack received the message before announcing manually.

### Approve both announcements

After the tag is pushed, `stage-release` uploads the binaries to a draft GitHub
release. Open the run summary and check **both** the release notes and the
Slack text in the staging summary. The `release-copy-<attempt>` artifact holds
the source files. The tag and workflow artifacts are public; the draft GitHub
release is not published yet.

Choose **Review deployments**, select `kit-release-approval`, and approve to
publish both messages. One reviewer is enough, including the person who started
the run. Reject to stop publication. To regenerate the copy, start a new run on
`main`; the workflow reuses the tag and refreshes the draft. Do not edit the
GitHub draft: if the notes no longer match the staged artifact, publication
stops. Rerunning only a failed job does not regenerate the messages.

The atomic push authenticates with the repository's write-enabled `kit-release`
deploy key. Add **Deploy keys** to the `main` ruleset bypass list and store that
key's private half in the repository Actions secret `RELEASE_DEPLOY_KEY`. The
default `GITHUB_TOKEN` cannot bypass the pull-request and status-check rules.

The newly built Linux Kit CLI reviews every change since the previous release and
writes the GitHub release notes before the workflow attaches the archives and
checksums. Kit uses the `release-notes` skill with the `RELEASE_NOTES_MODEL` model
through Speakeasy inference at medium reasoning effort. Both drafting sessions read PRs
for context and use only performance measurements reported there. The notes
job can search public upstream announcements through keyless Exa MCP. If
search is unavailable, it uses repository evidence. The Slack drafting session reads the
notes preview and checks the PRs for engineering details.

## Container build cache

Keep **Sticky Disk Branch Protection** enabled for this repository in Blacksmith.
The release builders reuse compiled dependencies across releases. Only `main`
should be able to save changes to those caches. On other branches, check the
builder’s post-job log for a denied sticky disk commit.

## Speakeasy workload identity

The `release-notes` and `announce-release` jobs store no inference or MCP
credentials. Each job runs in its own GitHub environment with `id-token: write`
and authenticates to Speakeasy with the job's GitHub OIDC token:

| Job | GitHub environment | Upstream Slack credential |
| --- | --- | --- |
| `release-notes` | `kit-release-notes` | None. Exa search does not use the Slack credential. |
| `announce-release` | `kit-release` | The shared Slack bot credential. |

Both jobs pin [Run Kit](https://github.com/speakeasy-api/kit-action) by commit,
not the CLI. Each job downloads `kit-linux-x64` from the current workflow run,
checks the executable’s version against the release candidate and passes its
absolute path as `kit-path`. This skips release lookup and installation, even
when resuming a release. Update the shared action pin when changing the
wrapper; keep `kit-path` so the smoke test exercises the build being shipped.

The action configures `github-oidc-token.sh` as
the workload `tokenCommand` for inference and, in the announcement, for the
Slack MCP server. Kit runs the script for every exchange (inference, MCP,
renewals and built-in subagents), so each exchange presents an unused GitHub
token. Speakeasy accepts each GitHub token only once, and GitHub tokens expire
after about five minutes, so a token saved once at job start would not work.

Kit and its tools run with the job's GitHub OIDC request credentials
(`ACTIONS_ID_TOKEN_REQUEST_URL` and `_TOKEN`) in their environment, as any step
of a job with `id-token: write` does. A tool, including one steered by a prompt
injection, can therefore request GitHub tokens for this job's subject until the
job ends. Speakeasy admits that subject only as the Kit release agent, so this
grants nothing beyond the access the job already has. Keeping the credentials
from Kit's tools would require running Kit as a separate OS user, which this
workflow does not do. Only the two editorial responses are uploaded for review. The token script,
configuration and session files stay on the runner.

### Speakeasy setup

1. Attach the Slack MCP server to a shared authorization server and give it a
   hosted address. Note the shared server's issuer URL
   (`https://<host>/oauth/usi/<id>`).
2. Create an agent identity with `inference:execute` on the project and
   `mcp:connect` on the Slack MCP server. The agent's owner also needs
   `inference:execute`.
3. Trust GitHub Actions (`https://token.actions.githubusercontent.com`) and admit
   two exact subjects for the agent:
   `repo:speakeasy-api@<owner-id>/kit@<repository-id>:environment:kit-release-notes`
   and
   `repo:speakeasy-api@<owner-id>/kit@<repository-id>:environment:kit-release`.
   The repository uses immutable subject IDs, so the owner and repository names
   carry their numeric IDs. Admit each rule on the same tier as the trust entry
   that the MCP server and inference project resolve.
4. On the Slack MCP server, under the apps that sign in without a browser, choose
   the shared Slack credential for the `kit-release` subject only.

### Slack credential prerequisites

The drafting job reads mutable research without Slack access. The separate
posting job has no repository checkout and receives the approved message as
its only project file. Keep these limits on the publisher's access:

- The Slack bot belongs only to the release channel and has `chat:write`, without
  `chat:write.public` or `im:write`, and the app's App Home Messages tab is off.
  It can then post only to channels it belongs to, not to public channels or
  users' direct messages.
- The Slack MCP server exposes only posting and permalink retrieval.
- Releases run only from `main`.

### GitHub setup

Create the `kit-release-notes` and `kit-release` environments and allow only the
`main` branch to deploy to them. Speakeasy admits only jobs in these
environments, so any job that can authenticate as the agent must run from
`main`.

Use a third environment, `kit-release-approval`, for the `publish` job. Allow
only `main`, require a review from `@danielkov` or `@speakeasy-api/dev-gram`,
allow self-review and disable administrator bypass. Configure this before the
first run: GitHub creates missing environments without protection rules. This
environment needs no Speakeasy or Slack access.

Configure these values on the two Speakeasy environments (or once on the repository), except
`SLACK_MCP_URL` and `SLACK_CHANNEL_ID`, which only `kit-release` needs:

| Kind | Name | Value |
| --- | --- | --- |
| Variable | `SPEAKEASY_WORKLOAD_ISSUER` | Issuer URL of the shared authorization server. It is also the GitHub OIDC audience. |
| Variable | `SPEAKEASY_INFERENCE_URL` | Speakeasy chat completions endpoint, for example `https://ai.speakeasy.com/chat/completions`. |
| Variable | `SPEAKEASY_PROJECT_ID` | Project that grants the agent inference. |
| Variable | `SLACK_MCP_URL` | Hosted HTTPS address of the Slack MCP server, exactly as the server advertises it. |
| Variable | `SLACK_CHANNEL_ID` | Stable Slack channel ID, not its name. Resolve it once during setup; releases use the ID directly. |

`RELEASE_NOTES_MODEL` must be available through Speakeasy inference. Kit never
falls back to another credential when a workload exchange fails.

## Slack announcement smoke test

After the GitHub release and container images are published, `announce-release`
runs the released CLI with only the approved message in its project directory.
Kit posts that text verbatim to the configured Slack channel ID
through MCP tools, checks the posted message returned by Slack, and retrieves its
permalink. It does not search for the channel, so renaming it does not break the
announcement destination.
This exercises MCP discovery and tool calling, and workload
identity authentication for both MCP and inference. The bot does not need
channel-history access: the delivery session verifies the actual
message, channel, timestamp, and formatting in the send response instead of
fetching channel history. Verification is performed by the agent, not an
independent Slack API assertion. The job fails if configuration is missing, an
exchange is refused, Kit fails, or its final response is not a single Slack
message permalink. The permalink is written to the job summary.

The MCP must expose posting with the actual posted message in its response and
permalink retrieval. Invite the bot to the target channel and grant `chat:write`.
The bot must be a channel member with this scope; MCP authentication and channel
lookup can succeed even when posting would fail with `not_in_channel`.
The announcement does not use channel lookup, message search, or channel-history
tools. The final permalink must refer to the configured channel ID.

If Kit exits successfully but returns an invalid permalink, the job logs up to
8 KiB of its answer. A CLI failure stops the action before it exposes an answer.
The job does not upload the MCP config, token files, or Kit session as an artifact.

An announcement failure marks the workflow failed but does not roll back the
already published release. Before rerunning the announcement job, check Slack:
if posting succeeded but verification failed, a rerun can produce a duplicate.

## macOS signing and notarization

By default (`sign_macos: true`), the release workflow signs and notarizes the
standalone macOS Mach-O executable with the code-signing identifier
`com.speakeasy.kit` using the Hardened Runtime and submits it to Apple's notary
service before archiving `kit-vVERSION-aarch64-apple-darwin.tar.gz`. This Developer
ID distribution does not require an Apple App ID or provisioning profile.

If `sign_macos` is disabled (or if no Apple credentials are configured), the
workflow publishes an unsigned, unnotarized macOS archive, which macOS may require
users to explicitly allow in security settings.

Create the credentials as follows:

1. In Keychain Access, use **Certificate Assistant > Request a Certificate From
   a Certificate Authority** to save a certificate signing request (CSR).
2. In Apple Developer **Certificates, Identifiers & Profiles**, create a
   **Developer ID Application** certificate from that CSR. If that option is not
   available for your role, ask the team's Account Holder to create it. Import
   the downloaded certificate on the Mac that created the CSR.
3. In Keychain Access, export the Developer ID certificate together with its
   private key as a password-protected PKCS#12 (`.p12`) file. Record the exact
   identity shown by `security find-identity -v -p codesigning`. It normally has
   the form `Developer ID Application: <Organization> (<TEAM_ID>)`.
4. In App Store Connect **Users and Access > Integrations**, create a team API
   key that can access the notary service. Record its key ID and issuer ID, and
   retain the downloaded `.p8`; Apple does not allow it to be downloaded again.
5. Store the `.p12`, its password, and the `.p8` in the company's secret manager.
   Configure these repository Actions secrets:

   - `MACOS_CERTIFICATE_P12_BASE64`: base64-encoded `.p12`
   - `MACOS_CERTIFICATE_PASSWORD`: `.p12` export password
   - `MACOS_SIGNING_IDENTITY`: exact Keychain identity from step 3
   - `APPLE_API_KEY_P8_BASE64`: base64-encoded `.p8`
   - `APPLE_API_KEY_ID`: App Store Connect API key ID
   - `APPLE_API_ISSUER_ID`: App Store Connect issuer ID

For example, from a trusted Mac authenticated to GitHub CLI:

```sh
repo=speakeasy-api/kit
base64 < DeveloperIDApplication.p12 | gh secret set MACOS_CERTIFICATE_P12_BASE64 -R "$repo"
read -r -s 'p12_password?P12 password: '; echo
printf %s "$p12_password" | gh secret set MACOS_CERTIFICATE_PASSWORD -R "$repo"
unset p12_password
printf %s 'Developer ID Application: Example Corp (TEAMID)' | gh secret set MACOS_SIGNING_IDENTITY -R "$repo"
base64 < AuthKey_KEYID.p8 | gh secret set APPLE_API_KEY_P8_BASE64 -R "$repo"
printf %s 'KEYID' | gh secret set APPLE_API_KEY_ID -R "$repo"
printf %s 'issuer-uuid' | gh secret set APPLE_API_ISSUER_ID -R "$repo"
```

With `sign_macos` enabled, the workflow fails on a partial credential configuration
or a signing or notarization error. If none of these secrets are configured, it
still publishes the standalone macOS archive unsigned and unnotarized.
With `sign_macos` disabled, credential checks and Apple signing and notarization
are skipped.

## Verify a release

Install a specific published version from a clean environment:

```sh
mise use github:speakeasy-api/kit@0.1.83
kit --version
```
