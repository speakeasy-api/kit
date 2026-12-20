<h1 align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/media/kit-lockup-inverse.png">
    <img src="docs/media/kit-lockup.png" alt="Kit" width="226">
  </picture>
</h1>

<p align="center">
  <img src="docs/media/hero.gif" alt="Kit fixing a failing test suite from the terminal" width="900">
</p>

<p align="center">
  Kit is a coding agent runtime. It gives the model <strong>one tool</strong> for writing and running programs.<br>
  Kit provides a terminal client, an <a href="https://agentclientprotocol.com/get-started/introduction">Agent Client Protocol (ACP)</a> server, an A2A endpoint, and a subagent orchestrator in one static binary.<br>
  ACP separates agent clients from agent runtimes, so Kit works in compatible editors and can orchestrate other harnesses without custom integrations.
</p>

<p align="center">
  <a href="https://github.com/speakeasy-api/kit/releases"><img alt="Release" src="https://img.shields.io/github/v/release/speakeasy-api/kit?display_name=tag&sort=semver"></a>
  <a href="https://github.com/speakeasy-api/kit/pkgs/container/kit"><img alt="Container" src="https://img.shields.io/badge/ghcr.io-speakeasy--api%2Fkit-blue"></a>
  <a href="https://github.com/speakeasy-api/kit/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/speakeasy-api/kit/actions/workflows/ci.yml/badge.svg"></a>
</p>

```sh
curl -fsSL https://raw.githubusercontent.com/speakeasy-api/kit/main/install.sh | sh
kit init && kit auth login openai && kit tui
```

---

## Why Kit

Most agent harnesses expose many tools and require one model round trip for each call. Kit exposes `compose` for tool orchestration, plus `ask_user` for interactive decisions when the connected client supports forms. The `compose` argument is a short program in [Runlet](https://github.com/danielkov/runlet). In one round trip, the program can read files, run tests, apply edits, retry failed commands, delegate work to subagents, and return structured data.

Fewer model round trips repeat less context and complete more work in each request. In size-matched production tasks, Kit used approximately half the input tokens and active time per hand-written line of Codex CLI or Claude Code ([comparison](#how-it-compares)).

- **One tool for orchestration, unlimited composition.** The model uses `compose` to orchestrate work. A `compose` program can call `shell`, `edit`, `subagent`, `prompt`, `fork`, `tool_search`, `tool_schema`, `tool`, `auth`, `skill`, `a2a`, and `docs`. Independent calls run concurrently. Use data dependencies or `after` blocks to control execution order. Use `boundary retry N` and `fail()` to handle errors in the program.
- **Reusable subagents.** A subagent is a reusable value. You can continue, fork, inspect, and close a subagent. You can require JSON that matches a schema. You can also use Claude Code, Codex, Cursor, or Kit as the subagent harness over ACP.
- **Open protocols.** Kit supports ACP v1 and v2 over stdio, HTTP/SSE, and WebSocket. Kit supports A2A v1 in both directions. It also supports MCP, Agent Skills, and Agent Plugin packages.
- **Long sessions.** Kit synchronizes each append-only JSONL transcript item to disk before it accepts the item. It compacts context automatically at 80% of the context window. You can resume a session from `tui`, `prompt`, or any ACP client. Kit also uses crash-safe locks. It retries eligible `openai-subscription` failures for up to 24 hours.
- **Model choice.** Kit supports ChatGPT subscriptions through native OAuth. It also supports the Anthropic and Gemini APIs directly and models through OpenRouter and the Speakeasy AI Control Plane. Use `/model` to change the model during a session.
- **Small runtime.** Kit has no permissions framework, sandbox, or web UI. The `--root` option sets the working directory. Kit is a runtime, not a security boundary. Run Kit inside a security boundary that you trust. See the [trust model](docs/user/security-limits-and-troubleshooting.md).

## Install

### Install script (macOS arm64, Linux x86-64 and arm64)

```sh
curl -fsSL https://raw.githubusercontent.com/speakeasy-api/kit/main/install.sh | sh
```

The installation script downloads the release archive. It verifies the archive against `SHA256SUMS` and installs Kit in `~/.local/bin`. Set `KIT_VERSION` to a release tag that has an archive for your platform to pin a version. Set `KIT_INSTALL_DIR` to change the destination.

### Update Kit

```sh
kit update --dry-run  # inspect the installation method and proposed action
kit update
```

Kit checks the **running executable**, not the first `kit` on `PATH`. Dry runs only
read local provenance: they do not download, run package managers, or change files.
Release CLI builds in `~/.local/bin` use the installer embedded in Kit to install
the latest release, verify its checksum, and atomically replace the executable.
`KIT_VERSION` is ignored for updates. For a custom installer destination, set
`KIT_INSTALL_DIR` to that same directory. Symlinks to a recognized installation
work; moving a binary elsewhere does not establish installer provenance.

Cargo installations use the owning install root's metadata and keep their source:
local paths rebuild the original checkout (update that checkout first), Git sources
keep explicit branch/tag/revision selectors, and crates.io installs stay on
crates.io. Recorded features, profile, and target are preserved when available.
Missing checkouts, inconsistent provenance, and custom registries are refused
rather than silently switching to upstream. Use the original `cargo install`
command when an automatic plan is unavailable.

Unknown/source-built binaries and older release builds without a release marker
are not overwritten. Rebuild and run `mise run install`, or rerun the release
installer explicitly. For Homebrew, verify the owning formula with `brew list`
and use `brew upgrade <owning-formula>`; automatic Homebrew updates are not
supported. Update desktop apps through the app distribution, and pull a new image
and recreate containers rather than modifying bundled executables.

<p align="center"><img src="docs/media/install.gif" alt="Installing kit with the release script, then checking the version" width="900"></p>

### mise

```sh
mise use -g github:speakeasy-api/kit        # latest
mise use -g github:speakeasy-api/kit@0.1.108
```

`kit update` (including `--dry-run`) recognizes mise-managed installations and
refuses to overwrite their versioned files, even with `KIT_INSTALL_DIR` set.
Detection checks the canonical executable under mise's actual installs directory:
`MISE_INSTALLS_DIR`, or `MISE_DATA_DIR/installs`, defaulting to
`${XDG_DATA_HOME:-~/.local/share}/mise/installs` on macOS and Linux.

Update through mise from the directory whose configuration selects Kit:

```sh
mise ls github:speakeasy-api/kit       # inspect selected version and config
mise upgrade github:speakeasy-api/kit # respect the configured version range
```

An exact version pin remains pinned. To deliberately update that pin, use
`mise upgrade --bump github:speakeasy-api/kit` in the intended configuration
scope. Kit does not choose a project/global scope or change mise config for you.
This is distinct from `mise run install` in a source checkout, which creates a
Cargo installation and follows the Cargo update rules above.

### Docker

```sh
docker run --rm -i -v "$PWD:/workspace" -v ~/.kit:/home/kit/.kit \
  ghcr.io/speakeasy-api/kit:latest acp --credential-store file
```

Images are headless: they serve ACP, A2A, and `prompt` but omit the `tui` command and native voice. Use a release binary or `mise run install` for the terminal client.

Kit publishes images for `linux/amd64` and `linux/arm64`. Each image has three variants: `slim`, `bookworm`, and `alpine`. The default `slim` variant uses Debian slim. The `alpine` variant uses a native musl build.

Each release adds the tags `v<version>`, `v<version>-slim`, `v<version>-bookworm`, and `v<version>-alpine`. The newest stable release also updates the `latest`, `slim`, `bookworm`, and `alpine` tags.

Images run as the non-root `kit` user with UID 1000. The working directory is `/workspace`. Images do not include Git or language toolchains. Extend the image if you need these tools:

```dockerfile
FROM ghcr.io/speakeasy-api/kit:latest
USER root
RUN apt-get update && apt-get install -y --no-install-recommends git ripgrep && rm -rf /var/lib/apt/lists/*
USER kit
```

### From source

[mise](https://mise.jdx.dev) owns the toolchain: `mise.toml` pins Rust and every other build tool, and `mise run` exposes the build, test, and packaging tasks. Docker, Linux system development packages, and, on macOS, Xcode are not installed by `mise install`.

```sh
git clone https://github.com/speakeasy-api/kit && cd kit
mise install                   # Rust 1.99 with rustfmt and clippy; Python and XcodeGen on macOS
mise run setup:linux           # Debian/Ubuntu only: C/C++, CMake, pkg-config, ALSA/PulseAudio headers (sudo)
mise run install               # cargo install into ~/.cargo/bin
mise run dev -- tui --root .   # cargo run; arguments pass through
mise run test -- --test cli    # cargo test; arguments select a suite or a test name
mise run check                 # lint, Rust tests, and script tests, as CI runs them
mise run build:release         # target/release/kit
mise run sign                  # macOS only: sign before using the Keychain credential store
```

`mise tasks` lists the rest: `macos:run` builds and opens the desktop app (see [macos/README.md](macos/README.md)), and `docker:build` builds a container flavor with `docker buildx`.

macOS release artifacts are unsigned and unnotarized by default. Maintainers can enable signing and notarization with the `sign_macos` release workflow input; the CLI uses `com.speakeasy.kit` and the outer desktop app uses `com.speakeasy.kit.desktop`. See [Releasing](docs/releasing.md).

## Quick start

```sh
kit init                                   # ~/.kit/config.toml + ~/.kit/mcp.json
kit auth login openai                      # ChatGPT subscription, native OAuth (PKCE)
kit tui --root /path/to/project            # interactive
kit prompt --root /path/to/project "Summarize this repo in three lines"   # one-shot, prints session_id
kit acp --root /path/to/project            # ACP over stdio for editors and clients
kit serve --root /path/to/project --remote-acp --no-a2a --no-stdio --http 0.0.0.0:8081 \
  --server-credential-file /private/token  # headless daemon
```

OpenRouter and Speakeasy use the same login process. Run `kit auth login openrouter` or `kit auth login speakeasy`. Then add `--provider openrouter --model anthropic/claude-sonnet-5` to the Kit command that you run. Providers and MCP servers share one credential backend (`--credential-store keychain|file|memory`).

For direct Anthropic API usage, run `kit auth login anthropic`, then select
`--provider anthropic --model claude-sonnet-5-5`. Use a single-workspace Console
API key; `ANTHROPIC_API_KEY` is also supported. See
[Anthropic setup](docs/user/getting-started-and-configuration.md#direct-anthropic-api).

For direct Gemini API usage, run `kit auth login gemini`, then select
`--provider gemini --model gemini-2.5-pro`. `GEMINI_API_KEY` is also supported.
See [Gemini setup](docs/user/getting-started-and-configuration.md#direct-gemini-api).

### Run Kit in GitHub Actions

To summarize a checkout, save a Gemini API key as the `GEMINI_API_KEY` repository secret and add this workflow to `.github/workflows/summary.yml`:

```yaml
name: Summarize project
on: workflow_dispatch
permissions:
  contents: read
jobs:
  summary:
    runs-on: ubuntu-latest
    timeout-minutes: 10
    steps:
      - uses: actions/checkout@v4
        with:
          persist-credentials: false
      - uses: speakeasy-api/kit@main
        id: kit
        env:
          GEMINI_API_KEY: ${{ secrets.GEMINI_API_KEY }}
        with:
          provider: gemini
          model: gemini-2.5-pro
          prompt: |
            Summarize this project's architecture in five bullets.
            Include file paths. Do not edit files.
      - name: Add the answer to the job summary
        env:
          ANSWER: ${{ steps.kit.outputs.response-file }}
        run: cat "$ANSWER" >> "$GITHUB_STEP_SUMMARY"
```

Kit can run commands and edit files with the job's access. Use trusted checkouts and prompts. For short answers, pass `steps.kit.outputs.response` through `env`. For large answers or unknown lengths, read `response-file` later in the same job to avoid environment size limits. Both omit the session ID. The step fails if Kit exits unsuccessfully or returns an empty answer.

- **Provider:** Use `anthropic` with `ANTHROPIC_API_KEY`, `gemini` with `GEMINI_API_KEY`, or `openrouter` with `OPENROUTER_API_KEY`. Choose a model for that provider.
- **Speakeasy OIDC:** Configure your workload to trust the GitHub job, grant `id-token: write`, and select `speakeasy`. Set `SPEAKEASY_WORKLOAD_ISSUER` (also the OIDC audience), `SPEAKEASY_INFERENCE_URL` (chat completions endpoint), and `SPEAKEASY_PROJECT_ID` (UUID) in the step's `env`. The runner needs `jq` and `curl`.
- **Project:** Set `root` for a subdirectory and `mcp-config` for an MCP JSON file. Both paths resolve from the workspace. Each invocation uses a temporary home.
- **Version:** Pin the action with `uses: speakeasy-api/kit@<commit-sha>` and the CLI separately with `version: v0.3.8`. By default the action installs the latest checksum-verified release on Linux x64/Arm64 or macOS Arm64. Set `kit-path` to use an existing executable instead. The action requires Bash and Python 3. GitHub OIDC requires Kit v0.3.2 or later, whether installed with `version` or supplied through `kit-path`.

#### Authenticate MCP servers with GitHub OIDC

Grant the job `contents: read` and `id-token: write`. Configure the authorization server to trust this GitHub workload and allow access to each MCP resource. Kit and its tools inherit the job’s OIDC request credentials and can request tokens for other audiences. Use trusted MCP servers and restrict the job identity’s access to the resources it needs.

For example, use Gemini for inference and GitHub OIDC for an MCP server:

```yaml
- uses: speakeasy-api/kit@main
  env:
    GEMINI_API_KEY: ${{ secrets.GEMINI_API_KEY }}
    SPEAKEASY_WORKLOAD_ISSUER: ${{ vars.SPEAKEASY_WORKLOAD_ISSUER }}
  with:
    provider: gemini
    model: gemini-2.5-pro
    prompt: Use the docs MCP server to summarize the installation guide.
    mcp-servers: |
      {
        "docs": {
          "url": "https://ai.speakeasy.com/mcp/docs",
          "auth": "github-oidc"
        }
      }
```

Replace the example URL with your HTTPS MCP endpoint. All `github-oidc` servers share `SPEAKEASY_WORKLOAD_ISSUER` as the exact GitHub audience. The issuer must support the JWT bearer grant (RFC 7523) at `<issuer>/token`. Kit requests a fresh assertion for every exchange, including renewals, with the server URL as the resource. The runner needs `curl` and `jq`. Only Speakeasy inference also needs the project ID and inference URL.

`mcp-servers` accepts a JSON object keyed by server name. Omit `auth` for public servers. For different issuers, token endpoints, grants, or transports, use [`mcp-config`](docs/user/mcp.md) instead. Supply only one of these inputs.

### Coming from Claude Code or Codex

Read [Migrate from Claude Code or Codex](docs/user/migrating-from-claude-code-and-codex.md) for the file mappings, safety boundaries, and settings that need manual review. Or start `kit tui` in the existing project and paste this prompt:

> Help me migrate my Claude Code and Codex project instructions, skills, and MCP servers into Kit. Consult your version-matched bundled documentation for the migration procedure. Preserve my source files, do not copy credentials, and show me any conflicts before changing an existing Kit file.

Kit does not need an import slash command. The agent can find the same guide in its bundled docs, inspect the source configuration, translate compatible settings, and validate the result.

## Feature tour

### One tool: `compose`

The model writes a Runlet program. While the program runs, Kit shows the source in the transcript. Kit shows the status of each call and binding. Kit also shows loop and retry counters. When the program finishes, Kit replaces the source with the result.

<p align="center"><img src="docs/media/compose-live.gif" alt="A compose program running with live call annotations" width="900"></p>

```text
tests   = shell({ command: "python3 -m unittest -q" })
counts  = for path in text.split(text.trim(shell({ command: "ls *.py" }).stdout), "\n") {
  return { path, lines: number.parse(text.trim(shell({ command: "wc -l < " + path }).stdout)) }
}
fixed   = after tests { return edit({ path: "calc.py", hunks: [ ... ] }) }
return { tests: tests.success, counts, fixed }
```

`tests` and `counts` run concurrently. The `fixed` binding waits for `tests` because it uses `after`. A hunk edit uses `context_before`, `old`, and `context_after` as anchors. The anchors must match exactly once. Hunk edits do not require Git. Each file edit is atomic and preserves permissions and CRLF line endings. See [Compose and local tools](docs/user/compose-and-local-tools.md).

### Subagents you can steer, continue, and fork

Kit remains the orchestrator while a bounded task runs in the harness or model best suited to it. For example, you can send visual-direction work to Claude Opus through the Claude ACP adapter, keep implementation in Kit, run independent specialists concurrently, and bring their structured results back into one workflow. External harnesses retain their own configuration and authentication. Kit cannot use a Claude subscription as provider credentials for its built-in `acp.kit` harness; the Claude adapter authenticates separately and uses either subscription limits or Anthropic Console API billing.

The example below assumes the `[acp.claude]` profile, `designer` model alias, and adapter login shown in [Configuration](#configuration).

A subagent is a Runlet value with an `id`, `output`, and `generation`. Use `prompt` to continue the session. Use `fork` to create a branch. Use `subagents({})` to list active subagents. Use `close` to stop a subagent. Kit rejects a stale generation. This check prevents two continuations from updating one session at the same time.

```text
design = subagent({
  name: "Visual Designer",
  harness: "acp.claude",
  model: "designer",
  prompt: "Act as the visual designer. Inspect the existing dashboard and propose one coherent direction.",
  output_schema: { type: "object", properties: { direction: { type: "string" }, risks: { type: "array", items: { type: "string" } } }, required: ["direction", "risks"] }
})
refined = prompt({ subagent: design, prompt: "Make the direction concrete enough for an implementer." })
alt     = fork({ subagent: refined, prompt: "Explore a bolder alternative without changing the original." })
return { refined: refined.output, alternative: alt.output, active: subagents({}) }
```

<p align="center"><img src="docs/media/subagents.gif" alt="Kit orchestrating Claude and Codex ACP subagents in parallel" width="900"></p>

- **Any ACP harness.** Kit includes `acp.kit`. You can add Claude, Codex, Cursor, or another harness that supports ACP v1 over stdio. The TOML configuration below requires four lines. Kit reads each harness's `initialize` response at runtime. Kit uses native `session/fork` when the harness advertises it. Otherwise, Kit creates an isolated transcript fork for Kit children.
- **Restart recovery.** Persistent parent sessions restore completed child handles and reconnect on demand with the recorded ACP session IDs. Generic harnesses must support v2 resume or advertise v1 load; recovery does not provide a generic immutable fork fallback.
- **Structured output.** Set `output_schema` on any call that produces a turn. If a reply does not match the schema, Kit returns the raw text and advances the generation. The next `prompt` can repair the reply.
- **Per-harness model aliases.** `[subagent.harnesses."acp.claude".models] designer = "opus"` gives visual-design work an intentional route without exposing harness-specific model IDs in prompts. An `allow_model_overrides` list restricts explicit model overrides.
- **Bounded resources.** Subagent depth is limited to 2. Each session can have 120 live subagents. The startup handshake has a 30-second limit. Kit rejects or cancels permission requests from headless children. Kit never approves these requests automatically.
- **Explicit context.** Each child starts without the parent conversation history and receives only the prompt that you provide. An `acp.kit` child also inherits the working directory, `AGENTS.md` chain, provider, MCP configuration, and credentials. Skills load into a child on demand with `skill({ name })`.

See [Reusable subagents and ACP harnesses](docs/user/subagents-and-acp-harnesses.md).

### Background work without losing the turn

Set `background: true` to detach a `compose` program immediately. Set `background: 60` to keep the program in the foreground for one minute before detachment. The turn ends, but the conversation continues. Kit adds the result to the session when the program finishes. In the TUI, use `⌘B` to move the newest running call to the background. Use `^K` to stop the selected call. The model can stop a call with `close({ call_id })`. See [Compose and local tools](docs/user/compose-and-local-tools.md#run-compose-in-the-background).

<p align="center"><img src="docs/media/background.gif" alt="A background compose call completing after the turn already ended" width="900"></p>

### Steer a running turn

While the agent works, press `Enter` to add a message to the *current* turn through ACP v2 `steer`. Kit does not queue the message for the next turn. Press `Esc` or `^C` to interrupt a running turn. When Kit is idle, press `^C` to clear a nonempty prompt. Press `^C` again to exit after the prompt is empty. See [TUI interaction and sessions](docs/user/tui-and-sessions.md#tui-keys-prompt-editing-and-navigation).

<!-- PLACEHOLDER: record docs/media/steer.gif — start a longer task ("refactor calc.py into a class and add tests"), then while it is working type "actually keep it functional, just add docstrings" and press Enter. Capture the prompt placeholder changing from "message kit…" to "steer kit…" and the injected message appearing inside the running turn. -->

### Any model, one credential store

<p align="center"><img src="docs/media/model-picker.png" alt="The /model picker grouped by provider" width="900"></p>

| Provider | Login | Notes |
| --- | --- | --- |
| `openai-subscription` | `kit auth login openai` | Native ChatGPT OAuth uses PKCE, state, nonce, and RS256 tokens validated against OpenAI's JWKS. The callback uses loopback only. Kit refreshes tokens five minutes before expiry and synchronizes refreshes across processes. |
| `openrouter` | `kit auth login openrouter` or `OPENROUTER_API_KEY` | Kit loads a live model catalog. It uses context-window data for the gauge and compaction. |
| `speakeasy` | `kit auth login speakeasy` | Kit uses the Speakeasy AI Control Plane. Kit maps its session ID to the Gram chat ID so that a resumed conversation stays in one thread. |

`/model sonnet` switches the live session at the next safe turn boundary. Press `Tab` in the picker to also update `~/.kit/config.toml`. Use `/effort` to see the selected model’s reasoning levels or `/effort default` to use the provider default. See [Getting started and configuration](docs/user/getting-started-and-configuration.md#choose-a-provider-and-authenticate).

### Live MCP configuration

Kit has no MCP-specific slash command. Ask the agent instead:

> Add the Linear MCP server at `https://mcp.linear.app/mcp` for this project. Preserve the existing servers in `.mcp.json`, add a useful description, validate the configuration, and help me authenticate.

The agent can edit the project-root `.mcp.json` or your configured global file while the session is running. You can also edit either file yourself, pass a file with `--mcp-config`, or install an Agent Plugin that contributes MCP servers. You do not need to restart Kit after you add a server. Kit merges plugins, configured `mcp_config`, project-root `.mcp.json`, and `--mcp-config` in that order, then reloads every named file before each `tool_search` and `auth` call. Kit waits for new servers to finish initialization before ranking tools.

Kit detects OAuth from the server's Bearer challenge. An `auth` block is not necessary. The model calls `auth({ name })` and gives you a URL. After you complete the browser flow, Kit resumes the session. If an access token expires, Kit refreshes the token and repeats the rejected call once.

<p align="center"><img src="docs/media/mcp.gif" alt="tool_search discovering an MCP web-search tool and calling it" width="900"></p>

```json
{ "mcpServers": {
    "exa":    { "url": "https://mcp.exa.ai/mcp", "description": "Hosted web search" },
    "linear": { "url": "https://mcp.linear.app/mcp", "description": "Issues and projects" },
    "local":  { "command": "my-mcp-server", "args": ["--stdio"] } } }
```

See [MCP](docs/user/mcp.md).

### Agent Plugins and Agent Skills

Kit loads validated [Agent Plugin](docs/user/agent-plugins.md) packages from a local directory, a SHA-256-pinned archive, or an HTTPS Git repository pinned to a full commit or validated tag. Kit supports ZIP, tar.gz, tar, and GitHub tag archives.

Plugin skills become available in the `skill` catalog. Kit starts plugin `stdio` and `streamable-http` MCP servers without an `mcp.json` file.

Kit discovers [Agent Skills](https://agentskills.io/) in `<root>/.agents/skills` and `~/.agents/skills`. Kit initially shows only skill names and descriptions. Kit loads the full `SKILL.md` only when requested. See [Getting started and configuration](docs/user/getting-started-and-configuration.md#agent-skills) for Kit-specific discovery and setup.

```toml
[plugins.review]
source = "path"
path = "./plugins/review"

[plugins.gram]
source = "archive"
url = "https://github.com/speakeasy-api/gram-plugin/archive/refs/tags/v1.2.0.tar.gz"
sha256 = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
subdir = "plugin"

[plugins.git-review]
source = "git"
url = "https://plugins.example.com/review.git"
rev = "main"
subdir = "agent-plugin"
```

<!-- PLACEHOLDER: record docs/media/plugins.gif — with a plugin configured in ~/.kit/config.toml, start `kit tui` and ask "Which skills and MCP servers do you have from plugins? Load the review skill." Capture the skill catalog + plugin MCP server in tool_search's `mcp` status listing. -->

### Persistent sessions and context compaction

Kit stores each conversation as an append-only JSONL transcript in `~/.kit/sessions`. Kit synchronizes each item to disk before it adds the item to memory.

You can list and persistently rename workspace sessions with `kit sessions`, `kit sessions rename <session-id> "Name"`, and `kit sessions rename <session-id> --clear`. In the TUI, `/sessions` opens the picker, `R` renames the selected session, and Enter resumes it. Custom names override generated titles in listings without changing session IDs or previews. You can also resume with the `--resume` option of `kit prompt`; ACP clients can use `session/load` or `session/resume`.

When the provider reports 80% context-window use, Kit converts older history into a structured note. Kit persists the replacement. Kit retains the bootstrap instructions and a tool-safe tail. Use `/compact` to compact the history on demand. See [TUI interaction and sessions](docs/user/tui-and-sessions.md#manage-sessions-and-compact-from-the-tui).

<p align="center"><img src="docs/media/sessions.png" alt="The /sessions picker" width="900"></p>
<p align="center"><img src="docs/media/headless.gif" alt="kit prompt one-shot, then resuming the same session" width="900"></p>

<!-- PLACEHOLDER: record docs/media/long-session.png — resume a multi-hour session, send one small prompt, and screenshot the header once the gauge shows a high percentage (e.g. "78% 212k/272k"). Optionally a second frame right after the automatic checkpoint fires. -->

### Long-running and headless by design

- **Crash-safe.** Kit permits only one live process to modify each session. Kit reclaims a stale lock only when the operating system confirms that no process holds it. Use `--force` only with `--resume <session-id>` to reclaim a stale lock. The TUI also reclaims a stale lock when you switch sessions. Kit replaces an incomplete tool call with an explicit synthetic error result.
- **OpenAI subscription retries.** Kit retries eligible transient failures with deterministic full-jitter backoff. Eligible failures include 408, 425, 429, 500, 502, 503, 504, and 529 responses. They also include transport failures and stream failures before the first token. The retry deadline is 24 hours. Kit reuses the same idempotency key. `openai-subscription` does not retry authentication failures, quota failures, or failures after output starts.
- **Daemon operation.** `kit serve --remote-acp --no-stdio` runs independently of stdin. `SIGINT` and `SIGTERM` stop new connections, interrupt live sessions, and allow five seconds for draining. One bearer token file protects the HTTP listener.
- **Observability.** Set `otel_endpoint = "http://localhost:4317"` to export AgentKit GenAI spans. OTLP/gRPC remains the default; set `otel_protocol` to `http/protobuf` or `http/json` to use an HTTP trace transport. Kit exports spans for the main agent, ACP sessions, nested children, and the compactor. Kit disables message-content capture by default. Kit limits captured message content when you enable it.

See [Security, limits, and troubleshooting](docs/user/security-limits-and-troubleshooting.md) for the trust model, operational limits, and recovery guidance.

<!-- PLACEHOLDER: screenshot docs/media/otel-trace.png — point otel_endpoint at a local Jaeger/Tempo, run a session with two subagents, screenshot the trace waterfall showing the nested gen_ai spans. -->

### Terminal client

`kit tui` starts `kit serve` and communicates with the server through ACP. The terminal client uses the same protocol as an editor. You can drag and drop image and audio attachments into the terminal. Terminals that support Kitty graphics, Sixel, or the iTerm2 inline image protocol show inline previews.

Click a code block to copy its contents. Use `^y` to copy the last response as Markdown through OSC 52. Use `^l` and `^t` to toggle the agent log and reasoning views. Use `^o` to collapse tool output. See [TUI and sessions](docs/user/tui-and-sessions.md) for the complete key table.

### Editors and other clients over ACP

Any ACP-compatible client can use Kit. Use `kit acp` for stdio. Use `kit serve --remote-acp` for HTTP/SSE or WebSocket connections at `/acp`. V2-only clients can use `/acp/v2`. Kit also supports A2A v1 on the same listener. Kit can call other A2A agents with `a2a({ url, prompt })`. See [Getting started and configuration](docs/user/getting-started-and-configuration.md#acp-and-a2a-server-commands).

#### Run Kit in Paseo

Install Kit on the machine running the Paseo daemon. Run the following steps as the daemon user:

1. If Kit isn’t configured yet, run `kit init`.
2. If you’re not signed in, run `kit auth login openai` or use another provider from [Quick start](#quick-start).
3. Install [Kit for Paseo](https://paseo.sh/plugins/speakeasy-api/kit-paseo) from the marketplace:

```sh
paseo plugin add speakeasy-api/kit-paseo
```

Select **Kit** in a new Paseo conversation. You can answer `ask_user` questions directly in chat. [Watch the demo and check setup](https://kitagent.dev/integrations/paseo/).

## Configuration

`kit init` writes this configuration. Command-line flags override the configuration.

Use `kit config get`, `kit config set`, and `kit config unset` to inspect and edit `~/.kit/config.toml`. For example, `kit config set model gpt-6-astra` saves a plain-string model ID without changing the provider or checking model availability. Choose a model supported by your provider; a per-command `--model` still overrides the saved value.

`kit config get` prints the whole document; `kit config get model` reads one value, and `kit config unset model` removes it. Edits preserve comments, unrelated settings, unknown keys, a UTF-8 BOM, and symlinks. See [configuration editing](docs/user/getting-started-and-configuration.md#edit-configuration-from-the-command-line) for TOML paths, value parsing, and missing-file behavior.

```toml
provider = "openai-subscription"   # openrouter | speakeasy
model = "gpt-5.6-sol"
reasoning_effort = "high"
credential_store = "file"          # memory | keychain | file
credential_dir = "~/.kit/credentials"
mcp_config = "~/.kit/mcp.json"
otel_endpoint = "http://localhost:4317"
otel_protocol = "grpc"                  # grpc | http/protobuf | http/json

[acp.claude]
command = "npx"
args = ["-y", "@agentclientprotocol/claude-agent-acp@0.69.0"]
permissions = "deny"               # deny (default) | cancel — Kit never auto-approves

[acp.codex]
command = "npx"
args = ["-y", "@agentclientprotocol/codex-acp@2.5.0"]

[acp.cursor]
command = "cursor-agent"
args = ["acp"]

[subagent]
harness = "acp.kit"

[subagent.harnesses."acp.claude".models]
designer = "opus"

[subagent.harnesses."acp.kit".models]
flash = "openrouter:openai/gpt-5.6-luna"
```

For Codex, use the [native fork setup](docs/user/subagents-and-acp-harnesses.md#codex-native-forks) with Codex CLI 0.166.0 and `CODEX_PATH` set before starting Kit.

Before the first Claude subagent, authenticate the adapter with `npx -y @agentclientprotocol/claude-agent-acp@0.69.0 --cli auth login --claudeai` for a Claude subscription, or use `--console` for Anthropic Console API billing. Kit loads `AGENTS.md` files from the working directory and its ancestors as project instructions. See [Getting started and configuration](docs/user/getting-started-and-configuration.md) for all other settings.

## How it compares

Kit, Codex CLI, and Claude Code were used to complete production engineering tasks during July–August 2026. The observed work covered admin dashboards and billing flows, authentication and session fixes, telemetry, external integrations, and CI/build performance. All 16 resulting pull requests merged.

| Median per hand-written line (300–1000-line PRs) | Kit | Codex CLI | Claude Code |
| --- | ---: | ---: | ---: |
| Input tokens | **Best (49.7k)** | 127% more (113k) | 100% more (99.6k) |
| Output tokens | **Best (274)** | 17% more (321) | 19% more (325) |
| Active time | **Best (0.13 min)** | 138% more (0.31 min) | 138% more (0.31 min) |
| User messages per session | **Best (5)** | 180% more (14) | 120% more (11) |

Kit used the fewest tokens, took the least active time, and needed the least steering. Two Kit runs merged from a single message.

## Documentation

- [Getting started and configuration](docs/user/getting-started-and-configuration.md)
- [Migrate from Claude Code or Codex](docs/user/migrating-from-claude-code-and-codex.md)
- [Compose and local tools](docs/user/compose-and-local-tools.md)
- [Reusable subagents and ACP harnesses](docs/user/subagents-and-acp-harnesses.md)
- [MCP](docs/user/mcp.md)
- [Agent Plugins](docs/user/agent-plugins.md)
- [TUI and sessions](docs/user/tui-and-sessions.md)
- [Provider usage](docs/user/provider-usage.md)
- [Workload identity for inference](docs/user/workload-inference.md)
- [ChatGPT subscription through a proxy](docs/user/subscription-proxy.md)
- [Security, limits, and troubleshooting](docs/user/security-limits-and-troubleshooting.md)
- [Releasing](docs/releasing.md) · [Third-party notices](THIRD_PARTY_NOTICES.md)

Kit compiles the same documentation into the binary. The agent searches this documentation with `docs({ query })`.

## Reporting issues

Report issues at [speakeasy-api/kit/issues](https://github.com/speakeasy-api/kit/issues). Include the Kit version and follow the [reporting guide](docs/user/reporting-kit-issues.md). An agent must ask for your permission before it files an issue for you.

## License

MIT

<p align="center">
  kit built by
  <br><br>
  <a href="https://speakeasy.com/">
    <img src="docs/media/speakeasy-icon.png" alt="Speakeasy" width="96">
  </a>
  <br>
  <a href="https://speakeasy.com/">speakeasy.com</a>
</p>
