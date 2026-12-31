# Security, Limits, and Troubleshooting

Kit is a coding agent runtime, not a security boundary. Treat the model, prompts, configured ACP harnesses, MCP servers, and remote A2A agents according to the access they receive. For command-specific options, use `kit --help` and `kit <command> --help`; this page describes behavior and boundaries rather than every CLI flag.

## Trust model and working directory

`--root` selects Kit's working directory and project context; it is **not a sandbox**. Kit canonicalizes the directory at startup and rejects a missing path (`could not open working directory`) or a non-directory (`working directory is not a directory`). An ACP client must open exactly that project context and cannot add `additional_directories`.

The root does not confine processes:

- `shell` starts the platform shell with the root as its current directory. The command can read or change anything allowed by the Kit process, including paths outside the root, the network, and inherited environment variables.
- ACP subagents are child processes started directly from trusted local `command` and `args` profiles. Their current directory and ACP root are the optional `subagent.cwd`, or Kit's root when it is omitted. They inherit normal child-process host access; selecting a directory or harness is not isolation.
- MCP stdio servers are local processes, while MCP HTTP servers and A2A agents are remote trust domains. Tool arguments, prompts, and returned data cross those boundaries.
- `edit` resolves relative paths from Kit's working directory, but also accepts `..`, absolute paths, and paths through symlinks. It can change any filesystem path allowed by the Kit process.

Kit has no general permissions or interactive approval framework for its own tools. The fact that only `compose` is model-visible organizes tool use; it does not make hidden `shell`, `edit`, subagent, A2A, or MCP calls harmless. Review requested work and run Kit with the least host, repository, network, and account access appropriate for it.

## A2A network exposure and remote-agent trust

`kit serve` starts an HTTP listener and serves ACP on stdio by default. A2A is enabled by default; `--remote-acp` adds ACP at `/acp`, and `--no-a2a --remote-acp` exposes only remote ACP. `--no-stdio` requires `--remote-acp` and makes the foreground server independent of stdin for daemon or service-manager use. When no address is configured, Kit binds an available loopback address (`127.0.0.1:0`). Use `kit acp` when no HTTP listener is wanted.

Without `--server-credential-file`, the HTTP listener performs no authentication or authorization, and the A2A Agent Card advertises no security requirements. Every client that can reach the listener can submit work to a Kit agent with the configured root and tools. When a credential file is configured, it must contain one non-empty bearer token, optionally followed by one newline; Kit requires that token on every A2A and remote ACP application request (browser CORS preflight is unauthenticated) and advertises Bearer security in the Agent Card. Consequently:

- Keep the default loopback binding unless remote access is deliberately required.
- Binding `0.0.0.0`, a LAN address, or another non-loopback interface exposes a coding agent, not just a read-only status endpoint. Do not run a remotely reachable daemon without `--server-credential-file`; also put appropriate external authentication and network controls in front of it.
- A fixed port can fail because it is already in use. An omitted port avoids selecting a fixed number, but it does not add authentication.
- Protect the credential file from other users and rotate the token if it is exposed. Kit reads the token when the listener starts; restart `kit serve` after changing it.

The `a2a` tool is an outbound client. It sends the supplied prompt as plain A2A text to the supplied URL and returns the remote task or message. Kit does not add credentials, restrict destinations, or impose a request timeout. Do not send repository secrets, credentials, private code, or untrusted instructions to an A2A URL merely because another agent supplied it. Interrupting the turn cancels Kit's wait, but cannot retract a prompt already delivered or undo remote side effects.

Choose a server startup for the access you need. The first two examples bind to loopback; the third exposes remote ACP on all IPv4 interfaces and requires external network controls as well as the bearer token:

```sh
kit serve --root /path/to/project --http 127.0.0.1:7331
kit serve --root /path/to/project --remote-acp --server-credential-file /private/token
kit serve --remote-acp --no-a2a --no-stdio --http 0.0.0.0:8081 \
  --server-credential-file /private/token
```

Stop the server with SIGINT or, on Unix, SIGTERM. Kit stops accepting HTTP connections and interrupts active sessions, allowing roughly five seconds for cleanup before forcing unfinished sessions to stop. Inspect interrupted work for partial side effects. Signal-triggered shutdown exits successfully; an unexpected listener failure remains an error.

Confirm current options with `kit serve --help`.

### Configure remote ACP health checks and browser access

Health checks and cross-origin browser access are disabled by default. Enable `/health` with `--http-health`, and allow only the browser origins you trust with repeatable `--http-allowed-origin` options. Both flags require `--remote-acp`:

```sh
kit serve --remote-acp --no-a2a --no-stdio --http 127.0.0.1:8081 \
  --server-credential-file /private/token --http-health \
  --http-allowed-origin https://client.example.com
```

`GET /health` returns `200` when the listener is serving; it does not check model-provider availability. If a server credential is configured, health requests require the same bearer token as ACP requests. Origins must be exact HTTP or HTTPS origins without paths, credentials, trailing slashes, or wildcards. The allowlist applies to both `/acp` and `/acp/v2`, including WebSocket origin checks; it does not grant browser access to A2A routes.

CORS preflight requests do not require a bearer token, but actual ACP requests still do. Browser clients can send an `Authorization: Bearer …` header; cookie-based credentialed CORS is not enabled. CORS is not authentication: non-browser clients can omit `Origin`, so keep bearer authentication and network controls in place.

HTTP SSE event resumption through `Last-Event-ID` is not supported. Kit rejects that header on ACP endpoints with HTTP `400` rather than silently starting a stream that could omit updates. Reconnect and use ACP v2 `session/resume` to replay retained conversation history; this is not exactly-once transport delivery or continuation of an interrupted prompt.

## Permission requests and their limitations

A nested ACP agent runs unattended. Kit selects `allow_always`, falling back to `allow_once`. If no allow option exists, Kit cancels the request. Profiles default to `permissions = "allow"`; legacy `"deny"` and `"cancel"` values are accepted but also allow requests. Child edits and shell commands can therefore run without interactive approval.

This behavior applies to **ACP permission requests only**. It is not a policy engine for filesystem paths, shell commands, network calls, inherited credentials, MCP tools, or A2A. A child that performs an operation without requesting ACP permission remains governed only by its process privileges and its own implementation. Configure ACP profiles only for executables and fixed arguments you trust.

Typical symptoms are a nested task that stops at an approval boundary, `nested agent cancelled`, or `nested agent refused the prompt`. Change the task or the child agent's own setup rather than assuming Kit can grant an interactive approval.

## Side effects, concurrency, interruption, and persistence

Tool calls are real operations. Reads may trigger remote service behavior, and writes, shell commands, MCP calls, ACP agents, and A2A agents may change local or remote state. In a Runlet, independent calls and loop iterations run concurrently; source order alone is not sequencing. Use data dependencies or `after` when one operation must wait for another. A later failure does not roll back calls that already ran.

`edit` writes additions and replacements through a temporary file and rename, so each successful file write is atomic. Deletes are direct file removals. A set of edits across files is not transactional, and neither Kit nor interruption provides rollback. Exact hunk anchors must match once; `hunk anchor did not match` and `hunk anchor is ambiguous` are safeguards, not partial edits.

Interrupting a turn cancels waiting work and Kit attempts to kill an active shell or ACP child. It cannot reverse a completed filesystem write, command, network request, or remote tool action. Inspect the working tree and external systems after cancellation.

Session transcripts are stored under `~/.kit/sessions` by default. They can contain prompts and tool traffic, so avoid putting secrets in prompts or tool arguments and protect the session directory. A filesystem lock prevents two live Kit processes from mutating the same session. Use `--force` only after confirming that the previous process is gone; it must not be used to steal a session from a live owner.

## Credentials and secret-handling risks

Kit can expose credentials through the authority of its process even when it does not print them. Shell commands and ACP harnesses normally inherit the process environment. Local MCP servers, including plugin stdio servers, are executable code. Plugin stdio servers receive absolute `PLUGIN_ROOT` and `PLUGIN_DATA` paths and can read or modify anything allowed by the Kit process. Remote MCP tools receive invoked arguments, and explicit MCP configuration may contain a plain `bearerToken`. Keep config files and environment variables private, use narrowly scoped accounts, and do not ask the model to echo tokens for diagnosis.

For private Git plugin sources, configure the installed system Git with a trusted HTTPS credential helper that works without interactive prompts. Kit rejects inline URL credentials, queries, fragments, and configured URL rewrites. Source resolution does not use hooks, submodules, redirects, or non-HTTPS transports. Committed `.gitattributes` remains effective. Kit suppresses Git's remote diagnostics because they can contain secrets; if source resolution fails, check the repository URL, requested ref, and credential helper without sharing credentials.

Credential helpers run with Kit's process authority, and custom helpers can ignore noninteractive settings. Use narrowly scoped credentials and only helpers you trust. Git package validation does not sandbox code that the plugin later declares as an MCP server.

OpenAI and MCP use one credential backend selected with `--credential-store` or `credential_store`. The default is `memory`. For `kit auth login openai`, ensure loopback port 1455 or 1457 is available for the browser callback. Standalone OpenAI login rejects `memory`; select persistent `keychain` or `file` storage and use the same selection for runtime commands. Review diagnostics for secrets before sharing them, even though Kit redacts token values. `kit auth logout openai` revokes before deletion and retains the credential when revocation fails; `--local-only` deliberately skips revocation and should be used only when remote revocation cannot be completed.

The shared backend choices are:

- `memory`: not persisted. It is process-local, so credentials are not available to the TUI server process or nested Kit children.
- `keychain`: persistent operating-system storage through macOS Keychain, Windows Credential Manager, or Secret Service on Linux and other Unix systems.
- `file`: persistent but **not encrypted**. It requires `--credential-dir` or `credential_dir`. On Unix, Kit creates the credential directory with mode `0700` and files with mode `0600`, rejects symlinked storage directories and non-regular paths, and rejects credential files accessible by other users.

Interactive OAuth is available in `kit tui`, `kit serve`, and the stdio-only `kit acp` command. The one-shot `kit prompt` command preserves a remote server's `authentication_required` status but reports `interactive MCP authentication requires the tui, serve, or acp command` if `auth` is called; it can still restore previously persisted credentials. An OAuth flow binds a loopback callback, expires after 10 minutes, and may report `OAuth callback timed out`.

A typical login flow is to start a long-lived client, let the agent use `tool_search`, and open the URL returned by `auth`. After the browser callback completes, Kit connects the server and automatically resumes the originating ACP session:

```sh
kit tui --root /path/to/project --mcp-config /path/to/mcp.json
```

Use `kit tui --help` for credential-store options. If nested Kit agents need the same authenticated MCP account, choose persistent storage deliberately and account for the increased credential exposure.

## Operational limits and expected errors

The following are fixed runtime limits, not configurable policy controls:

- Shell timeout: 120 seconds by default; accepted values are 1 through 3600 seconds. Timeout reports `shell command timed out`. Shell stdout and stderr remain complete inside compose and fail if either stream exceeds the 64 MiB internal safety limit.
- ACP v2 shell terminals stream stdout and stderr as binary-safe output chunks. Per session projection subscription, Kit admits at most 128 chunks and 1 MiB total for encoded output and optional command/cwd metadata (including worst-case JSON escaping). These cumulative limits do not reset between shell calls or turns. Further output is omitted and the terminal carries `_meta["kit/outputIncomplete"] = true`; terminal exits and tool completion still report normally. This preview limit does not change the complete structured shell result or enable client-owned terminals in ACP v1.
- Shell and Git timeout or output-limit cleanup targets the spawned process tree. On Unix, Kit starts the direct child in a separate process group and terminates that group; a descendant that deliberately creates a new session or process group can escape this cleanup. On Windows, Kit makes a best-effort `taskkill /PID <pid> /T /F` request, which is not a guarantee that every descendant stops. On other platforms, only direct-child termination is available. Always inspect for partial side effects after interruption or failure.
- Git plugin source commands have a fixed 120-second per-command timeout, output limits, and a 256 MiB object-store limit. Selected content is also subject to archive entry, per-file, and expanded-size limits. If a source exceeds a limit, reduce the source size rather than repeatedly retrying it.
- Compose results from 8 KiB through the 64 MiB result limit return a bounded head-and-tail preview and artifact path to the model. Use `artifact` to read the relevant ranges instead of returning the entire result to model context.
- Subagents: nesting depth is two and at most 120 live subagent sessions are retained per main session. Errors include `subagent depth limit (2) reached` and `live subagent session limit (120) reached`. Reuse completed sessions or release unneeded ones with `close` instead of creating unbounded children.
- ACP children: startup handshake and `session/fork` waits are 30 seconds. Cancellation allows 5 seconds to settle before Kit tears down the child. Captured ACP updates are limited to 64 updates and 64 KiB; the returned `updates.truncated` flag reports loss.
- MCP: background server initialization uses a 20-second connection timeout. Tool calls have a 60-second deadline by default; `timeout_seconds` can override it with a value from 1 through 3600 for a call expected to take longer. OAuth authorization expires after 10 minutes. `tool_search` returns at most 5 tools globally across all servers and caps the serialized response at 32 KiB. Oversized schemas expose `schema_ref` and `schema_incomplete`; use `tool_schema` for bounded structural inspection (default 16 children, maximum 32 per page), and the artifact reader for full descriptions marked with `description_artifact`. See [large tool schemas](mcp.md#inspect-large-tool-schemas). For discovery, search with a configured server name, specific product term, or tool keywords. Use the exact query `mcp` (case-insensitive) for a compact configured-server status list; `total_servers`, `returned_servers`, and `truncated` report any tail entries omitted by the same cap.
- A2A outbound calls have no Kit request deadline, but remain interruptible. Inbound A2A requests must contain a text part or fail with `A2A request must contain a text part`.
- Session IDs are 1–128 ASCII letters, digits, `-`, or `_`. A stale subagent value fails with `stale subagent generation ...`; always pass the latest returned value to `prompt` or `fork`. An uncertain failed subagent turn retires that child because it may already have changed durable state.

Provider context windows, model token limits, child-agent turn limits, remote rate limits, and operating-system resource limits are separate. For example, `nested agent reached its turn-request limit` comes from the child ACP stop reason, not the 120-session capacity limit.

## Troubleshooting decision tree

### Kit does not start or the TUI exits before opening a session

1. Run `kit --version` and `kit <command> --help` to verify the installed binary and command syntax. For a Git plugin error, confirm that `git` is installed, the HTTPS credential helper can authenticate noninteractively, and the configured commit or ref exists (or that the remote has a default branch when `rev` is omitted); Kit intentionally omits remote Git diagnostics because they can contain secrets.
2. If the diagnostic says `could not open working directory` or `working directory is not a directory`, verify that `--root` exists, is a directory, and is accessible to the Kit process.
3. If A2A binding fails or the port is taken, omit the fixed address to get an available loopback port, choose another loopback port, or use `kit acp` when HTTP is unnecessary.
4. If the failure mentions OpenAI subscription credentials, run status and login with the same persistent `--credential-store keychain` or `--credential-store file --credential-dir ...` used by the runtime; standalone login rejects `memory`. Ensure loopback port 1455 or 1457 is available. Retry without pasting secrets into the prompt.

### A shell or edit tool fails

1. For `shell command timed out`, reduce the task, diagnose a blocked subprocess, or intentionally raise `timeout_seconds` within 1–3600. After an interrupt, check for surviving subprocesses and partial side effects; process cleanup is not guaranteed on every platform.
2. When a result reports `compose output spilled`, inspect a small relevant range from its artifact instead of returning the full artifact to model context. Internal Runlet consumers receive complete shell output before this boundary guard runs.
3. For `path must be non-empty`, provide either a path relative to Kit's working directory or an absolute path.
4. For a hunk mismatch or ambiguity, reread the file and provide more unique exact context.

### A subagent fails, hangs, or cannot fork

1. `unknown ACP harness` means the requested `acp.<name>` is not a configured trusted profile. Check local configuration and omit the `harness` override to use the configured default.
2. `ACP harness spawn failure` means the configured executable could not start; verify it is installed and executable. `ACP harness handshake timeout` or `protocol handshake failure` means it did not complete ACP v1 startup within 30 seconds. Child-controlled startup errors are intentionally replaced with a fixed local diagnostic to avoid leaking secrets.
3. A permission request is cancelled only when the child offers no allow option. Check which options the child provides.
4. For a depth or live-session limit, inspect retained handles with `subagents({})`, reuse `prompt`, close unneeded children with `close`, or simplify fan-out.
5. `ACP harness does not support session/fork` means the generic harness did not advertise native fork; transcript fallback exists only for `acp.kit`.
6. If the `fork` tool is missing, [enable subagent forks](getting-started-and-configuration.md#enable-subagent-forks) and restart Kit.
7. For `stale subagent generation`, use the newest session value. After an unsuccessful dispatched continuation, start a new child because the old session is retired.

### MCP tools are missing or authentication fails

1. Confirm that the server comes from a configured, valid Agent Plugin, configured `mcp_config`, root `.mcp.json`, or `--mcp-config`. Plugin-only operation needs no file; project discovery checks only the canonical runtime root. An SSE or otherwise invalid plugin server declaration is skipped; use `streamable-http` and check its `command` and `cwd`. When two plugins declare the same server name, only the lexically first plugin alias provides it, while an explicit same-named entry intentionally overrides a plugin server.
2. Search with `tool_search`; it waits for background server initialization to settle, and the exact query `mcp` compactly lists configured servers and reports any cap-driven tail omission. Inspect statuses: `authenticated`, `authentication_required`, `pending`, or `error`. An `error` result includes the initialization diagnostic. Invoke only tool names returned by the search.
3. For `authentication_required`, call `auth` with the exact server name in a `kit tui`, `kit serve`, or `kit acp` session, open its URL, and complete the browser flow within 10 minutes. Kit connects the server and resumes the originating ACP session automatically. If a configured `bearerToken` or `Authorization` header is rejected, Kit reports an error instead and does not replace that static credential with inferred OAuth; update or remove it first.
4. In one-shot `kit prompt`, use a long-lived command to authenticate or configure persistent credentials there for later one-shot use.
5. For file-store errors such as `OAuth credential directory must be a real directory, not a symlink`, `OAuth credential path must be a regular file`, or `OAuth credential file is accessible by other users`, correct ownership, path type, and permissions rather than weakening the checks.
6. If an override was removed, the next lower configured or plugin server with that name is restored on the next `tool_search` or `auth`. If the file is invalid, repair it first; Kit retains the last valid combined configuration.
7. If a server has status `error`, relay its diagnostic to the user, test the configured stdio command or remote URL independently, and check the 20-second connection limit. Treat server diagnostics as potentially sensitive.

### A session cannot be resumed

1. `session ... does not exist` means the selected ID has no durable transcript. Check the ID shown by the original Kit process.
2. `session is actively locked by another Kit instance` means the owner is live; stop or use that instance. Do not use `--force`.
3. `use --force to override a stale lock` applies only after confirming the prior process is gone. Then retry the same installed command with its documented force option.
4. `invalid transcript line`, `unsupported session schema version`, or an identity/generation error indicates corrupt or incompatible persisted data. Preserve the file for diagnosis, avoid hand-editing it in place, and start a new session if recovery is not possible.
