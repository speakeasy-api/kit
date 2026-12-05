# Workload identity for inference

Use workload identity for deployed workloads that receive projected identity tokens.
For interactive local use, follow [provider authentication](getting-started-and-configuration.md#choose-a-provider-and-authenticate) instead.

For `openrouter` or `speakeasy`, configure a provider-specific workload exchange
in `~/.kit/config.toml`. Kit reads a deployment-projected JWT file (`tokenFile`),
which the deployment must rotate before renewal, or runs a command for every
exchange (`tokenCommand`).
These settings override API-key and browser credentials for that provider only.
An exchange failure stops inference: Kit never falls back to another credential.

OpenRouter uses [workload identity federation](https://openrouter.ai/docs/guides/overview/auth/workload-identity-federation)
with an organization federation policy targeting an inference-capable key:

```toml
provider = "openrouter"
model = "anthropic/claude-sonnet-4"

[inference_providers.openrouter]
endpoint = "https://openrouter.ai/api/v1/chat/completions"
[inference_providers.openrouter.workload]
tokenFile = "/var/run/identity/assertion.jwt"
endpointMode = "explicit"
grant = "tokenExchange"
tokenEndpoint = "https://openrouter.ai/api/v1/oauth/token"
scope = "inference"
[inference_providers.openrouter.workload.extensions]
federation_policy_id = "<FEDERATION_POLICY_ID>"
```

Speakeasy uses its shared workload issuer's JWT-bearer token endpoint. Configure
issuer trust and project authorization on the server first, then use the actual
token endpoint returned for that issuer:

```toml
provider = "speakeasy"
model = "anthropic/claude-sonnet-4"

[inference_providers.speakeasy]
endpoint = "https://ai.speakeasy.com/chat/completions"
[inference_providers.speakeasy.workload]
tokenFile = "/var/run/identity/assertion.jwt"
endpointMode = "explicit"
grant = "jwtBearer"
tokenEndpoint = "https://ai.speakeasy.com/oauth/usi/<ISSUER_ID>/token"
resource = "urn:speakeasy:inference"
[inference_providers.speakeasy.workload.extensions]
project_id = "<PROJECT_ID>"
```

## Request a fresh assertion with a command

Some platforms issue identity tokens on request instead of projecting a file:
GitHub Actions, cloud metadata services, and similar job runners. Configure
`tokenCommand` instead of `tokenFile` for these. Kit runs the command for every
exchange, including renewals, each MCP server or provider, and built-in
subagents, so each exchange presents an assertion that has not been used before.
Single-use assertions, such as issuers that reject a repeated `jti`, work without
an external rotation loop.

`tokenCommand` is an argument array: an absolute executable path followed by at
most 63 arguments. Kit runs it directly, never through a shell, with no standard
input and a 10-second limit. Standard
output must be one JWT, subject to the same size limit as `tokenFile`; trailing
newlines are trimmed and standard error is discarded. A non-zero exit, timeout, or
malformed output stops the exchange without falling back to another credential.
On Unix, Kit runs the command in its own process group. Once the command exits,
and on timeout or cancellation, Kit stops processes still in that group; helpers
that move to another group or session are not tracked. On other platforms Kit
stops only the command itself.
Configure exactly one of `tokenFile` and `tokenCommand`.

The command starts with a cleared environment that keeps only `PATH`, `HOME`,
`TMPDIR`, `LANG`, `LC_ALL`, and `SSL_CERT_FILE`. To give it credentials for
requesting tokens without exposing them to the model, list their names in the
`KIT_WORKLOAD_ENV` environment variable (comma-separated) when starting Kit. Kit
captures and removes those variables at startup, so shell tools, MCP servers,
hooks, and other ACP harnesses never inherit them. An invalid name stops Kit at
startup rather than leaving a named variable visible.

Only operator configuration grants the captured variables: inference providers
in `~/.kit/config.toml` and MCP servers in the configured `mcp_config` or
`--mcp-config` files, when those files lie outside the workspace root. A
configured file inside the workspace, such as a relative `mcp_config` resolved
from a launch in the checkout, loads normally but grants nothing. A `tokenCommand` declared in a project `.mcp.json` runs
without them. MCP servers declared by an ACP session or a plugin do not support
workload authentication. Kit also forwards them to its own
processes (built-in subagents, gateway sessions, and the TUI's local backend),
which capture them the same way. An `[acp.kit]` executable override never receives
them, because it may be a wrapper or an older Kit that would pass them on.

Removing a variable does not change the initial environment block that the
operating system keeps for the Kit process. Code running as the same OS user can
still read it, for example through `/proc` on Linux. `KIT_WORKLOAD_ENV` keeps the
credentials out of inherited environments; use a separate OS user when tools
must not reach them at all.

For example, in a GitHub Actions job with `permissions: id-token: write`:

```sh
#!/bin/sh
# /opt/identity/github-oidc-token: prints one GitHub OIDC token for audience $1.
set -eu
: "${ACTIONS_ID_TOKEN_REQUEST_URL:?}" "${ACTIONS_ID_TOKEN_REQUEST_TOKEN:?}"
response=$(mktemp)
trap 'rm -f "$response"' EXIT
curl -fsS --get --max-time 4 \
  -H "Authorization: bearer $ACTIONS_ID_TOKEN_REQUEST_TOKEN" \
  --data-urlencode "audience=$1" -o "$response" "$ACTIONS_ID_TOKEN_REQUEST_URL"
jq -er .value "$response"
```

```sh
KIT_WORKLOAD_ENV=ACTIONS_ID_TOKEN_REQUEST_URL,ACTIONS_ID_TOKEN_REQUEST_TOKEN kit prompt ...
```

```toml
provider = "speakeasy"
model = "anthropic/claude-sonnet-4"

[inference_providers.speakeasy]
endpoint = "https://ai.speakeasy.com/chat/completions"
[inference_providers.speakeasy.workload]
tokenCommand = ["/opt/identity/github-oidc-token", "https://ai.speakeasy.com/oauth/usi/<ISSUER_ID>"]
endpointMode = "explicit"
grant = "jwtBearer"
tokenEndpoint = "https://ai.speakeasy.com/oauth/usi/<ISSUER_ID>/token"
resource = "urn:speakeasy:inference"
[inference_providers.speakeasy.workload.extensions]
project_id = "<PROJECT_ID>"
```

The Speakeasy assertion's audience is the shared issuer URL or its token endpoint,
not `urn:speakeasy:inference`. Assertions with a `jti` (or `uti`) are single-use: a new
exchange needs a fresh assertion. This is ordinary workload inference, not a
replacement for managed assistant credentials or chat-bound authorization. Kit
sends bearer authentication without API-key, project, or assistant/chat headers.

Both examples pin HTTPS token and completion endpoints explicitly; redirects are
disabled. Optional `audience`, `resource`, `scope`, and string-valued `extensions`
belong to the workload exchange, not completion headers. `endpointMode = "discovery"`
instead requires `expectedIssuer`, same-origin issuer metadata, and an HTTPS
`resource`; use explicit mode for Speakeasy's inference URN. Keep this configuration
operator-controlled: the endpoints determine where credentials are sent.

Kit shares in-memory tokens across sessions for each configured provider, caches
only until the returned `expires_in` minus a safety margin, and rereads the source
file on renewal. An RFC 8693 response without `expires_in` is used once and not
cached. A token may outlive its source assertion when the server permits it.
Tokens and assertions are not saved in Kit's credential store. Workload requests
are not automatically replayed on authentication refusal, throttling, or server
errors; API-key retry behavior is unchanged. Select models explicitly: workload
grants do not imply model-catalog access, and Kit does not discover a context limit
through these grants. Other features with separate credentials (such as images or
evaluation) are not authenticated by this configuration.
