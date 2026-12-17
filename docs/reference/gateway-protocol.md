# Gateway ACP HTTP protocol reference

Use this reference to implement an ACP adapter for a trusted Kit host. For host setup, terminal use, recovery, and safety guidance, start with the [gateway task guide](../user/gateway.md).

## Connect over HTTP/SSE

An ACP v2 HTTP client can connect directly to `http://HOST:7766/acp/v2`.
Configure its HTTP client with `Authorization: Bearer TOKEN` on every request,
including event streams and transport teardown. The initialize POST returns an `Acp-Connection-Id` header; include it on subsequent requests. Open a connection-level SSE GET with `Accept: text/event-stream`, then a separate SSE GET for every attached session with both `Acp-Connection-Id` and `Acp-Session-Id`. All requests use the same `/acp/v2` endpoint: there is no separate Kit session REST API. Open the session stream before a resume or prompt; for a new session, open it after receiving the new `sessionId`. Established POSTs return `202 Accepted`; correlated replies and notifications arrive on the appropriate SSE stream. A DELETE with the connection ID tears down that transport without canceling accepted session work.

This is a manually provisioned
bearer credential, not an OAuth login. Use the SDK's exact-endpoint constructor
(for the Rust SDK, `HttpClient::with_endpoint_and_client`) so it does not append
its default `/acp` path.

The supported wire protocol is ACP v2, using the pinned ACP Rust SDK 2.0.0. The supported integration transport is HTTP/SSE. ACP v1 and arbitrary ACP extensions are not supported; the selected bounded SDK path rejects WebSocket upgrades. The bundled TUI bridge and gateway should use the same Kit version; compatibility with future SDK or Kit versions is not promised by this experimental interface.

Start with `initialize`, then use standard `session/new`, `session/list`, and
`session/resume` requests. `session/new.cwd` must be an exact canonical root
approved with `--project`. Listing returns standard `sessions` entries with
`sessionId`, `cwd`, and `title`; Kit's `_meta["kit.gateway.state"]` identifies `resident`,
`restorable`, or `exited` entries. Resident means the gateway still owns the session,
including brief close-response retention; it does not guarantee prompt admission or
completed work. Restorable means a durable transcript is available. An `exited`
entry has no catalog row to restore and can appear transiently when its actor exits
during listing. Listing or creating sessions reclaims completed actor entries;
durable transcripts remain listed as restorable. Reclamation does not repair stale
transcript locks left by abrupt child termination.

Request `"replayFrom": {"type": "start"}` in `session/resume` to receive history as ACP
session notifications. Resuming without requesting history is not a full replay.
The bundled bridge maps `--remote-session` to this standard resume request and
requests replay from the start. Graceful DELETE stops new submissions and drains HTTP-accepted inbound frames before releasing control. It does not wait for inference to finish or guarantee outbound delivery. Later POSTs receive 410 while draining. Only confirmed clean adapter completion returns 202; a 30-second waiter deadline or drain failure returns 503. A timeout or canceled DELETE waiter does not reopen admission or abort accepted work: connection-owned draining continues, and another DELETE can join it while the connection remains registered. After removal, later requests receive 404. The bundled client's best-effort DELETE wait is capped at five seconds, so client exit alone is not confirmation of remote teardown. Submission outcomes can remain unknown: do not blindly resubmit work. Ending a transport connection is not a session cancellation or deletion. A single
ACP connection can control multiple sessions. Replacing one controller settles
that controller's pending requests with errors without detaching its other sessions.

### Supported operations

| Operation | Gateway behavior |
| --- | --- |
| `initialize` | Establish ACP v2 capabilities once per connection. |
| `session/new` | Create a child in an approved host project and acquire control. |
| `session/list` | List resident and restorable sessions; optional exact `cwd` filtering, no pagination cursor. |
| `session/resume` | Acquire or replace control of a session; optional replay from `start`, `_kit_current_turn`, or `_kit_message`. |
| `session/prompt` | Submit work to the resident child. Use a `delivery` mode advertised under `capabilities.session.prompt.delivery` to steer or queue explicitly. The response acknowledges insertion, not receipt. |
| `_kit/session/update_mcp` | Add or update the current controller's client-owned MCP servers; see [session MCP configuration](../user/mcp.md#acp-session-mcp-configuration). |
| `$/cancel_request` | Withdraw a held prompt on this connection by its JSON-RPC request ID. A successful withdrawal returns `-32800` on the original request. |
| `kit/session/status` | Read current outstanding work; see [Read session settlement](#read-session-settlement). |
| `kit/subagent/steer` | Steer one live direct subagent by generation (`session_id`, `id`, `generation`, `prompt`; snake_case `session_id`). |
| `session/close` | Close the resident session and its outstanding work; retain the transcript for explicit resume. The close response follows child cleanup. A cleanup error is reported, but does not reopen a partially closed child; resume is an explicit new restoration. |
| `session/cancel` | Interrupt the current response; ordinary top-level sessions retain detached background jobs. This is distinct from closing a connection. |
| `kit/background/cancel` | Request cancellation of one detached call using the existing Kit extension. |
| `session/set_config_option` | Select configuration advertised by the child, without changing client-local defaults. |

Unsupported requests fail explicitly. Request cancellation does not interrupt work for an inserted prompt. Use `session/cancel` to stop foreground work and cancel detached jobs separately. Stopping foreground work does not withdraw pending explicit steers or queued prompts. If a prompt response is lost, inspect the session before resending. An integration that submitted an `idempotencyKey` can retry the same prompt with the same key after resuming the session; if insertion already happened, the result carries the original `messageId`.

The Kit-private background operation uses **snake_case** parameters, unlike standard ACP session methods:

```json
{"jsonrpc":"2.0","id":4,"method":"kit/background/cancel","params":{"session_id":"SESSION_ID","call_id":"CALL_ID"}}
```

Only the current controller can send it. The gateway forwards the native response (`{"cancelled":true}`); this acknowledges the cancellation request, not completion or proof that the call was running. The native operation also accepts unknown call IDs and repeated requests. Observe subsequent task updates to confirm completion. Neither this operation nor `session/cancel` is a gateway-wide “stop all.”

<a id="pinned-wire-fixture"></a>

### Implement an ACP HTTP client

Use these request and response examples when implementing a direct ACP HTTP client. They describe the supported ACP v2 interface; use matching Kit versions while the gateway is experimental.

Initialize POST body (send `Authorization: Bearer TOKEN` and `Content-Type: application/json`):

```json
{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":2,"info":{"name":"generic-http-fixture","version":"1"},"capabilities":{}}}
```

The response is HTTP 200 JSON with `Acp-Connection-Id`. Its `result` contains `protocolVersion: 2`, `info.name: "kit-gateway"`, the running Kit version, and these capabilities:

```json
{"_meta":{"kit/session/status":{},"kit/subagent/steer":{}},"session":{"prompt":{"image":{},"audio":{},"embeddedContext":{},"delivery":{"steer":{},"queue":{}}},"list":{},"mcp":{"stdio":{},"http":{},"_meta":{"kit/updateMcp":{"method":"_kit/session/update_mcp","upsert":true}}}}}
```

Its `result._meta` explicitly identifies the experimental limits:

```json
{"kit/gateway":{"experimental":true,"transport":"bounded-http","maxFrameBytes":1048576,"coreBufferedBytesPerDirection":16777216,"httpEgressBytesPerConnection":4194304,"liveReplayLimitBytes":8388608,"liveReplayLimitEvents":4093}}
```

Both connection and session SSE GETs return HTTP 200 with `Content-Type: text/event-stream`. The session stream echoes both ACP ID headers. Open gateway SSE streams emit an SSE comment keep-alive (`:\n\n`) every 15 seconds while idle. Accepted subsequent POSTs and successful transport DELETE return HTTP 202; DELETE failures follow the rules above. SSE `data:` contains JSON-RPC replies or notifications, for example:

```text
data: {"jsonrpc":"2.0","id":3,"error":{"code":-32602,"message":"Invalid params"}}

```

The error above illustrates a prompt with an invalid delivery mode. Clients should inspect the error code and any structured data rather than matching diagnostic text. IDs and credentials in examples are placeholders, not usable secrets.

### Read session settlement

Use `kit/session/status` to distinguish turn idle from completion of all current session work. Native ACP v2 and the gateway advertise support with `initialize.result.capabilities._meta["kit/session/status"] = {}`. Check for that capability before sending the request; the method is a Kit extension, not a standard ACP settlement method.

On the gateway, create or resume the session first: only its current controller may query it. An unattached request fails with `resume session before controlling it`.

The request uses camelCase parameters:

```json
{"jsonrpc":"2.0","id":20,"method":"kit/session/status","params":{"sessionId":"SESSION_ID"}}
```

A successful response can report an idle foreground while detached work is still running:

```json
{"jsonrpc":"2.0","id":20,"result":{"sessionId":"SESSION_ID","settled":false,"foregroundActive":false,"backgroundActive":true,"pendingBackgroundTerminals":false,"activeSubagents":0}}
```

| Result field | Type | Meaning |
| --- | --- | --- |
| `sessionId` | string | Session observed by this request. |
| `settled` | boolean | No accepted/running foreground work, detached background work, pending background completion processing, or active child work was observed. |
| `foregroundActive` | boolean | Foreground work is accepted or running. |
| `backgroundActive` | boolean | Detached background work remains active. |
| `pendingBackgroundTerminals` | boolean | Background completion events still need processing, including any resulting autonomous continuation. This is a flag, not an event count. |
| `activeSubagents` | integer | Outstanding child work, including children starting, forking, or still being retired. Idle retained children do not contribute. |

Read status after relevant lifecycle/tool updates, and poll while work remains. There is no settlement subscription or completion-wait request. A status request does not start tools, cancel work, replay prompts, or wait for jobs to finish. If activity changes during the read, session ownership changes, or the state cannot be read reliably, the request returns an error rather than claiming settlement. Treat the result as unknown, not `settled: true`. Retry transient observation errors. For authentication, missing-session, or replaced-controller errors, follow [recovery guidance](../user/gateway.md#automatic-recovery-and-uncertain-requests) rather than repeatedly retrying or automatically taking control from a newer attachment.

Settlement does not establish successful execution or durable storage. A successful response is a point-in-time observation, not a lease, reservation, or quiesce barrier. Control concurrent submissions before attempting a snapshot. The gateway does not expose `session/fork`. Native Kit transcript forks independently reject unsettled work and reject changed activity during snapshot admission; a prior settled response does not bypass those checks. See [Check whether all session work has finished](../user/gateway.md#check-whether-all-session-work-has-finished) for retry guidance.

## Close a resident session

Send `session/close` as the current controller, not HTTP DELETE:

```json
{"jsonrpc":"2.0","id":5,"method":"session/close","params":{"sessionId":"SESSION_ID"}}
```

The close response follows child cleanup. A cleanup failure returns an error and does not reopen a partially closed child. A successful close also confirms transcript durability after cleanup. Unflushed buffered writes, disabled persistence, or an earlier rejected transcript record cause an error; later storage recovery cannot erase evidence of a lost record. This strict close check applies to ACP v1 and v2 sessions, but the gateway transport accepts only ACP v2. Ordinary transcript delivery remains best effort. See [Close a session](../user/gateway.md#close-a-session) for the distinction between closing, canceling, and detaching.

A persistence failure returns a JSON-RPC `error` with code `-32603`, message `"Internal error"`, and diagnostic string `data` beginning with `"loop error: "`; the response has no `result`. Treat this as a failed close acknowledgement, not proof that cleanup was rolled back. The diagnostic explains the failure for operators; do not match its wording in client logic or use the generic internal-error code alone to identify a storage failure.

Close-response history is retained for at most one 15-second lease after child cleanup, or until the controller detaches. This is not durable response replay. Resume explicitly to restore the transcript; do not automatically resend an uncertain prompt.

<a id="configure-host-side-mcp-servers"></a>

## Configure session MCP servers

For native stdio and Streamable HTTP entries, additive update semantics, and the advertised `_kit/session/update_mcp` extension, see [ACP session MCP configuration](../user/mcp.md#acp-session-mcp-configuration). Resident `session/resume` retains the overlay when `mcpServers` is omitted or `[]`; a nonempty list is rejected with guidance to use `_kit/session/update_mcp`. The explicit update adds new client names or updates submitted client-owned names; omitted names remain and `[]` is a no-op. Host/plugin collisions and duplicate submitted names reject the whole batch. No removal operation is provided. Initial creation and cold restoration accept HTTP entries. Only the current controller can update a resident session. Legacy SSE MCP transport is not supported.

## Transport limits

- Healthy HTTP connections have no cumulative output cap. The SDK instead limits each core direction to 16 MiB / 256 frames and each connection's HTTP egress to 4 MiB / 64 frames. Admission saturation fails explicitly and can terminate the connection; it does not silently drop output while claiming the stream is complete. Accepted resident work is not cancelled by transport failure. There is no delivery acknowledgement, and HTTP body handoff does not prove peer consumption. The bridge's stdin mailbox holds at most 16 capped frames; each frame is limited to 1 MiB before parsing.
- The server admits at most 64 connections, 32 concurrent SDK POSTs, and 8 MiB of aggregate body reservations. Each connection permits at most 256 pending routes, 64 session registrations, and 65 streams. JSON-RPC batches are not supported. HTTP/core frames are limited to 1 MiB; SSE encoding and the client's 1 MiB parser limits can reject a near-limit frame. Serialized JSON-RPC request IDs are capped at 4 KiB at admission so correlated error envelopes (including `frame_too_large` fallbacks) always fit within the 1 MiB frame limit; over-budget IDs are rejected before forwarding with a correlated non-terminal JSON-RPC error (`data.reason = "request_id_too_large"`, `terminal = false`) when the encoded rejection fits within 1 MiB and fail the transport otherwise. The bundled client independently caps HTTP reservations at 64 MiB / 128 slots, pending RPCs at 128, each POST lane at 32, and SSE streams at 8. Transport exhaustion is terminal rather than an unbounded wait. The gateway admits at most 32 concurrent POST/DELETE operations.
- These bounds exclude allocator overhead, transient JSON conversion, arbitrary application state, and HTTP/TLS/socket buffers. They are not a hard process-memory ceiling or a denial-of-service-hardening claim. The bounded transport supports HTTP/SSE, not WebSocket upgrades. SSE has no replay cursor: reopening a stream alone cannot recover lost events. Recovery uses fresh initialization and session-level resume, not SSE event IDs. There is no idle connection expiration or body-read deadline: disconnected peers that do not DELETE or otherwise terminate their transport can retain connection slots. Slot exhaustion may require restarting the gateway; do not expose it to untrusted clients.

HTTP POST bodies are limited to 1 MiB, including streamed bodies. Supervisor queues and pending child requests are bounded. Child stdout frames are limited to 8 MiB before JSON parsing; oversized or malformed frames stop that child. There is no fixed resident-session count ceiling; provision host resources independently of transport limits.

## Replay retained messages from native Kit

This extension applies to direct native Kit ACP v2 connections (`kit acp --protocol-version 2` or `kit serve --remote-acp`) and to `kit gateway` in both default single-controller mode and `--pinned-session` mode.

To rebuild a conversation after reconnecting, send `session/resume` with:

- omitted / `null`: no historical replay; delivers current config and state snapshots only (`historyAvailable: false`). (In default mode, `session/new` creates a fresh session and defaults to `{"type":"start"}`; in pinned mode, both `session/new` and `session/resume` default to no history.)
- `{"type":"start"}`: full retained journal from the beginning of the session (fails with `replay_unavailable` if earlier events were evicted or history plus snapshots exceed the replay limit; pending relayed client requests use reserved startup headroom so they never cause a complete journal to fail).
- `{"type":"_kit_current_turn"}`: replays from the start of the current (or most recent) turn so a mid-turn joiner or reconnecting client can render in-progress assistant output, even after older turns have been evicted from the journal. If the current turn itself outgrew the journal or must be trimmed to fit snapshots and pending relayed requests, the gateway replays from the oldest retained update that fits and sets `result._meta["kit/gateway"].replayTruncated = true`. When `replayTruncated` is `true`, earlier updates of the current turn were omitted and the first streamed assistant message or thought chunks replayed may be a partial tail rather than the start of that message.
- `{"type":"_kit_message","sessionId":"SESSION_ID","messageId":"MESSAGE_ID"}`: inclusive suffix replay from a durable user-message ID previously received from that session:

```json
{"type":"_kit_message","sessionId":"SESSION_ID","messageId":"MESSAGE_ID"}
```

Set this object as `replayFrom`; its `sessionId` must match the request's `sessionId`. Replay includes the identified complete user message and all later retained updates. Store the cursor with the session ID and deduplicate complete messages by message ID. The cursor is not an HTTP SSE event ID and does not resume an interrupted model request.

Only user messages with durable identities support partial replay. Agent-message and thought IDs cannot be used as boundaries because their content can accumulate across other messages in the same response; choose the preceding user message instead. Agent-message IDs, thought IDs, legacy offset-based replay IDs, tool-call IDs, unknown IDs, and IDs removed by compaction are rejected with JSON-RPC `-32602` (Invalid params), as are malformed or session-mismatched cursors. Retry explicitly with `{"type":"start"}` to rebuild from retained history; Kit does not silently fall back to a different position.

## Relayed agent-to-client requests

In both default single-controller mode and `--pinned-session` mode, the gateway relays agent-to-client requests (such as `elicitation/create` and `session/request_permission`, up to 64 concurrently pending and 8 MiB aggregate payload per session) to eligible live attachments and routes client-to-agent JSON-RPC responses back to the child. Each relayed request carries an opaque gateway-assigned string `id` unique across the gateway process; clients must echo that exact `id` in their JSON-RPC response and must not parse or assume any internal format.

- **Client capabilities forwarded to the child:** In default mode, the gateway filters the connecting client's `initialize.params.capabilities` to forward only relayable capabilities (`elicitation.form`) and strips host-only or unsupported capabilities (`auth`, `elicitation.url`, `fs`, `terminal`). A client connecting with `capabilities: {}` therefore does not advertise `elicitation.form` and does not receive an `ask_user` tool. Because a resident child is initialized once at spawn and installs `ask_user` based on those initial capabilities, a form-capable controller that later resumes a resident default-mode session originally started by a `capabilities: {}` client will not expose `ask_user` until the child exits or is closed and restored by a form-capable controller. In `--pinned-session` mode, because multiple heterogeneous clients share one child initialized once, the gateway always advertises `{"elicitation":{"form":{}}}` to the child.
- **Capability targeting and delivery:** Each attachment records whether its own connection's `initialize` declared `capabilities.elicitation.form`. An `elicitation/create` request is offered only to live attachments (and late joiners) that declared `elicitation.form`; if no live attachment declared it—including when a `capabilities: {}` controller replaces a declaring controller in default mode (even while an `elicitation/create` is already pending), or when only headless `capabilities: {}` clients are attached in pinned mode—the gateway answers `-32601` immediately and non-declaring clients receive nothing. Requests that require no client capability in ACP v2 (such as `session/request_permission`) are offered to all live attachments and late joiners. A relayed request whose serialized frame (with its gateway-assigned `id`) exceeds the 1 MiB HTTP frame limit is rejected immediately toward the child with `-32603` (`data.reason: "frame_too_large"`) before enqueueing or recording as pending. Pending requests are re-offered right after startup to any eligible client that attaches or replaces the controller while the request is pending, without consuming live-update queue headroom before the first poll.
- **Validation, resolution, and errors:** The gateway validates relayed results against the ACP v2 response types (`CreateElicitationResponse` with non-null `content` for form `accept`, and `RequestPermissionResponse` with an offered `optionId` for `selected`), while preserving schema-valid custom or future extension actions/outcomes and leaving form-schema field validation to the child. The first valid `result` from an eligible target wins and is forwarded to the child through a bounded FIFO reply queue; any other live targets receive `$/cancel_request` for that relayed request ID. A `-32601` error from a target removes only that target; if every target declined with `-32601` and no target failed or detached mid-request, the gateway answers `-32601` to the child. An answer that fails shape validation or a non-`-32601` client error is never forwarded: that target is dropped with no JSON-RPC reply sent to the response frame (and a warning logged at the HTTP boundary for rejected result payloads), and the request stays pending if another live target or a detached target remains; if the failing sender was the only remaining target and no target detached, the gateway resolves the request promptly toward the child with `-32603` (`data.reason`: `"invalid_client_response"` or `"client_error"`) rather than waiting for `--client-request-timeout`. A target detaching without answering (such as a browser reloading or a controller being replaced) keeps the request pending until answered by a remaining or rejoining eligible client, cancelled by the agent, replaced in default mode by an ineligible controller (which resolves the ineligible pending request immediately with `-32601`), or expired.
- **Timeout and child exit (`--client-request-timeout`):** `--client-request-timeout <DURATION>` (default `5m`, valid in both modes) is an absolute deadline measured from when the child request arrives. Expiration settles even if child stdin is temporarily saturated: the gateway buffers a `-32603` (`Incoming transport closed`, matching native `kit serve` client disconnect semantics) reply to the child and sends `$/cancel_request` to current targets. If the child exits while relayed requests are pending, the gateway sends `$/cancel_request` to each request's live targets.

<a id="pinned-session-mode"></a>

## Pinned-session mode (`--pinned-session`)

Start the gateway with `--pinned-session <SESSION_ID>` (and optionally `--client-request-timeout <DURATION>`, default `5m`) to serve one session to many simultaneous ACP HTTP attachments. Everything in [Replay retained messages from native Kit](#replay-retained-messages-from-native-kit) and [Relayed agent-to-client requests](#relayed-agent-to-client-requests) works in both modes; the behaviors below are specific to `--pinned-session`:

> [!WARNING]
> **Security boundary:** All attachments connected to a pinned-session gateway share the same session. Every attached client receives all session updates, can submit prompts or cancel foreground work, can answer relayed agent-to-client requests, and can call `session/set_config_option` and `_kit/session/update_mcp`. Because `_kit/session/update_mcp` can register stdio MCP servers that execute commands in the host or sandbox, and the gateway authenticates only with its single bearer credential, place an authenticating proxy in front of `kit gateway --pinned-session` and filter methods for clients you do not trust with that level of control.

When pinned mode is active:

- **Discovery (`initialize` and `session/list`):** `initialize.result._meta["kit/gateway"]` includes `"pinnedSession": "<SESSION_ID>"`. The first client's `initialize` `info` is what the child receives, and the gateway always advertises `{"elicitation":{"form":{}}}` to the child. `session/list` returns only that single pinned session entry (even if `params.cwd` does not match, while rejecting any foreign `params.sessionId`), with `_meta["kit.gateway.state"]` set to `"resident"`, `"restorable"`, `"exited"`, or `"new"` (before first creation).
- **Workspace ownership binding:** Cold startup (`session/new` / `session/resume`) and `session/list` resolve the pinned session's existing workspace-bound owner across all approved `--project` roots before discovery or spawning a child (an unbound legacy global transcript is not counted as a multi-project owner and restores into the explicitly selected approved root). For `session/new` and `session/resume`, a request whose `cwd` conflicts with the existing owning project is rejected (`root_denied`, `"session belongs to another project"`); `session/list` ignores `params.cwd` and still returns the pinned entry. If workspace-bound transcripts for the pinned ID exist in more than one approved project, both discovery and startup fail (`conflict`, `"pinned session belongs to multiple approved projects"`). Creation is allowed only when no approved project already owns that ID.
- **One session, many attachments:** Both `session/new` and `session/resume` attach to the pinned session (creating it on first use or restoring its existing transcript in its owning project) and default absent/`null` `replayFrom` to no history (`historyAvailable: false`). Requests naming any other session ID fail with an error. If a single `--project` is configured (or the pinned session is already resident or bound to an existing workspace), `cwd` may be omitted; when multiple `--project` roots are configured and the pinned ID is not yet resident or bound to a workspace, `cwd` is required. New attachments never replace existing attachments, never trigger controller lease contention, and never withdraw another attachment's held prompts. Up to the SDK's 64 concurrent HTTP connections may attach. Each live HTTP connection's server-side poll loop refreshes its attachment's `touched` timestamp on every tick regardless of whether the remote peer reads SSE, and the SDK does no connection reaping on TCP drop. Therefore a client or fronting proxy **must** send HTTP `DELETE` when a client disconnects: otherwise the attachment stays live and is never orphaned (so retries from new connections are forwarded as fresh attempts instead of re-parenting), and the abandoned ghost continues to occupy one of the 64 connection slots until its outbound egress stalls or overflows. The 15-second lease reaper cleans up only attachments that no longer have a connection loop behind them (such as a leaked cold-startup driver, which fails parked joiners so subsequent clients can retry).
- **Client-local `session/close`:** Sending `session/close` detaches only the calling attachment and returns `{}`; it never closes or terminates the pinned session.
- **Fan-out and isolated overflow:** Every live attachment receives all `session/update` notifications through its own bounded queue (`4096` events / `8 MiB`). Attachment-local queue saturation is isolated to the slow attachment: only that attachment is dropped, receiving a `_gateway_controller` notification with `params.update._meta["kit/gateway"].reason = "queue_overflow"`, `error.data.reason = "queue_overflow"` on its failed pending requests, and a clean SSE stream close without affecting other attachments or the active turn. Separately, the `1 MiB` HTTP per-frame limit is enforced independently for each attachment: an ordinary request response exceeding `1 MiB` returns a bounded `-32603` (`data.reason = "frame_too_large"`, `terminal = false`) error on that request without retiring its attachment, whereas a single live `session/update` exceeding `1 MiB` fails per-frame admission on every live attachment receiving it (`reason = "frame_too_large"`, `terminal = false`), retiring those attachments without stopping the pinned child (retained history remains intact so clients can reconnect with `{"type":"_kit_current_turn"}` to trim past the oversized update).
- **Fan-in, pending caps, and orphan re-parenting:** Responses to client requests are delivered only to the originating attachment (and dropped if that attachment has already detached). Pending client requests with IDs are capped in the gateway at `384` total (`128` active live requests across all attachments with at most `32` per attachment, plus up to `256` orphaned held prompts left behind by detached deliverers); for held prompts, the child's own `PendingPrompts` limits (`64` concurrent pending prompt groups and `256` pending attempts) bind first. `session/prompt` with `delivery: "steer"` or `"queue"` preserves native insertion semantics, and `idempotencyKey` deduplication holds across attachments (both while held and after insertion). When a deliverer retries a held `session/prompt` whose `idempotencyKey` matches an orphaned pending entry (whose withdrawal has not been requested), the gateway re-parents that entry to the new attachment and request ID without forwarding a duplicate attempt to the child, so retries consume neither extra gateway pending slots nor extra child attempt slots and orphan counts grow only with distinct uninserted messages (concurrent live attachments sharing the same key still forward as separate waiters). A re-parented retry's prompt body is not re-validated or used: the original held prompt is what gets inserted, matching the child's duplicate-key semantics.
- **Detach and cancel:** Disconnecting an attachment does not withdraw its already-submitted held prompts, so a deliverer may disconnect before insertion and retry with the same `idempotencyKey`. Sending an explicit `$/cancel_request` withdraws **every** held attempt sharing that `idempotencyKey` (the entire unclaimed idempotency group in the child), not only the sender's attempt: every live attachment waiting on that key receives a JSON-RPC `-32800` (`Request cancelled`) error (detached attempts are dropped), the prompt is not inserted, and a deliverer must treat it as not delivered. Any live attachment may send `session/cancel`.
