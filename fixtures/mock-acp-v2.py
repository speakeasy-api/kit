#!/usr/bin/env python3
import json
import os
import subprocess
import sys
import threading
import time

write_lock = threading.Lock()
log_lock = threading.Lock()
state_lock = threading.Lock()
next_session = 1
next_steer = 1
supports_fork = "--no-fork" not in sys.argv
supports_steer = "--steer" in sys.argv
supports_models = "--models" in sys.argv
fail_first_close = "--fail-first-close" in sys.argv
failed_close = False
selected_models = {}


def option(name):
    prefix = name + "="
    return next((arg[len(prefix):] for arg in sys.argv if arg.startswith(prefix)), None)


def argument_value(name):
    try:
        return sys.argv[sys.argv.index(name) + 1]
    except (ValueError, IndexError):
        return None


request_log = option("--request-log")
new_release = option("--new-release")
fork_release = option("--fork-release")
prompt_release = option("--prompt-release")
prompt_release_text = option("--prompt-release-text")
steer_ack_release = option("--steer-ack-release")
rollover_receipt_order = option("--rollover-receipt-order")
prompt_receipt_order = rollover_receipt_order or option("--prompt-receipt-order")
initial_foreground = option("--initial-foreground")
repeat_idle_before = option("--repeat-idle-before")
close_release = option("--close-release")
close_release_session = option("--close-release-session")
fail_close_session = option("--fail-close-session")
active_release = option("--active-release")
idle_release = option("--idle-release")
rollover_step_dir = option("--rollover-step-dir")
emit_sync_barriers = "--emit-sync-barriers" in sys.argv
prompt_capability_names = set((option("--prompt-capabilities") or "image,audio").split(","))
model_ids = ["mock/default", "mock/requested"]

if "--fail-start" in sys.argv:
    sys.exit(2)

stale_pid_file = os.environ.get("MOCK_STALE_LOCK_PID_FILE")
if stale_pid_file:
    previous = []
    if os.path.exists(stale_pid_file):
        with open(stale_pid_file, encoding="utf-8") as log:
            previous = [line.strip() for line in log if line.strip()]
    effective_force = "--force" in sys.argv
    if effective_force and previous:
        try:
            os.kill(int(previous[-1].split(":", 1)[0]), 0)
        except ProcessLookupError:
            pass
        else:
            sys.exit(91)
    with open(stale_pid_file, "a", encoding="utf-8") as log:
        log.write(f"{os.getpid()}:{'force' if effective_force else 'normal'}\n")

if os.environ.get("MOCK_CHILD_PID_FILE"):
    child = subprocess.Popen([sys.executable, "-c", "import signal,time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(60)"] )
    with open(os.environ["MOCK_CHILD_PID_FILE"], "w") as file:
        file.write(str(child.pid))


def send(message):
    with write_lock:
        sys.stdout.write(json.dumps(message, separators=(",", ":")) + "\n")
        sys.stdout.flush()


def respond(request_id, result):
    send({"jsonrpc": "2.0", "id": request_id, "result": result})


def log_request(request):
    if request_log is None:
        return
    params = request.get("params", {})
    entry = {"method": request.get("method")}
    if "sessionId" in params:
        entry["sessionId"] = params["sessionId"]
    if request.get("method") in ("session/new", "session/fork"):
        entry["cwd"] = params["cwd"]
    if "additionalDirectories" in params:
        entry["additionalDirectories"] = params["additionalDirectories"]
    if request.get("method") == "session/prompt":
        entry["text"] = params["prompt"][0]["text"]
        if params.get("delivery") is not None:
            entry["delivery"] = params["delivery"]
    if request.get("method") is None and "result" in request:
        entry["id"] = request.get("id")
        entry["result"] = request["result"]
    with log_lock:
        with open(request_log, "a", encoding="utf-8") as log:
            log.write(json.dumps(entry, separators=(",", ":")) + "\n")
            log.flush()


def fork(request):
    global next_session
    if "--fail-fork" in sys.argv:
        send({
            "jsonrpc": "2.0",
            "id": request["id"],
            "error": {"code": -32000, "message": "fork failed"},
        })
        return
    if not supports_fork:
        send({
            "jsonrpc": "2.0",
            "id": request["id"],
            "error": {"code": -32601, "message": "Method not found"},
        })
        return
    source_id = request["params"]["sessionId"]
    with state_lock:
        session_id = f"branch-{next_session}"
        next_session += 1
        selected_models[session_id] = selected_models.get(source_id, model_ids[0])
    while fork_release is not None and not os.path.exists(fork_release):
        time.sleep(0.01)
    respond(request["id"], {"sessionId": session_id})


def session_update(session_id, update):
    send({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": session_id, "update": update}})


def sync_barrier(session_id, tag):
    if emit_sync_barriers:
        session_update(session_id, {"sessionUpdate": "test_sync_barrier", "tag": tag})


def rollover_turn(session_id, message_id, content, started=True):
    if started:
        session_update(session_id, {"sessionUpdate": "state_update", "state": "running"})
    session_update(session_id, {"sessionUpdate": "user_message", "messageId": message_id,
                                "content": content})
    session_update(session_id, {"sessionUpdate": "agent_message_chunk", "messageId": "agent-" + message_id,
                                "content": {"type": "text", "text": "unrelated reply"}})
    session_update(session_id, {"sessionUpdate": "state_update", "state": "idle", "stopReason": "refusal"})


def prompt(request):
    params = request["params"]
    session_id = params["sessionId"]
    text = next((block.get("text", "") for block in params["prompt"] if block.get("type") == "text"), "")
    if "MOCK_REJECT" in text:
        send({"jsonrpc": "2.0", "id": request["id"], "error": {"code": -32602, "message": "prompt rejected"}})
        return
    message_id = f"user-{request['id']}" if supports_steer else "user-1"
    if rollover_receipt_order:
        rollover_turn(session_id, "rollover-before", params["prompt"],
                      started=rollover_receipt_order != "after-echo")
    output_overflow_case = text in ("MOCK_CAPTURE_IMAGE_ECHOES", "MOCK_CAPTURE_ANSWER_OVERFLOW")
    delayed_receipt = prompt_receipt_order == "after-idle" or output_overflow_case
    pre_echo_answer = text == "MOCK_CAPTURE_PRE_ECHO"
    if prompt_receipt_order != "after-echo" and not delayed_receipt and not pre_echo_answer:
        respond(request["id"], {"messageId": message_id})
    if text in ("MOCK_ACTIVE_BEFORE_ECHO", "MOCK_UNRELATED_ROLLOVERS"):
        session_update(session_id, {"sessionUpdate": "state_update", "state": "idle", "stopReason": "refusal"})
        time.sleep(0.2)  # Let the waiter observe Idle if it already has the receipt.
        session_update(session_id, {"sessionUpdate": "state_update", "state": repeat_idle_before or "running"})
        if prompt_receipt_order == "after-echo":
            # Deliberately put the receipt after activation but before the live echo.
            respond(request["id"], {"messageId": message_id})
        if text == "MOCK_UNRELATED_ROLLOVERS":
            session_update(session_id, {"sessionUpdate": "state_update", "state": "idle", "stopReason": "refusal"})
            for index in range(12):
                rollover_turn(session_id, f"wrong-{index}", params["prompt"])
                sync_barrier(session_id, f"rollover-{index}")
                if rollover_step_dir is not None:
                    next_gate = os.path.join(rollover_step_dir, f"next-{index}")
                    while not os.path.exists(next_gate):
                        time.sleep(0.005)
                else:
                    time.sleep(1)
            return
        if active_release is not None:
            sync_barrier(session_id, "active-before-echo")
            while not os.path.exists(active_release):
                time.sleep(0.005)
        else:
            time.sleep(6)  # A stale Idle must not expire while this foreground turn is active.
        session_update(session_id, {"sessionUpdate": "user_message", "messageId": message_id,
                                    "content": params["prompt"]})
        session_update(session_id, {"sessionUpdate": "agent_message_chunk", "messageId": "active-answer",
                                    "content": {"type": "text", "text": "late echo after activation"}})
        session_update(session_id, {"sessionUpdate": "state_update", "state": "idle", "stopReason": "end_turn"})
        return
    if text in ("MOCK_MISSING_ECHO", "MOCK_LATE_ECHO"):
        if text == "MOCK_MISSING_ECHO" and idle_release is not None:
            while not os.path.exists(idle_release):
                time.sleep(0.005)
        session_update(session_id, {"sessionUpdate": "state_update", "state": "running"})
        session_update(session_id, {"sessionUpdate": "agent_message_chunk", "messageId": "unmatched-answer",
                                    "content": {"type": "text", "text": "unmatched answer"}})
        session_update(session_id, {"sessionUpdate": "state_update", "state": "idle", "stopReason": "end_turn"})
        if delayed_receipt or prompt_receipt_order == "after-echo":
            respond(request["id"], {"messageId": message_id})
        if text == "MOCK_LATE_ECHO":
            session_update(session_id, {"sessionUpdate": "user_message", "messageId": message_id,
                                        "content": params["prompt"]})
            session_update(session_id, {"sessionUpdate": "agent_message_chunk", "messageId": "matched-answer",
                                        "content": {"type": "text", "text": "matched answer"}})
            session_update(session_id, {"sessionUpdate": "state_update", "state": "idle", "stopReason": "end_turn"})
        else:
            sync_barrier(session_id, "uncorrelated-idle")
            if request_log is not None:
                with open(request_log + ".uncorrelated-idle", "w", encoding="utf-8"):
                    pass
        return
    answerless = text in ("MOCK_ANSWERLESS_IDLE", "MOCK_MALFORMED_THOUGHTS")
    if "--omit-prompt-running" not in sys.argv and not repeat_idle_before and not answerless:
        session_update(session_id, {"sessionUpdate": "state_update", "state": "running"})
    if text == "MOCK_CAPTURE_TRUNCATED_TERMINAL":
        for _ in range(5):
            session_update(session_id, {
                "sessionUpdate": "terminal_output_chunk", "terminalId": "terminal-1",
                "data": "A" * (4 * 1024 * 1024),
            })
        text = "terminal output truncated"
    if pre_echo_answer:
        # Another insertion in this foreground turn is not a rollover boundary.
        session_update(session_id, {"sessionUpdate": "user_message", "messageId": "same-turn-steer",
                                    "content": [{"type": "text", "text": "same turn steer"}]})
        session_update(session_id, {
            "sessionUpdate": "agent_message_chunk", "messageId": "agent-1",
            "content": {"type": "text", "text": "before "},
        })
        if prompt_receipt_order != "after-echo" and not delayed_receipt:
            respond(request["id"], {"messageId": message_id})
        text = "after"
    if supports_steer and text != "MOCK_CAPTURE_IMAGE_ECHOES":
        session_update(session_id, {"sessionUpdate": "user_message", "messageId": message_id,
                                    "content": params["prompt"]})
    if repeat_idle_before:
        session_update(session_id, {"sessionUpdate": "state_update", "state": "idle", "stopReason": "refusal"})
        if repeat_idle_before != "none":
            session_update(session_id, {"sessionUpdate": "state_update", "state": repeat_idle_before})
    if prompt_receipt_order == "after-echo" and not delayed_receipt:
        respond(request["id"], {"messageId": message_id})
    if text in ("MOCK_LONG_THOUGHT_NO_RUNNING", "MOCK_LONG_WHOLE_THOUGHT_NO_RUNNING"):
        thought = {"type": "text", "text": "thinking"}
        whole = text == "MOCK_LONG_WHOLE_THOUGHT_NO_RUNNING"
        session_update(session_id, {"sessionUpdate": "agent_thought" if whole else "agent_thought_chunk",
                                    "messageId": "thought-1", "content": [thought] if whole else thought})
        if active_release is not None:
            sync_barrier(session_id, "thought-sent")
            while not os.path.exists(active_release):
                time.sleep(0.005)
        else:
            time.sleep(6)  # The real Idle arrives after Kit's ambiguity window.
        text = "streaming"
    answer_patches = {"MOCK_ANSWER_PATCH_OMITTED": {},
                      "MOCK_ANSWER_PATCH_NULL": {"content": None},
                      "MOCK_ANSWER_PATCH_EMPTY": {"content": []},
                      "MOCK_ANSWER_PATCH_EMPTY_TEXT": {"content": [{"type": "text", "text": ""}]},
                      "MOCK_ANSWER_PATCH_EMPTY_CHUNK": {"sessionUpdate": "agent_message_chunk",
                                                       "content": {"type": "text", "text": ""}}}
    if text in answer_patches:
        session_update(session_id, {"sessionUpdate": "agent_message", "messageId": "answer",
                                    **answer_patches[text]})
        session_update(session_id, {"sessionUpdate": "state_update", "state": "idle", "stopReason": "refusal"})
        # No Running update: only the real answer can verify the next Idle.
        session_update(session_id, {"sessionUpdate": "agent_message", "messageId": "answer",
                                    "content": [{"type": "text", "text": "real answer"}]})
        session_update(session_id, {"sessionUpdate": "state_update", "state": "idle", "stopReason": "end_turn"})
        return
    if answerless:
        if idle_release is not None:
            while not os.path.exists(idle_release):
                time.sleep(0.005)
        session_update(session_id, {"sessionUpdate": "state_update", "state": "idle", "stopReason": "error"})
        if text == "MOCK_MALFORMED_THOUGHTS":
            session_update(session_id, {"sessionUpdate": "agent_thought"})
            session_update(session_id, {"sessionUpdate": "agent_thought_chunk"})
            session_update(session_id, {"sessionUpdate": "agent_thought_chunk",
                                        "content": {"type": "text", "text": "missing message ID"}})
            for i, patch in enumerate(({}, {"content": None}, {"content": []},
                                       {"content": [{"type": "text"}]},
                                       {"content": [{"type": "text", "text": ""}]})):
                session_update(session_id, {"sessionUpdate": "agent_thought",
                                            "messageId": f"empty-thought-{i}", **patch})
            session_update(session_id, {"sessionUpdate": "agent_thought_chunk", "messageId": "empty-chunk",
                                        "content": {"type": "text", "text": ""}})
            empty_extension = {"type": "_empty"}
            session_update(session_id, {"sessionUpdate": "agent_thought_chunk", "messageId": "extension-chunk",
                                        "content": empty_extension})
            session_update(session_id, {"sessionUpdate": "agent_thought", "messageId": "extension-replacement",
                                        "content": [{**empty_extension, "_meta": {"hint": "ignored"}}]})
        if delayed_receipt:
            respond(request["id"], {"messageId": message_id})
        sync_barrier(session_id, "answerless-idle")
        return
    if text == "MOCK_CAPTURE_IMAGE_ECHOES":
        for _ in range(5):
            session_update(session_id, {
                "sessionUpdate": "user_message_chunk", "messageId": message_id,
                "content": {"type": "image", "mimeType": "image/png", "data": "A" * (4 * 1024 * 1024)},
            })
        text = "images echoed"
    if text == "MOCK_CAPTURE_ANSWER_OVERFLOW":
        for _ in range(5):
            session_update(session_id, {
                "sessionUpdate": "agent_message_chunk", "messageId": "agent-1",
                "content": {"type": "text", "text": "x" * (4 * 1024 * 1024)},
            })
    if "MOCK_PERMISSION" in text:
        send({
            "jsonrpc": "2.0", "id": "permission-1", "method": "session/request_permission",
            "params": {"sessionId": session_id, "title": "Approve?", "options": []},
        })
    if "MOCK_HANG" in text:
        return
    should_gate = prompt_release is not None and (
        prompt_release_text is None or prompt_release_text == text
    )
    while should_gate and not os.path.exists(prompt_release):
        time.sleep(0.01)
    if prompt_release is None:
        time.sleep(0.40)
    if "MOCK_CWD" in text:
        text = os.getcwd()
    if "MOCK_SELECTED_MODEL" in text:
        text = selected_models.get(session_id, model_ids[0])
    if "MOCK_STRUCTURED_OUTPUT" in text:
        text = json.dumps({"approved": True, "reason": "mock approved"})
    if "MOCK_TURN_ERROR" in text:
        send({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": session_id, "update": {"sessionUpdate": "state_update", "state": "idle", "stopReason": "_error"}}})
        return
    if "MOCK_REFUSAL" in text:
        send({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": session_id, "update": {"sessionUpdate": "state_update", "state": "idle", "stopReason": "refusal"}}})
        return
    if "MOCK_MEDIA" in text:
        text = ",".join(block.get("type", "unknown") for block in params["prompt"])
    if not text and any(block.get("type") in ("image", "audio") for block in params["prompt"]):
        send({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {"sessionId": session_id, "update": {
                "sessionUpdate": "user_message", "messageId": "attachment-user",
                "content": params["prompt"],
            }},
        })
    if "MOCK_ECHO" in text:
        send({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {"sessionId": session_id, "update": {
                "sessionUpdate": "user_message_chunk",
                "messageId": "user-1",
                "content": {"type": "text", "text": text},
            }},
        })
    if "MOCK_EMPTY_REPLACEMENT" in text:
        send({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": session_id, "update": {"sessionUpdate": "user_message", "messageId": "empty-user", "content": []}}})
    if "MOCK_NULL_REPLACEMENT" in text:
        send({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": session_id, "update": {"sessionUpdate": "user_message", "messageId": "null-user", "content": None}}})
    if "MOCK_OMITTED_REPLACEMENT" in text:
        send({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": session_id, "update": {"sessionUpdate": "user_message", "messageId": "omitted-user"}}})
    if "MOCK_INTERRUPTION" in text:
        for update in [
            {"sessionUpdate": "agent_message_chunk", "messageId": "agent-1", "content": {"type": "text", "text": "stale response"}},
            {"sessionUpdate": "notice", "severity": "warning", "title": "Response interrupted; replacement follows"},
            {"sessionUpdate": "agent_message", "messageId": "agent-1", "content": [{"type": "text", "text": "fresh response"}]},
        ]:
            send({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": session_id, "update": update}})
        text = "replacement done"
    if "MOCK_UNKNOWN" in text:
        send({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": session_id, "update": {"sessionUpdate": "vendor_future_update", "opaque": {"value": 1}}}})
    if "MOCK_SETTLEMENT" in text:
        for active in [True, True, False, False]:
            send({"jsonrpc": "2.0", "method": "kit/turn/state", "params": {"turn_id": 41, "active": active}})
    if "MOCK_BACKGROUND" in text:
        send({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": session_id, "update": {
            "sessionUpdate": "tool_call_update", "toolCallId": "background-1", "title": "Background task", "rawInput": {"background": True},
        }}})
    if "MOCK_BACKGROUND_RECOMPUTE" in text:
        for update in [
            {"sessionUpdate": "tool_call_update", "toolCallId": "late-background", "title": "Late background"},
            {"sessionUpdate": "tool_call_update", "toolCallId": "late-background", "rawInput": {"background": True}},
            {"sessionUpdate": "tool_call_update", "toolCallId": "cleared-background", "title": "Cleared background", "rawInput": {"background": True}},
            {"sessionUpdate": "tool_call_update", "toolCallId": "cleared-background", "rawInput": None},
        ]:
            send({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": session_id, "update": update}})
    if "MOCK_RICH_OUTPUT" in text:
        updates = [
            {
                "sessionUpdate": "agent_thought_chunk",
                "messageId": "thought-1",
                "content": {"type": "text", "text": "outdated thought"},
            },
            {
                "sessionUpdate": "agent_thought_chunk",
                "messageId": "thought-2",
                "content": {"type": "text", "text": "latest "},
            },
            {
                "sessionUpdate": "agent_thought_chunk",
                "messageId": "thought-2",
                "content": {"type": "text", "text": "thought"},
            },
            {
                "sessionUpdate": "agent_message_chunk",
                "messageId": "agent-1",
                "content": {
                    "type": "image",
                    "data": "aGVsbG8=",
                    "mimeType": "image/png",
                },
            },
            {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "call-1",
                "title": "Inspect files",
            },
            {"sessionUpdate": "tool_call_update", "toolCallId": "call-1"},
            {
                "sessionUpdate": "tool_call_update",
                "toolCallId": "call-1",
                "status": "completed",
            },
            {
                "sessionUpdate": "plan_update",
                "plan": {"type": "items", "planId": "main", "entries": [
                    {"content": "Inspect", "priority": "high", "status": "completed"}
                ]},
            },
            {"sessionUpdate": "usage_update", "used": 10, "size": 100},
            {"sessionUpdate": "fixture_edge", "nested": {"value": 1}},
        ]
        for update in updates:
            send({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {"sessionId": session_id, "update": update},
            })
            compaction = None
            if update["sessionUpdate"] == "tool_call_update" and "title" in update:
                compaction = "in_progress"
            elif update["sessionUpdate"] == "tool_call_update" and "status" in update:
                compaction = "completed"
                sys.stderr.write("mock diagnostic\n")
                sys.stderr.flush()
            if compaction:
                send({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {"sessionId": session_id, "update": {
                        "sessionUpdate": "compaction_update", "compactionId": "mock-compaction", "status": compaction,
                    }},
                })
        text = "rich done"
    if "MOCK_SHARED_MESSAGE_IDS" in text:
        for role, value in [("user_message", "User text"), ("agent_thought_chunk", "Thought text"), ("agent_message_chunk", "Assistant text")]:
            content = {"type": "text", "text": value}
            if role == "user_message":
                content = [content]
            send({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": session_id, "update": {"sessionUpdate": role, "messageId": "shared-id", "content": content}}})
    send({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {
            "sessionId": session_id,
            "update": {
                "sessionUpdate": "agent_message_chunk",
                "messageId": "agent-1",
                "content": {"type": "text", "text": text},
            },
        },
    })
    send({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": session_id, "update": {"sessionUpdate": "state_update", "state": "idle", "stopReason": "end_turn", "usage": {"totalTokens": 12, "inputTokens": 7, "outputTokens": 5}}}})
    if delayed_receipt:
        if rollover_receipt_order or output_overflow_case:
            rollover_turn(session_id, "rollover-after", params["prompt"])
        respond(request["id"], {"messageId": message_id})
    if "--exit-after-prompt" in sys.argv:
        time.sleep(0.05)
        os._exit(0)


def steer_prompt(request):
    global next_steer
    params = request["params"]
    text = next((block.get("text", "") for block in params["prompt"] if block.get("type") == "text"), "")
    if "MOCK_AUTH_STEER" in text:
        send({"jsonrpc": "2.0", "id": request["id"], "error": {
            "code": -32000, "message": "remote-secret-message",
            "data": {"methodId": "selected-login", "token": "remote-secret-data"},
        }})
        return
    if "MOCK_REJECT_STEER" in text:
        send({"jsonrpc": "2.0", "id": request["id"], "error": {"code": -32602, "message": "steer rejected"}})
        return
    with state_lock:
        message_id = f"steered-{next_steer}"
        next_steer += 1
    while steer_ack_release is not None and not os.path.exists(steer_ack_release):
        time.sleep(0.01)
    respond(request["id"], {"messageId": message_id})
    send({
        "jsonrpc": "2.0", "method": "session/update",
        "params": {"sessionId": params["sessionId"], "update": {
            "sessionUpdate": "user_message", "messageId": message_id, "content": params["prompt"],
        }},
    })


def close(request):
    global failed_close
    if "--ignore-close" in sys.argv:
        return
    if "--slow-close" in sys.argv:
        time.sleep(0.40)
    session_id = request["params"]["sessionId"]
    should_gate = close_release is not None and (
        close_release_session is None or close_release_session == session_id
    )
    while should_gate and not os.path.exists(close_release):
        time.sleep(0.01)
    with state_lock:
        should_fail = (fail_close_session == session_id and not failed_close) or (
            fail_first_close and not failed_close
        )
        if should_fail:
            failed_close = True
    if should_fail:
        send({
            "jsonrpc": "2.0",
            "id": request["id"],
            "error": {"code": -32000, "message": "close failed"},
        })
    else:
        respond(request["id"], {})


for line in sys.stdin:
    request = json.loads(line)
    method = request.get("method")
    log_request(request)
    if method == "initialize":
        respond(request["id"], {
            "protocolVersion": int(option("--protocol-version") or "2"),
            "info": {"name": "mock-acp", "version": "2.0.0"},
            "authMethods": [{"type": "agent", "methodId": "browser-login", "name": "secret-name", "description": "secret-description"}],
            "capabilities": {"session": {
                "prompt": {
                    **{name: {} for name in prompt_capability_names if name},
                    **({"delivery": {"steer": {}}} if supports_steer else {}),
                },
                **({"fork": {}} if supports_fork else {}),
                **({"additionalDirectories": {}} if "--additional-directories" in sys.argv else {}),
            }},
        })
    elif method == "session/new":
        while new_release is not None and not os.path.exists(new_release):
            time.sleep(0.01)
        session_id = argument_value("--session-id") or "base"
        selected_models[session_id] = model_ids[0]
        result = {"sessionId": session_id}
        if os.environ.get("MOCK_EXIT_TAIL"):
            sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result}))
            sys.stdout.flush()
            os._exit(0)
        if supports_models:
            result["configOptions"] = [{
                "configId": "model",
                "name": "Model",
                "category": "model",
                "type": "select",
                "currentValue": model_ids[0],
                "options": [
                    {"value": value, "name": value} for value in model_ids
                ],
            }]
        if initial_foreground:
            update = {"sessionUpdate": "state_update", "state": initial_foreground}
            if initial_foreground == "idle":
                update["stopReason"] = "refusal"
            session_update(session_id, update)
        respond(request["id"], result)
        if "--crash-after-new" in sys.argv:
            threading.Thread(target=lambda: (time.sleep(0.05), os._exit(86)), daemon=True).start()
        send({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": result["sessionId"],
            "update": {"sessionUpdate": "available_commands_update", "availableCommands": [
                {"name": "compact", "description": "Compact the session context"}
            ]},
        }})
    elif method == "session/list":
        cursor = request.get("params", {}).get("cursor")
        if cursor is None:
            respond(request["id"], {
                "sessions": [{
                    "sessionId": "catalog-new", "cwd": request["params"]["cwd"],
                    "title": "Newest session", "updatedAt": "2026-08-30T12:34:56.123Z",
                }],
                "nextCursor": "page:2",
            })
        elif cursor == "page:2":
            respond(request["id"], {
                "sessions": [{
                    "sessionId": "catalog-old", "cwd": request["params"]["cwd"],
                    "title": "Older session", "updatedAt": "2026-08-29T10:00:00Z",
                }]
            })
        else:
            send({"jsonrpc": "2.0", "id": request["id"], "error": {"code": -32602, "message": "invalid cursor"}})
    elif method == "session/resume":
        if os.environ.get("MOCK_STALE_LOCK") and not globals().get("effective_force", False):
            send({
                "jsonrpc": "2.0", "id": request["id"],
                "error": {"code": -32000, "message": "session is locked; use --force to override a stale lock"},
            })
            continue
        fail_once = os.environ.get("MOCK_FAIL_RESUME_ONCE_FILE") or os.environ.get("MOCK_FAIL_LOAD_ONCE_FILE")
        if fail_once and not os.path.exists(fail_once):
            with open(fail_once, "w", encoding="utf-8") as marker:
                marker.write("failed")
            send({
                "jsonrpc": "2.0", "id": request["id"],
                "error": {"code": -32000, "message": "injected load failure"},
            })
            continue
        session_id = request["params"]["sessionId"]
        selected_models[session_id] = model_ids[0]
        replay_updates = [
            {"sessionUpdate": "user_message_chunk", "messageId": "user-1", "content": {"type": "text", "text": "replayed user"}},
            {"sessionUpdate": "agent_message_chunk", "messageId": "agent-1", "content": {"type": "text", "text": "replayed assistant"}},
        ]
        if "--replay-shared-ids" in sys.argv:
            replay_updates = [
                {"sessionUpdate": kind, "messageId": "shared", "content": {"type": "text", "text": "text"}}
                for kind in ["user_message_chunk", "agent_thought_chunk", "agent_message_chunk"]
            ] + [{"sessionUpdate": "agent_message", "messageId": "shared",
                  "content": [{"type": "text", "text": "answer"}]}]
        for update in replay_updates:
            send({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": session_id, "update": update}})
        result = {}
        if supports_models:
            result["configOptions"] = [{
                "configId": "model", "name": "Model", "category": "model", "type": "select",
                "currentValue": model_ids[0], "options": [{"value": value, "name": value} for value in model_ids],
            }]
        respond(request["id"], result)
        send({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": session_id,
            "update": {"sessionUpdate": "available_commands_update", "availableCommands": [{"name": "compact", "description": "Compact the session context"}]},
        }})
    elif method == "session/fork":
        threading.Thread(target=fork, args=(request,), daemon=True).start()
    elif method == "kit/subagent/transcript/read":
        params = request["params"]
        if "session_id" not in params or params.get("generation") != 1 or params.get("id") != "fixture-child":
            send({"jsonrpc": "2.0", "id": request["id"], "error": {"code": -32602, "message": "invalid child identity"}})
        else:
            cursor = params["cursor"]
            updates = [] if cursor else [
                {"sessionUpdate": "agent_message_chunk", "messageId": "child-message", "content": {"type": "text", "text": "Child-only fixture output"}},
            ]
            respond(request["id"], {"updates": updates, "next_cursor": 128, "generation": 1, "caught_up": True})
    elif method == "kit/subagent/steer":
        params = request["params"]
        if "session_id" not in params or params.get("generation") != 1 or params.get("id") != "fixture-child" or not isinstance(params.get("prompt"), str):
            send({"jsonrpc": "2.0", "id": request["id"], "error": {"code": -32602, "message": "invalid child steer"}})
        else:
            respond(request["id"], {"receipt": {"accepted": True}})
    elif method == "session/prompt":
        delivery = request["params"].get("delivery")
        if delivery is None:
            threading.Thread(target=prompt, args=(request,), daemon=True).start()
        elif delivery == "steer" and supports_steer:
            threading.Thread(target=steer_prompt, args=(request,), daemon=True).start()
        else:
            send({"jsonrpc": "2.0", "id": request["id"], "error": {"code": -32602, "message": "unsupported prompt delivery"}})
    elif method == "session/set_config_option":
        params = request["params"]
        value = params["value"]
        if params["configId"] != "model" or value not in model_ids:
            send({
                "jsonrpc": "2.0",
                "id": request["id"],
                "error": {"code": -32602, "message": "unknown model"},
            })
        else:
            selected_models[params["sessionId"]] = value
            respond(request["id"], {"configOptions": []})
    elif method == "session/cancel":
        pass
    elif method == "session/close":
        threading.Thread(target=close, args=(request,), daemon=True).start()
