#!/usr/bin/env python3
"""Real Kit ACP parent + synthetic child notices, with local-only inference.

This verifies delivery, not provider retry accounting or retry rate limiting.
The child cannot finish until its scheduled notice reaches the parent's client.
"""
import collections
import concurrent.futures
import http.server
import json
import os
import pathlib
import queue
import subprocess
import sys
import tempfile
import threading

KIT = sys.argv[1]
CHILD = str(pathlib.Path(__file__).with_name("mock-acp-retry.py").resolve())


def run(version, background, notice_support=True):
    with tempfile.TemporaryDirectory() as directory:
        root = pathlib.Path(directory)
        (root / ".kit").mkdir()
        release = root / "release"
        config = ('provider = "openrouter"\nmodel = "test/model"\n'
                  'credential_store = "memory"\n[titles]\nenabled = false\n'
                  '[acp.retry]\ncommand = "python3"\n'
                  f'args = {json.dumps([CHILD, str(version), str(release)])}\n')
        (root / ".kit/config.toml").write_text(config)
        requests = []
        errors = queue.Queue()

        class Provider(http.server.BaseHTTPRequestHandler):
            def log_message(self, *_args):
                pass

            def do_POST(self):
                try:
                    body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                    requests.append(body)
                    if len(requests) == 1:
                        args = {"script": 'return subagent({prompt:"transport", harness:"acp.retry"})'}
                        if background:
                            args["background"] = True
                        delta = {"role": "assistant", "tool_calls": [{"index": 0, "id": "retry-delivery",
                                 "type": "function", "function": {"name": body["tools"][0]["function"]["name"],
                                 "arguments": json.dumps(args)}}]}
                        reason = "tool_calls"
                    else:
                        done = "CHILD_DONE" in json.dumps(body["messages"])
                        delta = {"role": "assistant", "content": "PARENT_DONE" if done else ""}
                        reason = "stop"
                    chunk = {"id": "local", "choices": [{"index": 0, "delta": delta, "finish_reason": reason}]}
                    response = ("data: " + json.dumps(chunk) + "\n\ndata: [DONE]\n\n").encode()
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.send_header("Content-Length", str(len(response)))
                    self.end_headers()
                    self.wfile.write(response)
                except Exception as exc:
                    errors.put(exc)
                    raise

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Provider)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        environment = {"HOME": directory, "PATH": os.environ.get("PATH", "/usr/bin:/bin"),
                       "TOKIO_WORKER_THREADS": "2",
                       "OPENROUTER_API_KEY": "local-only",
                       "OPENROUTER_BASE_URL": f"http://127.0.0.1:{server.server_port}"}
        # A file, rather than an unread stderr pipe, cannot block the child.
        with (root / "stderr").open("w+") as stderr:
            process = subprocess.Popen([KIT, "acp", "--protocol-version", str(version),
                                        "--root", directory], env=environment,
                                       stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                       stderr=stderr, text=True)
            received = queue.Queue()

            def reader():
                for line in process.stdout:
                    received.put(json.loads(line))
                received.put(None)

            threading.Thread(target=reader, daemon=True).start()
            messages = []

            def send(ident, method, params):
                process.stdin.write(json.dumps({"jsonrpc": "2.0", "id": ident,
                                                "method": method, "params": params}) + "\n")
                process.stdin.flush()

            def receive():
                message = received.get(timeout=25)
                assert message is not None, "ACP parent closed unexpectedly"
                messages.append(message)
                # Never silently allow an unexpected interactive permission request.
                assert not ("method" in message and "id" in message), message
                assert "error" not in message, message
                return message

            def response(ident):
                while True:
                    message = receive()
                    if message.get("id") == ident:
                        return message["result"]

            try:
                send(1, "initialize", {"protocolVersion": version,
                     "clientInfo": {"name": "retry-test", "version": "1"}, "clientCapabilities": {"subagents": {}, "session": {"notices": {}} if notice_support else {}},
                     "info": {"name": "retry-test", "version": "1"}, "capabilities": {}})
                assert response(1)["protocolVersion"] == version
                send(2, "session/new", {"cwd": directory, "mcpServers": []})
                session = response(2)["sessionId"]
                send(3, "session/prompt", {"sessionId": session,
                     "prompt": [{"type": "text", "text": "Run the transport test"}]})
                child_ids = set()
                if not notice_support:
                    release.write_text("not negotiated")
                parent_done = False
                while not parent_done:
                    message = receive()
                    params = message.get("params", {})
                    update = params.get("update", {})
                    if update.get("sessionUpdate") == "notice" and update["title"].startswith("Provider retry "):
                        assert params["sessionId"] != session, "child notice lost its owner"
                        child_ids.add(params["sessionId"])
                        if update["title"] == "Provider retry scheduled":
                            assert not release.exists(), "duplicate scheduled notice"
                            release.write_text("observed")
                    if params.get("sessionId") == session and "PARENT_DONE" in json.dumps(update):
                        parent_done = True
                # A protocol round trip is a deterministic barrier, not a sleep
                # hoping that no second outcome appears.
                send(4, "session/new", {"cwd": directory, "mcpServers": []})
                response(4)
                all_updates = [m.get("params", {}).get("update", {}) for m in messages]
                all_notices = [u for u in all_updates if u.get("sessionUpdate") == "notice"]
                if not notice_support:
                    assert not all_notices, all_notices
                    assert errors.empty(), list(errors.queue)
                    return
                retries = [u for u in all_notices if u["title"].startswith("Provider retry ")]
                assert retries == [
                    {"sessionUpdate": "notice", "severity": "info", "title": "Provider retry scheduled",
                     "description": "Retrying in 25 ms."},
                    {"sessionUpdate": "notice", "severity": "info", "title": "Provider retry succeeded",
                     "description": "2 attempts completed."},
                ], retries
                assert len(child_ids) == 1
                assert any(n["title"] == "Ordinary notice" for n in all_notices)
                for update in all_updates:
                    if update.get("sessionUpdate") == "agent_message_chunk":
                        assert "Provider retry" not in json.dumps(update["content"]), update
                terminals = collections.Counter(u.get("toolCallId") for u in all_updates
                            if u.get("status") in ("completed", "failed"))
                assert terminals and all(n == 1 for n in terminals.values()), terminals
                assert errors.empty(), list(errors.queue)
            except Exception:
                stderr.flush()
                stderr.seek(0)
                print(f"v{version} background={background}; messages={json.dumps(messages)[-12000:]}", file=sys.stderr)
                print(stderr.read()[-4000:], file=sys.stderr)
                raise
            finally:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
                server.shutdown()


cases = [
    (protocol, detached, True)
    for protocol in (1, 2)
    for detached in (False, True)
] + [
    (1, detached, False)
    for detached in (False, True)
]
with concurrent.futures.ThreadPoolExecutor(max_workers=len(cases)) as pool:
    futures = [
        pool.submit(run, protocol, detached, notice_support)
        for protocol, detached, notice_support in cases
    ]
    for future in futures:
        future.result()
