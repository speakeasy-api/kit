#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cd "$work"
unset KIT_MCP_SERVERS
export KIT_INSTALL_TOKEN=fixture
export RUNNER_TEMP="$work" GITHUB_OUTPUT="$work/outputs" KIT_BINARY="$work/mock kit"
export KIT_PROJECT_ROOT='project dir' KIT_MCP_CONFIG='my config.json'
mkdir "$KIT_PROJECT_ROOT"
touch "$KIT_MCP_CONFIG"
export KIT_PROVIDER=gemini KIT_MODEL=test GEMINI_API_KEY=fixture
export KIT_PROMPT=$'--help\n$(exit 1) "quoted"'
cat > "$KIT_BINARY" <<'SH'
#!/usr/bin/env bash
set -euo pipefail
[[ $1 == prompt && $2 == --root && $3 -ef 'project dir' ]]
[[ $4 == --provider && $5 == "$KIT_PROVIDER" && $6 == --model && $7 == test ]]
[[ $8 == --mcp-config && ${10} == -- ]]
if [[ -n ${KIT_MCP_CONFIG:-} ]]; then
  [[ $9 -ef 'my config.json' ]]
else
  [[ $9 == "$HOME/mcp.json" ]]
  python3 - "$9" <<'PYTEST'
import json
import os
import sys
from pathlib import Path

servers = json.loads(Path(sys.argv[1]).read_text())["mcpServers"]
assert servers.pop("public") == {"type": "http", "url": "https://public.example/mcp"}
assert set(servers) == {"one", "two"}
for name, server in servers.items():
    url = f"https://service.example/{name}?workspace=docs"
    assert server["url"] == url
    auth = server["auth"]
    command = auth.pop("tokenCommand")
    assert command[0] == "/bin/sh" and Path(command[1]).is_file()
    assert command[2] == "https://issuer.example/"
    assert auth == {
        "type": "workload_identity", "resource": url, "grant": "jwtBearer",
        "tokenEndpoint": "https://issuer.example/token", "endpointMode": "explicit",
    }
assert (Path.home() / ".kit/config.toml").exists() == (os.environ["KIT_PROVIDER"] == "speakeasy")
PYTEST
fi
[[ ${11} == $'--help\n$(exit 1) "quoted"' && $# == 11 ]]
[[ -z ${KIT_INSTALL_TOKEN+x} && -z ${GITHUB_OUTPUT+x} && -z ${GITHUB_ENV+x} ]]
printf '%s' "$HOME" > home-path
if [[ $5 == speakeasy ]]; then
  grep -q 'tokenCommand = \["/bin/sh", .*github-oidc-token.sh", "https://issuer.example/"\]' "$HOME/.kit/config.toml"
  grep -q 'tokenEndpoint = "https://issuer.example/token"' "$HOME/.kit/config.toml"
fi
case ${MODE:-} in
  fail) echo partial; exit 42 ;;
  empty) printf '\342\200\203\n' ;;
  *) printf 'first\nsession_id: embedded\nEOF\n::notice::last\n' ;;
esac
echo 'session_id: final'
SH
chmod +x "$KIT_BINARY"
run() { python3 "$root/scripts/kit-action.py" > log 2>&1; }
run || { cat log; exit 1; }
[[ ! -e $(cat home-path) ]]
file=$(sed -n '1s/^response-file=//p' outputs)
delimiter=$(sed -n '2s/^response<<//p' outputs)
[[ -n $delimiter && $(tail -1 outputs) == "$delimiter" ]]
printf 'first\nsession_id: embedded\nEOF\n::notice::last' > expected
diff -u expected "$file"
python3 - "$file" <<'PYTEST'
from pathlib import Path
import sys

_, framing, payload = Path("outputs").read_bytes().split(b"\n", 2)
end = b"\n" + framing.split(b"<<")[1] + b"\n"
assert payload.endswith(end)
assert payload[:-len(end)] == Path(sys.argv[1]).read_bytes()
PYTEST
if grep -q '::notice::' log; then exit 1; fi
: > outputs
status=0
MODE=fail run || status=$?
[[ $status == 42 && ! -s outputs && ! -e $(cat home-path) ]]
if MODE=empty run; then exit 1; fi
grep -q 'empty answer' log
[[ ! -s outputs ]]
export KIT_PROVIDER=speakeasy SPEAKEASY_WORKLOAD_ISSUER=https://issuer.example/
export SPEAKEASY_INFERENCE_URL=https://inference.example SPEAKEASY_PROJECT_ID=12345678-1234-1234-1234-123456789abc
export ACTIONS_ID_TOKEN_REQUEST_URL=https://example.org ACTIONS_ID_TOKEN_REQUEST_TOKEN=''
if run; then exit 1; fi
grep -q 'id-token: write' log
ACTIONS_ID_TOKEN_REQUEST_TOKEN=fixture run || { cat log; exit 1; }
[[ -s outputs && ! -e $(cat home-path) ]]

export KIT_MCP_SERVERS='{
  "one": {"url":"https://service.example/one?workspace=docs","auth":"github-oidc"},
  "two": {"url":"https://service.example/two?workspace=docs","auth":"github-oidc"},
  "public": {"url":"https://public.example/mcp"}
}'
export ACTIONS_ID_TOKEN_REQUEST_TOKEN=fixture
if run; then exit 1; fi
grep -q 'either mcp-config or mcp-servers' log
unset KIT_MCP_CONFIG
run || { cat log; exit 1; }
export KIT_PROVIDER=gemini
unset SPEAKEASY_INFERENCE_URL SPEAKEASY_PROJECT_ID
run || { cat log; exit 1; }
if ACTIONS_ID_TOKEN_REQUEST_TOKEN='' run; then exit 1; fi
grep -q 'id-token: write' log
if KIT_MCP_SERVERS='{"one":{"url":"http://example.org"}}' run; then exit 1; fi
grep -q 'HTTPS URL' log
if KIT_MCP_SERVERS='{"one":{"url":"https://example.org","auth":"typo"}}' run; then exit 1; fi
grep -q 'MCP auth must be' log
if KIT_MCP_SERVERS='{"one":{"url":"https://example.org","url":"https://other.org"}}' run; then exit 1; fi
grep -q 'Duplicate key' log
if KIT_MCP_SERVERS='{"one":{},"one":{"url":"https://example.org"}}' run; then exit 1; fi
grep -q 'Duplicate key' log
