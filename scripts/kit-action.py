"""Run one isolated Kit prompt for the composite GitHub Action."""

import json
import os
import re
import secrets
import subprocess
import tempfile
import uuid
from pathlib import Path
from urllib.parse import urlsplit


ACTION = Path(__file__).resolve().parents[1]


def required(name):
    value = os.getenv(name, "")
    if not value.strip():
        raise SystemExit(f"Missing required {name}")
    return value


def https_url(name, value):
    pattern = r"https://[A-Za-z0-9.-]+(:[0-9]+)?(/[A-Za-z0-9._~%/-]*)?"
    if not isinstance(value, str) or not re.fullmatch(pattern, value):
        raise SystemExit(f"{name} must be an HTTPS URL without credentials, query or fragment")
    return value


def workload(resource):
    issuer = https_url("SPEAKEASY_WORKLOAD_ISSUER", required("SPEAKEASY_WORKLOAD_ISSUER"))
    if not os.getenv("ACTIONS_ID_TOKEN_REQUEST_URL") or not os.getenv("ACTIONS_ID_TOKEN_REQUEST_TOKEN"):
        raise SystemExit("GitHub OIDC requires permissions: id-token: write")
    # Each exchange needs a fresh GitHub OIDC token, including renewals.
    return {
        "tokenCommand": ["/bin/sh", str(ACTION / "scripts/github-oidc-token.sh"), issuer],
        "endpointMode": "explicit",
        "grant": "jwtBearer",
        "tokenEndpoint": f"{issuer.rstrip('/')}/token",
        "resource": resource,
    }


def unique_members(pairs):
    members = {}
    for key, value in pairs:
        if key in members:
            raise SystemExit("Duplicate key in mcp-servers")
        members[key] = value
    return members


def mcp_url(value):
    error = "MCP server url must be an HTTPS URL without credentials or a fragment"
    if not isinstance(value, str) or re.search(r"[\s\x00-\x1f\x7f#\\]", value):
        raise SystemExit(error)
    try:
        parsed = urlsplit(value)
        _ = parsed.port  # Validate the port, including its range.
    except ValueError:
        raise SystemExit(error)
    if parsed.scheme != "https" or not parsed.hostname or parsed.username is not None:
        raise SystemExit(error)
    return value


def configure_mcp(home):
    path = os.getenv("KIT_MCP_CONFIG")
    raw = os.getenv("KIT_MCP_SERVERS")
    if path and raw:
        raise SystemExit("Choose either mcp-config or mcp-servers")
    if not raw:
        return Path(path).resolve(strict=True) if path else None
    try:
        servers = json.loads(raw, object_pairs_hook=unique_members)
    except json.JSONDecodeError as error:
        raise SystemExit(f"Invalid mcp-servers JSON: {error}")
    if not isinstance(servers, dict) or not servers:
        raise SystemExit("mcp-servers must be a nonempty JSON object keyed by server name")
    config = {}
    for name, server in servers.items():
        if not name.strip() or not isinstance(server, dict) or server.keys() - {"url", "auth"}:
            raise SystemExit("Each named MCP server requires url and optionally auth")
        url = mcp_url(server.get("url"))
        entry = {"type": "http", "url": url}
        if "auth" in server:
            if server["auth"] != "github-oidc":
                raise SystemExit("MCP auth must be github-oidc or omitted")
            entry["auth"] = {"type": "workload_identity", **workload(url)}
        config[name] = entry
    path = home / "mcp.json"
    path.write_text(json.dumps({"mcpServers": config}))
    return path


def configure_speakeasy(home):
    endpoint = https_url("SPEAKEASY_INFERENCE_URL", required("SPEAKEASY_INFERENCE_URL"))
    try:
        project = uuid.UUID(required("SPEAKEASY_PROJECT_ID"))
    except ValueError:
        raise SystemExit("SPEAKEASY_PROJECT_ID must be a UUID")
    # These workload values are strings or arrays of strings, also valid TOML.
    settings = "\n".join(
        f"{key} = {json.dumps(value, ensure_ascii=False)}"
        for key, value in workload("urn:speakeasy:inference").items()
    )
    config = home / ".kit/config.toml"
    config.parent.mkdir()
    config.write_text(f"""[inference_providers.speakeasy]
endpoint = "{endpoint}"
[inference_providers.speakeasy.workload]
{settings}
[inference_providers.speakeasy.workload.extensions]
project_id = "{project}"
""")


def main():
    install_token = os.environ.pop("KIT_INSTALL_TOKEN", "")
    prompt = required("KIT_PROMPT")
    provider = required("KIT_PROVIDER")
    model = required("KIT_MODEL")
    root = Path(required("KIT_PROJECT_ROOT")).resolve(strict=True)
    temp = required("RUNNER_TEMP")
    with tempfile.TemporaryDirectory(dir=temp) as directory:
        home = Path(directory)
        if provider == "speakeasy":
            configure_speakeasy(home)
        elif provider in ("anthropic", "gemini", "openrouter"):
            required(f"{provider.upper()}_API_KEY")
        else:
            raise SystemExit("Expected provider anthropic, gemini, openrouter, or speakeasy")

        mcp_config = configure_mcp(home)
        if os.getenv("KIT_BINARY"):
            binary = Path(os.environ["KIT_BINARY"]).resolve(strict=True)
        else:
            if not re.fullmatch(r"latest|v?\d+\.\d+\.\d+", required("KIT_VERSION")):
                raise SystemExit("Expected latest or a Kit version such as v0.3.8")
            binary = home / "bin/kit"
            installer_env = dict(os.environ, KIT_INSTALL_DIR=str(binary.parent))
            if install_token:
                installer_env["KIT_INSTALL_TOKEN"] = install_token
            subprocess.run(
                ["sh", ACTION / "install.sh"],
                check=True,
                env=installer_env,
            )

        args = [binary, "prompt", "--root", root, "--provider", provider, "--model", model]
        if mcp_config:
            args.extend(["--mcp-config", mcp_config])
        env = dict(os.environ, HOME=directory)
        for name in ("GITHUB_OUTPUT", "GITHUB_ENV", "GITHUB_PATH", "GITHUB_STEP_SUMMARY", "KIT_PROMPT"):
            env.pop(name, None)
        # Tool diagnostics may contain workflow command syntax.
        token = secrets.token_hex(32)
        print(f"::stop-commands::{token}", flush=True)
        try:
            result = subprocess.run([*args, "--", prompt], env=env, stdout=subprocess.PIPE)
        finally:
            print(f"\n::{token}::", flush=True)
        if result.returncode:
            raise SystemExit(result.returncode)

    response = re.sub(rb"(?:^|\n)session_id: [^\n]+\n?\Z", b"", result.stdout)
    if not response.decode("utf-8").strip():
        raise SystemExit("Kit returned an empty answer")
    with tempfile.NamedTemporaryFile(dir=temp, suffix=".md", delete=False) as file:
        file.write(response)
    delimiter = secrets.token_hex(32)
    with open(required("GITHUB_OUTPUT"), "ab") as outputs:
        outputs.write(f"response-file={file.name}\nresponse<<{delimiter}\n".encode())
        outputs.write(response)
        outputs.write(f"\n{delimiter}\n".encode())


if __name__ == "__main__":
    main()
