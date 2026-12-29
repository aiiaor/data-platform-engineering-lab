#!/usr/bin/env python3
"""Create a repository-scoped GitHub App token Secret for the local lab."""
import argparse
import base64
import json
import subprocess
import sys
import time
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from render_lab_config import ROOT, read_config


def base64url(data: bytes) -> bytes:
    return base64.urlsafe_b64encode(data).rstrip(b"=")


def request_github(url: str, token: str, payload: dict | None = None) -> dict:
    request = Request(url, data=json.dumps(payload).encode() if payload is not None else None,
                      method="POST" if payload is not None else "GET",
                      headers={"Accept": "application/vnd.github+json", "Authorization": f"Bearer {token}",
                               "X-GitHub-Api-Version": "2022-11-28", "Content-Type": "application/json"})
    with urlopen(request, timeout=20) as response:
        data = json.load(response)
    if not isinstance(data, dict):
        raise ValueError("Unexpected response from GitHub")
    return data


def install(app_id: int, installation_id: int, private_key: Path, repository: str) -> str:
    now = int(time.time())
    header = base64url(json.dumps({"alg": "RS256", "typ": "JWT"}, separators=(",", ":")).encode())
    claims = base64url(json.dumps({"iat": now - 60, "exp": now + 540, "iss": str(app_id)}, separators=(",", ":")).encode())
    signed = header + b"." + claims
    signature = subprocess.run(["openssl", "dgst", "-sha256", "-sign", str(private_key)], input=signed,
                               check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE).stdout
    jwt = (signed + b"." + base64url(signature)).decode()
    owner, repo_name = repository.split("/")
    base = "https://api.github.com/app/installations/" + str(installation_id)
    installation = request_github(base, jwt)
    if installation.get("account", {}).get("login", "").lower() != owner.lower():
        raise ValueError("The GitHub App installation does not belong to the configured repository owner")
    issued = request_github(base + "/access_tokens", jwt, {"repositories": [repo_name]})
    permissions = issued.get("permissions", {})
    if permissions.get("contents") != "write" or permissions.get("pull_requests") != "write":
        raise ValueError("The GitHub App needs contents and pull request write permissions")
    token, expires = issued.get("token"), issued.get("expires_at")
    if not isinstance(token, str) or not token or not isinstance(expires, str):
        raise ValueError("GitHub returned an incomplete installation token")
    secret = {"apiVersion": "v1", "kind": "Secret", "metadata": {"name": "github-platform-api-credentials", "namespace": "platform-api"},
              "type": "Opaque", "data": {"token": base64.b64encode(token.encode()).decode()}}
    # Send the token on stdin, not in shell history or process arguments. Server-side
    # apply avoids adding a last-applied annotation containing Secret contents.
    subprocess.run(["kubectl", "apply", "--server-side", "--field-manager=soft-serve-setup", "-f", "-"],
                   input=json.dumps(secret).encode(), check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    return expires


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--app-id", required=True, type=int)
    parser.add_argument("--installation-id", required=True, type=int)
    parser.add_argument("--private-key", required=True, type=Path)
    parser.add_argument("--config", type=Path, default=ROOT / "soft-serve.toml")
    args = parser.parse_args()
    try:
        if args.app_id <= 0 or args.installation_id <= 0:
            raise ValueError("App and installation IDs must be positive")
        config = read_config(args.config)
        expires = install(args.app_id, args.installation_id, args.private_key, config["repository"])
    except HTTPError as exc:
        print(f"GitHub App request failed (HTTP {exc.code}); no token was printed", file=sys.stderr)
        return 1
    except (OSError, ValueError, URLError, subprocess.SubprocessError) as exc:
        print(f"Unable to install GitHub App token: {type(exc).__name__}", file=sys.stderr)
        if isinstance(exc, ValueError):
            print(str(exc), file=sys.stderr)
        return 1
    print(f"Updated github-platform-api-credentials in platform-api. Token expires: {expires}")
    print("Restart the platform API Deployment to load the token.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
