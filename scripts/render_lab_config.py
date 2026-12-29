#!/usr/bin/env python3
"""Render owner-specific lab manifests without putting credentials in Git."""
import argparse
import json
import re
import subprocess
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TEMPLATES = {
    "infrastructure/k8s/pipeline-platform-api/deployment.yaml": "pipeline-platform-api-deployment.yaml",
    "infrastructure/helm/airflow/values-lab.yaml": "airflow-values.yaml",
    "infrastructure/helm/pipeline-status-api/values-dev.yaml": "example-api-values.yaml",
    "infrastructure/argocd/pipeline-api-gitops-dev.yaml": "pipeline-api-argocd.yaml",
}


def required(section: dict, name: str) -> str:
    value = section.get(name)
    if not isinstance(value, str) or not value or value != value.strip():
        raise ValueError(f"'{name}' must be a non-empty string without surrounding whitespace")
    return value


def read_config(path: Path) -> dict:
    with path.open("rb") as source:
        config = tomllib.load(source)
    if set(config) != {"github", "images"} or not all(isinstance(config[k], dict) for k in config):
        raise ValueError("Config must contain only [github] and [images] sections")
    github = config["github"]
    images = config["images"]
    if set(github) != {"repository", "branch"}:
        raise ValueError("[github] must contain only repository and branch; never put credentials here")
    keys = {"platform_api", "airflow_repository", "airflow_tag", "example_api_repository", "example_api_tag"}
    if set(images) != keys:
        raise ValueError("[images] must contain the five image fields shown in soft-serve.example.toml")
    repository = required(github, "repository")
    if (not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*/[A-Za-z0-9][A-Za-z0-9_.-]*", repository)
            or repository.lower().endswith('.git') or any(part.upper().startswith(('YOUR_', 'REPLACE_')) for part in repository.split('/'))):
        raise ValueError("github.repository must be your GitHub owner/repository, not a URL or placeholder")
    branch = required(github, "branch")
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._/-]*", branch) or subprocess.run(
        ["git", "check-ref-format", "--branch", branch], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    ).returncode:
        raise ValueError("github.branch must be a valid Git branch name")
    values = {key: required(images, key) for key in keys}
    for key, value in values.items():
        if not re.fullmatch(r"[a-z0-9][a-z0-9._:/@-]*", value) or "//" in value or value.endswith((':', '/')):
            raise ValueError(f"images.{key} contains invalid image characters")
    if not re.fullmatch(r"[a-z0-9_][a-z0-9_.-]{0,127}", values['airflow_tag']) or not re.fullmatch(r"[a-z0-9_][a-z0-9_.-]{0,127}", values['example_api_tag']):
        raise ValueError("Image tags must be valid lowercase Docker tags")
    return {"repository": repository, "branch": branch, **values}


def render(config: dict, output: Path) -> list[Path]:
    repo, branch = config["repository"], config["branch"]
    url = f"https://github.com/{repo}.git"
    values = {
        "GITHUB_REPOSITORY": repo, "GITHUB_BRANCH": branch, "GITHUB_URL": url,
        "GIT_SYNC_REPO_ARG": f"--repo={url}", "GIT_SYNC_REF_ARG": f"--ref={branch}",
        "PLATFORM_API_IMAGE": config["platform_api"],
        "AIRFLOW_IMAGE_REPOSITORY": config["airflow_repository"], "AIRFLOW_IMAGE_TAG": config["airflow_tag"],
        "EXAMPLE_IMAGE_REPOSITORY": config["example_api_repository"], "EXAMPLE_IMAGE_TAG": config["example_api_tag"],
    }
    results = {}
    for source, dest in TEMPLATES.items():
        text = (ROOT / source).read_text(encoding="utf-8")
        markers = re.findall(r'"__([A-Z_]+)__"', text)
        if not markers:
            raise ValueError(f"No configuration markers in {source}")
        for marker in set(markers):
            if marker not in values:
                raise ValueError(f"Unknown marker {marker} in {source}")
            text = text.replace(f'"__{marker}__"', json.dumps(values[marker]))
        if re.search(r"__[A-Z_]+__", text):
            raise ValueError(f"Unresolved configuration marker in {source}")
        results[dest] = text
    output.mkdir(parents=True, exist_ok=True)
    paths = []
    for name, text in results.items():
        path = output / name
        path.write_text(text, encoding="utf-8")
        paths.append(path)
    return paths


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=ROOT / "soft-serve.toml")
    parser.add_argument("--output-dir", type=Path, default=ROOT / "generated")
    args = parser.parse_args()
    try:
        paths = render(read_config(args.config), args.output_dir)
    except (OSError, ValueError, tomllib.TOMLDecodeError) as exc:
        print(f"Configuration error: {exc}", file=sys.stderr)
        return 1
    for path in paths:
        print(path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
