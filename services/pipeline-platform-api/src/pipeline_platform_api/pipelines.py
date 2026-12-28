"""Read pipeline definitions from the same git-synced checkout as the API."""

import os
from pathlib import Path

import yaml

from pipeline_lib.config import validate_pipeline_config


class PipelineCatalogError(Exception):
    """The pipeline configuration catalog cannot be read."""


def _read_pipelines() -> list[tuple[dict, str, str]]:
    directory = Path(os.getenv(
        "PIPELINE_CONFIG_DIR",
        "/workspace/git/repo/data-pipelines/dags/config/pipelines",
    ))
    try:
        # Resolve git-sync's published link once for this request.
        directory = directory.resolve(strict=True)
        if not directory.is_dir():
            raise OSError("Pipeline configuration path is not a directory")
        configs = []
        names = set()
        for path in sorted(directory.glob("*.yaml")):
            content = path.read_text(encoding="utf-8")
            config = validate_pipeline_config(yaml.safe_load(content))
            name = config["pipeline"]["name"]
            if name in names:
                raise ValueError("Duplicate pipeline name")
            names.add(name)
            configs.append((config, path.name, content))
        return sorted(configs, key=lambda item: item[0]["pipeline"]["name"])
    except (OSError, ValueError, yaml.YAMLError) as exc:
        raise PipelineCatalogError("Unable to read pipeline definitions") from exc


def list_pipelines() -> list[dict]:
    return [config for config, _, _ in _read_pipelines()]


def pipeline_source(pipeline_id: str) -> tuple[str, str] | None:
    for config, filename, content in _read_pipelines():
        if config["pipeline"]["name"] == pipeline_id:
            return filename, content
    return None
