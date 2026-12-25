import re
from pathlib import Path

import yaml

SUPPORTED_SOURCE_TYPES = {"api"}
SUPPORTED_DESTINATION_TYPES = {"postgres"}
SUPPORTED_DESTINATION_TABLES = {"raw_orders"}


def _non_empty_string(section: dict, key: str, section_name: str) -> str:
    value = section.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"'{section_name}.{key}' must be a non-empty string")
    return value


def load_pipeline_config(config_path: Path) -> dict:
    with config_path.open(encoding="utf-8") as config_file:
        config = yaml.safe_load(config_file)

    if not isinstance(config, dict):
        raise ValueError("Pipeline configuration must be a YAML mapping")

    pipeline = config.get("pipeline")
    if not isinstance(pipeline, dict):
        raise ValueError("'pipeline' must be a YAML mapping")
    name = pipeline.get("name")
    if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", name):
        raise ValueError("'pipeline.name' must contain only letters, numbers, underscores or hyphens")
    if "schedule" not in pipeline:
        raise ValueError("'pipeline.schedule' is required")
    if pipeline["schedule"] is not None:
        raise ValueError("Only schedule: null is supported for now")

    source = config.get("source")
    if not isinstance(source, dict):
        raise ValueError("'source' must be a YAML mapping")
    source_type = _non_empty_string(source, "type", "source")
    if source_type not in SUPPORTED_SOURCE_TYPES:
        raise ValueError(f"Unsupported source.type: {source_type!r}")
    _non_empty_string(source, "connection_id", "source")
    endpoint = _non_empty_string(source, "endpoint", "source")
    if not endpoint.startswith("/") or endpoint.startswith("//"):
        raise ValueError("'source.endpoint' must be a relative path starting with /")

    destination = config.get("destination")
    if not isinstance(destination, dict):
        raise ValueError("'destination' must be a YAML mapping")
    destination_type = _non_empty_string(destination, "type", "destination")
    if destination_type not in SUPPORTED_DESTINATION_TYPES:
        raise ValueError(f"Unsupported destination.type: {destination_type!r}")
    _non_empty_string(destination, "connection_id", "destination")
    table = _non_empty_string(destination, "table", "destination")
    if table not in SUPPORTED_DESTINATION_TABLES:
        raise ValueError(f"Unsupported destination.table: {table!r}")

    transformation = config.get("transformation")

    if not isinstance(transformation, dict):
        raise ValueError("'transformation' must be a YAML mapping")

    if not isinstance(transformation.get("enabled"), bool):
        raise ValueError("'transformation.enabled' must be true or false")

    if transformation["enabled"]:
        model = transformation.get("model")

        if not isinstance(model, str) or not re.fullmatch(
            r"[A-Za-z_][A-Za-z0-9_]*", model
        ):
            raise ValueError(
                "'transformation.model' must be a valid model name "
                "containing only letters, numbers, and underscores"
            )
    return config
