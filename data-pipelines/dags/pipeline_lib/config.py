import re
from pathlib import Path

import yaml


def load_pipeline_config(config_path: Path) -> dict:
    with config_path.open(encoding="utf-8") as config_file:
        config = yaml.safe_load(config_file)

    if not isinstance(config, dict):
        raise ValueError("Pipeline configuration must be a YAML mapping")
    
    # pipeline metadata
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

    # source detail
    source = config.get("source")
    if not isinstance(source, dict):
        raise ValueError("'source' must be a YAML mapping")

    if source.get("type") != "orders_api":
        raise ValueError("Only source.type: orders_api is supported")

    if source.get("connection_id") != "orders_api":
        raise ValueError("Only source.connection_id: orders_api is supported")

    if source.get("endpoint") != "/orders":
        raise ValueError("Only source.endpoint: /orders is supported")

    # destination detail
    destination = config.get("destination")
    if not isinstance(destination, dict):
        raise ValueError("'destination' must be a YAML mapping")

    if destination.get("type") != "postgres":
        raise ValueError("Only destination.type: postgres is supported")

    if destination.get("connection_id") != "postgres":
        raise ValueError("Only destination.connection_id: postgres is supported")

    if destination.get("table") != "raw_orders":
        raise ValueError("Only destination.table: raw_orders is supported")

    return config

