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

    if not isinstance(source.get('type'), dict):
        raise ValueError("'source.type' must be a YAML mapping")

    if not isinstance(source.get('connection_id'), dict):
        raise ValueError("'source.connection_id' must be a YAML mapping")


    # destination
    destination = config.get("destination")
    if not isinstance(destination, dict):
        raise ValueError("'destination' must be a YAML mapping")

    if not isinstance(destination.get('type'), dict):
            raise ValueError("'destination.type' must be a YAML mapping")
    
    if not isinstance(destination.get('connection_id'), dict):
        raise ValueError("'destination.connection_id' must be a YAML mapping")

    if not isinstance(destination.get('table'), dict):
            raise ValueError("'destination.table' must be a YAML mapping")

    return config

