import re
from pathlib import Path

import yaml

SUPPORTED_SOURCE_TYPES = {"api"}
SUPPORTED_DESTINATION_TYPES = {"postgres"}


def _non_empty_string(section: dict, key: str, section_name: str) -> str:
    value = section.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"'{section_name}.{key}' must be a non-empty string")
    return value


def _reject_unknown(section: dict, allowed: set[str], field: str) -> None:
    unknown = set(section) - allowed
    if unknown:
        names = sorted(str(key) for key in unknown)
        raise ValueError(f"'{field}' contains unsupported fields: {names}")


def load_pipeline_config(config_path: Path) -> dict:
    with config_path.open(encoding="utf-8") as config_file:
        config = yaml.safe_load(config_file)
    return validate_pipeline_config(config)


def validate_pipeline_config(config: object) -> dict:
    """Validate a parsed pipeline definition for both Airflow and the API."""
    if not isinstance(config, dict):
        raise ValueError("Pipeline configuration must be a YAML mapping")

    if isinstance(config.get("pipeline"), dict) and config["pipeline"].get("type") == "dbt":
        return validate_dbt_pipeline_config(config)

    _reject_unknown(config, {"pipeline", "source", "destination", "transformation"}, "config")
    pipeline = config.get("pipeline")
    if not isinstance(pipeline, dict):
        raise ValueError("'pipeline' must be a YAML mapping")
    _reject_unknown(pipeline, {"name", "schedule"}, "pipeline")
    name = pipeline.get("name")
    if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", name):
        raise ValueError("'pipeline.name' must contain only letters, numbers, underscores or hyphens")
    if len(name) > 250:
        raise ValueError("'pipeline.name' must be 250 characters or fewer")
    if "schedule" not in pipeline:
        raise ValueError("'pipeline.schedule' is required")
    if pipeline["schedule"] is not None:
        raise ValueError("Only schedule: null is supported for now")

    source = config.get("source")
    if not isinstance(source, dict):
        raise ValueError("'source' must be a YAML mapping")
    _reject_unknown(source, {"type", "connection_id", "endpoint", "records_path"}, "source")
    source_type = _non_empty_string(source, "type", "source")
    if source_type not in SUPPORTED_SOURCE_TYPES:
        raise ValueError(f"Unsupported source.type: {source_type!r}")
    _non_empty_string(source, "connection_id", "source")
    endpoint = _non_empty_string(source, "endpoint", "source")
    if not endpoint.startswith("/") or endpoint.startswith("//"):
        raise ValueError("'source.endpoint' must be a relative path starting with /")

    records_path = source.get("records_path")
    if not isinstance(records_path, list) or len(records_path) > 1:
        raise ValueError("'source.records_path' must be a list containing at most one key")
    if records_path and (not isinstance(records_path[0], str) or not records_path[0].strip()):
        raise ValueError("'source.records_path' must contain a non-empty string")

    destination = config.get("destination")
    if not isinstance(destination, dict):
        raise ValueError("'destination' must be a YAML mapping")
    _reject_unknown(destination, {"type", "connection_id", "table", "columns", "write_mode", "unique_key", "updated_at_column"}, "destination")
    destination_type = _non_empty_string(destination, "type", "destination")
    if destination_type not in SUPPORTED_DESTINATION_TYPES:
        raise ValueError(f"Unsupported destination.type: {destination_type!r}")
    _non_empty_string(destination, "connection_id", "destination")
    table = _non_empty_string(destination, "table", "destination")
    if not re.fullmatch(r"[a-z_][a-z0-9_]*", table):
        raise ValueError("'destination.table' must be a lowercase SQL identifier")

    columns = destination.get("columns")
    if not isinstance(columns, list) or not columns:
        raise ValueError("'destination.columns' must be a non-empty list")
    column_names = []
    for column in columns:
        if not isinstance(column, dict):
            raise ValueError("Each destination column must be a mapping")
        unknown = set(column) - {"name", "source_field"}
        if unknown:
            raise ValueError(f"Unknown column fields: {sorted(str(key) for key in unknown)}")
        name = _non_empty_string(column, "name", "column")
        if not re.fullmatch(r"[a-z_][a-z0-9_]*", name):
            raise ValueError("Destination column names must be lowercase SQL identifiers")
        if name in column_names:
            raise ValueError(f"Duplicate destination column: {name!r}")
        column_names.append(name)
        _non_empty_string(column, "source_field", "column")

    write_mode = destination.get("write_mode")
    if write_mode not in ("append", "upsert"):
        raise ValueError("'destination.write_mode' must be append or upsert")
    if write_mode == "upsert":
        unique_key = destination.get("unique_key")
        if (not isinstance(unique_key, list) or not unique_key
                or not all(isinstance(key, str) and key in column_names for key in unique_key)
                or len(set(unique_key)) != len(unique_key)):
            raise ValueError("'destination.unique_key' must list unique mapped destination columns")
    elif "unique_key" in destination:
        raise ValueError("'destination.unique_key' is only used for upsert")
    updated_at = destination.get("updated_at_column")
    if updated_at is not None and (
        write_mode != "upsert" or not isinstance(updated_at, str)
        or not re.fullmatch(r"[a-z_][a-z0-9_]*", updated_at)
        or updated_at in column_names
    ):
        raise ValueError("'destination.updated_at_column' must be an unmapped SQL identifier for upsert")
    if "conflict_keys" in destination:
        raise ValueError("Use 'destination.unique_key' instead of 'conflict_keys'")

    transformation = config.get("transformation")

    if not isinstance(transformation, dict):
        raise ValueError("'transformation' must be a YAML mapping")

    _reject_unknown(transformation, {"enabled", "dag_id"}, "transformation")

    if not isinstance(transformation.get("enabled"), bool):
        raise ValueError("'transformation.enabled' must be true or false")

    if transformation["enabled"]:
        dag_id = transformation.get("dag_id")
        if not isinstance(dag_id, str) or len(dag_id) > 250 or not re.fullmatch(r"[A-Za-z0-9_.-]+", dag_id):
            raise ValueError("'transformation.dag_id' must be a valid Airflow DAG ID")
        if dag_id == pipeline["name"]:
            raise ValueError("'transformation.dag_id' cannot be the pipeline's own DAG ID")
    return config


def validate_dbt_pipeline_config(config: object) -> dict:
    if not isinstance(config, dict):
        raise ValueError("Pipeline configuration must be a YAML mapping")
    _reject_unknown(config, {"pipeline", "destination", "model"}, "config")
    pipeline = config.get("pipeline")
    if not isinstance(pipeline, dict):
        raise ValueError("'pipeline' must be a YAML mapping")
    _reject_unknown(pipeline, {"name", "type", "schedule", "description"}, "pipeline")
    name = _non_empty_string(pipeline, "name", "pipeline")
    if len(name) > 250 or not re.fullmatch(r"[A-Za-z0-9_-]+", name):
        raise ValueError("'pipeline.name' must be a valid Airflow DAG ID")
    if pipeline.get("type") != "dbt" or "schedule" not in pipeline or pipeline["schedule"] is not None:
        raise ValueError("'pipeline' must have type dbt and schedule: null")
    if "description" in pipeline and (not isinstance(pipeline["description"], str) or len(pipeline["description"]) > 500):
        raise ValueError("'pipeline.description' must be a string of at most 500 characters")
    destination = config.get("destination")
    if not isinstance(destination, dict):
        raise ValueError("'destination' must be a YAML mapping")
    _reject_unknown(destination, {"type", "connection_id"}, "destination")
    if destination.get("type") != "postgres":
        raise ValueError("'destination.type' must be postgres")
    _non_empty_string(destination, "connection_id", "destination")
    model = config.get("model")
    if not isinstance(model, dict):
        raise ValueError("'model' must be a YAML mapping")
    _reject_unknown(model, {"name", "write_mode", "unique_key"}, "model")
    model_name = _non_empty_string(model, "name", "model")
    if len(model_name) > 63 or not re.fullmatch(r"[a-z_][a-z0-9_]*", model_name):
        raise ValueError("'model.name' must be a lowercase SQL identifier of at most 63 characters")
    mode = model.get("write_mode")
    if not isinstance(mode, str) or mode not in {"table", "view", "append", "upsert"}:
        raise ValueError("'model.write_mode' must be table, view, append, or upsert")
    keys = model.get("unique_key")
    if mode == "upsert":
        if not isinstance(keys, list) or not keys or any(not isinstance(k, str) or len(k) > 63 or not re.fullmatch(r"[a-z_][a-z0-9_]*", k) for k in keys) or len(set(keys)) != len(keys):
            raise ValueError("'model.unique_key' must contain distinct lowercase output column names")
    elif keys is not None:
        raise ValueError("'model.unique_key' is only used for upsert")
    return config
