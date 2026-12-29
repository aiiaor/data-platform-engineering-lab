"""Build edit snapshots and render platform-managed dbt model headers."""
import hashlib
import json


def model_header(model: dict) -> str:
    settings = {
        "table": "materialized='table'",
        "view": "materialized='view'",
        "append": "materialized='incremental', incremental_strategy='append'",
        "upsert": "materialized='incremental', incremental_strategy='delete+insert', unique_key=" + repr(model.get("unique_key", [])),
    }
    return "{{ config(" + settings[model["write_mode"]] + ") }}\n\n"


def render_model(model: dict, sql: str) -> str:
    return model_header(model) + sql.rstrip() + "\n"


def model_query(model: dict, text: str) -> str:
    header = model_header(model)
    if not text.startswith(header):
        raise ValueError("This model is not in the platform-managed format; edit it in Git")
    return text[len(header):]


def snapshot_revision(yaml_text: str, model_text: str | None) -> str:
    encoded = json.dumps([yaml_text, model_text], ensure_ascii=False, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()
