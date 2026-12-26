def select_records(payload, records_path):
    """Select the root array or a single top-level field from an API response."""
    if records_path:
        key = records_path[0]
        if not isinstance(payload, dict):
            raise ValueError(f"Expected a JSON object when selecting {key!r}")
        if key not in payload:
            raise ValueError(f"Record field {key!r} is missing from the API response")
        payload = payload[key]

    if not isinstance(payload, list):
        raise ValueError("Selected API records must be a JSON array")
    return payload


def extract_orders(source_config):
    from airflow.providers.http.hooks.http import HttpHook

    hook = HttpHook(method="GET", http_conn_id=source_config["connection_id"])
    response = hook.run(endpoint=source_config["endpoint"], extra_options={"timeout": 10})
    return select_records(response.json(), source_config["records_path"])
