"""Read supported connection identifiers from Airflow's public API."""

import json
import os
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen


class AirflowCatalogError(Exception):
    """Airflow's connection catalog is unavailable or not configured."""


def _request_json(request: Request) -> dict:
    try:
        with urlopen(request, timeout=10) as response:
            result = json.load(response)
    except (OSError, URLError, ValueError) as exc:
        raise AirflowCatalogError("Unable to access Airflow") from exc
    if not isinstance(result, dict):
        raise AirflowCatalogError("Invalid response from Airflow")
    return result


def _authenticate() -> tuple[str, str]:
    url = os.getenv("AIRFLOW_API_URL", "").rstrip("/")
    username = os.getenv("AIRFLOW_API_USERNAME", "")
    password = os.getenv("AIRFLOW_API_PASSWORD", "")
    if not all((url, username, password)):
        raise AirflowCatalogError("Airflow API is not configured")

    auth_request = Request(
        f"{url}/auth/token",
        data=json.dumps({"username": username, "password": password}).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    token = _request_json(auth_request).get("access_token")
    if not isinstance(token, str) or not token:
        raise AirflowCatalogError("Invalid authentication response from Airflow")
    return url, token


def list_connections(connection_type: str) -> list[dict[str, str]]:
    url, token = _authenticate()

    offset = 0
    results = []
    while True:
        query = urlencode({"limit": 100, "offset": offset})
        request = Request(
            f"{url}/api/v2/connections?{query}",
            headers={"Authorization": f"Bearer {token}"},
        )
        page = _request_json(request)
        connections = page.get("connections")
        total = page.get("total_entries")
        if not isinstance(connections, list) or type(total) is not int or total < 0:
            raise AirflowCatalogError("Invalid connection response from Airflow")
        for item in connections:
            if not isinstance(item, dict) or not isinstance(item.get("connection_id"), str) or not isinstance(item.get("conn_type"), str):
                raise AirflowCatalogError("Invalid connection response from Airflow")
            if item["conn_type"] == connection_type:
                results.append({"connection_id": item["connection_id"], "type": "api" if connection_type == "http" else "postgres"})
        offset += len(connections)
        if offset >= total:
            break
        if not connections:
            raise AirflowCatalogError("Incomplete connection response from Airflow")

    return sorted(results, key=lambda item: item["connection_id"])


def list_transformation_dags() -> list[dict[str, str]]:
    """Return active DAGs explicitly tagged for use as transformations."""
    url, token = _authenticate()
    offset = 0
    results = []
    while True:
        query = urlencode({"limit": 100, "offset": offset})
        request = Request(
            f"{url}/api/v2/dags?{query}",
            headers={"Authorization": f"Bearer {token}"},
        )
        page = _request_json(request)
        dags = page.get("dags")
        total = page.get("total_entries")
        if not isinstance(dags, list) or type(total) is not int or total < 0:
            raise AirflowCatalogError("Invalid DAG response from Airflow")
        for dag in dags:
            if not isinstance(dag, dict) or not isinstance(dag.get("dag_id"), str) or not isinstance(dag.get("tags"), list):
                raise AirflowCatalogError("Invalid DAG response from Airflow")
            if any(isinstance(tag, dict) and tag.get("name") == "transformation" for tag in dag["tags"]):
                results.append({"dag_id": dag["dag_id"]})
        offset += len(dags)
        if offset >= total:
            break
        if not dags:
            raise AirflowCatalogError("Incomplete DAG response from Airflow")
    return sorted(results, key=lambda item: item["dag_id"])
