"""Read supported connection identifiers from Airflow's public API."""

import json
import os
from urllib.error import URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen


class AirflowCatalogError(Exception):
    """Airflow's connection catalog is unavailable or not configured."""


class AirflowControlConflict(Exception):
    """The requested action is not valid for the current Airflow state."""


class AirflowRunNotFound(Exception):
    """The requested DAG run could not be found in Airflow."""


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


def get_pipeline_activity(dag_id: str) -> dict:
    """Return the DAG's paused state and a limited, sanitized run history."""
    url, token = _authenticate()
    dag_path = f"{url}/api/v2/dags/{quote(dag_id, safe='')}"
    headers = {"Authorization": f"Bearer {token}"}
    dag = _request_json(Request(dag_path, headers=headers))
    query = urlencode({"limit": 20, "order_by": "-start_date"})
    page = _request_json(Request(f"{dag_path}/dagRuns?{query}", headers=headers))
    if not isinstance(dag.get("is_paused"), bool) or not isinstance(page.get("dag_runs"), list):
        raise AirflowCatalogError("Invalid pipeline activity response from Airflow")
    runs = []
    for run in page["dag_runs"]:
        if not isinstance(run, dict) or not isinstance(run.get("dag_run_id"), str):
            raise AirflowCatalogError("Invalid pipeline activity response from Airflow")
        runs.append({key: run.get(key) for key in ("dag_run_id", "run_type", "start_date", "end_date", "state")})
    return {"is_paused": dag["is_paused"], "runs": runs}


def _control_request(url: str, token: str, method: str, path: str, payload: dict | None = None) -> dict:
    request = Request(
        url + path,
        data=json.dumps(payload).encode() if payload is not None else None,
        method=method,
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
    )
    try:
        return _request_json(request)
    except AirflowCatalogError as exc:
        if getattr(exc.__cause__, "code", None) == 409:
            raise AirflowControlConflict("The Airflow state changed; refresh and try again") from exc
        raise


def trigger_pipeline(dag_id: str) -> dict:
    url, token = _authenticate()
    path = f"/api/v2/dags/{quote(dag_id, safe='')}"
    dag = _control_request(url, token, "GET", path)
    if dag.get("is_paused") is True:
        raise AirflowControlConflict("Resume the pipeline before starting a run")
    if dag.get("is_paused") is not False:
        raise AirflowCatalogError("Invalid DAG response from Airflow")
    run = _control_request(url, token, "POST", f"{path}/dagRuns", {"logical_date": None, "conf": {}})
    if not isinstance(run.get("dag_run_id"), str):
        raise AirflowCatalogError("Invalid DAG run response from Airflow")
    return {"dag_run_id": run["dag_run_id"], "state": run.get("state")}


def set_pipeline_paused(dag_id: str, is_paused: bool) -> dict:
    url, token = _authenticate()
    path = f"/api/v2/dags/{quote(dag_id, safe='')}"
    dag = _control_request(url, token, "PATCH", path, {"is_paused": is_paused})
    if dag.get("is_paused") is not is_paused:
        raise AirflowCatalogError("Invalid DAG response from Airflow")
    return {"is_paused": dag["is_paused"]}


def stop_pipeline_run(dag_id: str, run_id: str) -> dict:
    url, token = _authenticate()
    path = f"/api/v2/dags/{quote(dag_id, safe='')}/dagRuns/{quote(run_id, safe='')}"
    try:
        run = _control_request(url, token, "GET", path)
        if run.get("state") not in {"queued", "running"}:
            raise AirflowControlConflict("Only queued or running executions can be stopped")
        result = _control_request(url, token, "PATCH", path, {"state": "failed"})
    except AirflowCatalogError as exc:
        if getattr(exc.__cause__, "code", None) == 404:
            raise AirflowRunNotFound("Pipeline run not found in Airflow") from exc
        raise
    if not isinstance(result.get("dag_run_id"), str):
        raise AirflowCatalogError("Invalid DAG run response from Airflow")
    return {"dag_run_id": result["dag_run_id"], "state": result.get("state")}
