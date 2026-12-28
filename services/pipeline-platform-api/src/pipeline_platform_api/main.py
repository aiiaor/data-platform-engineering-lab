import re
from typing import Any

import yaml
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from pipeline_lib.config import validate_pipeline_config
from pipeline_platform_api.airflow import AirflowCatalogError, list_connections, list_transformation_dags
from pipeline_platform_api.dbt import DbtListingError, list_dbt_models
from pipeline_platform_api.github import GitHubClient, GitHubConfigurationError, GitHubError, PipelineConflict

app = FastAPI(title="Pipeline Platform API", version="0.1.0")


class PreviewResponse(BaseModel):
    valid: bool
    yaml: str


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/api/v1/dbt/models")
def get_dbt_models() -> dict[str, list[str]]:
    try:
        return {"models": list_dbt_models()}
    except DbtListingError as exc:
        raise HTTPException(status_code=503, detail="Unable to load dbt models") from exc


@app.get("/api/v1/sources")
def get_sources() -> dict[str, list[dict[str, str]]]:
    try:
        return {"sources": list_connections("http")}
    except AirflowCatalogError as exc:
        raise HTTPException(status_code=503, detail="Unable to load Airflow connections") from exc


@app.get("/api/v1/destinations")
def get_destinations() -> dict[str, list[dict[str, str]]]:
    try:
        return {"destinations": list_connections("postgres")}
    except AirflowCatalogError as exc:
        raise HTTPException(status_code=503, detail="Unable to load Airflow connections") from exc


@app.get("/api/v1/transformations")
def get_transformations() -> dict[str, list[dict[str, str]]]:
    try:
        return {"transformations": list_transformation_dags()}
    except AirflowCatalogError as exc:
        raise HTTPException(status_code=503, detail="Unable to load transformation DAGs") from exc


@app.post("/api/v1/pipelines/preview", response_model=PreviewResponse)
def preview_pipeline(config: dict[str, Any]) -> PreviewResponse:
    try:
        validated = validate_pipeline_config(config)
    except ValueError as exc:
        message = str(exc)
        match = re.match(r"^'([a-z_]+(?:\.[a-z_]+)?)'", message)
        if match is None:
            match = re.match(r"^Unsupported ([a-z_]+\.[a-z_]+):", message)
        raise HTTPException(
            status_code=422,
            detail=[{"field": match.group(1) if match else "$", "message": message}],
        ) from exc

    return PreviewResponse(
        valid=True,
        yaml=yaml.safe_dump(validated, sort_keys=False, allow_unicode=True),
    )


@app.post("/api/v1/pipelines", status_code=201)
def create_pipeline(config: dict[str, Any]) -> dict[str, Any]:
    preview = preview_pipeline(config)
    source_id = config["source"]["connection_id"]
    if source_id not in {item["connection_id"] for item in get_sources()["sources"]}:
        raise HTTPException(
            status_code=422,
            detail=[{"field": "source.connection_id", "message": f"API source connection '{source_id}' was not found"}],
        )
    destination_id = config["destination"]["connection_id"]
    if destination_id not in {item["connection_id"] for item in get_destinations()["destinations"]}:
        raise HTTPException(
            status_code=422,
            detail=[{"field": "destination.connection_id", "message": f"PostgreSQL destination connection '{destination_id}' was not found"}],
        )
    transformation = config["transformation"]
    if transformation["enabled"]:
        dag_id = transformation["dag_id"]
        if dag_id not in {item["dag_id"] for item in get_transformations()["transformations"]}:
            raise HTTPException(
                status_code=422,
                detail=[{"field": "transformation.dag_id", "message": f"Transformation DAG '{dag_id}' was not found"}],
            )
    try:
        return GitHubClient().submit(config["pipeline"]["name"], preview.yaml)
    except GitHubConfigurationError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except PipelineConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except GitHubError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
