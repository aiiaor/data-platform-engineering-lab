import re
import copy
from pathlib import Path
from typing import Any

import yaml
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, StrictBool

from pipeline_lib.config import validate_pipeline_config, validate_dbt_pipeline_config
from pipeline_platform_api.airflow import AirflowCatalogError, AirflowControlConflict, AirflowRunNotFound, get_pipeline_activity, list_connections, list_transformation_dags, set_pipeline_paused, stop_pipeline_run, trigger_pipeline
from pipeline_platform_api.editing import model_query, render_model, snapshot_revision
from pipeline_platform_api.dbt import DBT_PROJECT, DbtListingError, list_dbt_models
from pipeline_platform_api.github import GitHubClient, GitHubConfigurationError, GitHubError, PipelineConflict
from pipeline_platform_api.pipelines import PipelineCatalogError, list_pipelines, pipeline_source

app = FastAPI(title="Soft serve API", version="0.1.0")


class PreviewResponse(BaseModel):
    valid: bool
    yaml: str


class PauseRequest(BaseModel):
    is_paused: StrictBool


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


def _transformation_or_404(dag_id: str) -> None:
    if dag_id not in {dag["dag_id"] for dag in get_transformations()["transformations"]}:
        raise HTTPException(status_code=404, detail="Transformation DAG not found")


@app.get("/api/v1/transformations/{dag_id}/activity")
def transformation_activity(dag_id: str) -> dict:
    _transformation_or_404(dag_id)
    try:
        return get_pipeline_activity(dag_id)
    except AirflowCatalogError as exc:
        raise HTTPException(status_code=503, detail="Unable to load transformation activity") from exc


@app.post("/api/v1/transformations/{dag_id}/runs", status_code=202)
def run_transformation(dag_id: str) -> dict:
    _transformation_or_404(dag_id)
    try:
        return trigger_pipeline(dag_id)
    except AirflowControlConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except AirflowCatalogError as exc:
        raise HTTPException(status_code=503, detail="Could not confirm whether the run started. Check run history before trying again.") from exc


@app.patch("/api/v1/transformations/{dag_id}/pause")
def pause_transformation(dag_id: str, request: PauseRequest) -> dict:
    _transformation_or_404(dag_id)
    try:
        return set_pipeline_paused(dag_id, request.is_paused)
    except AirflowControlConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except AirflowCatalogError as exc:
        raise HTTPException(status_code=503, detail="Could not confirm the pipeline status. Refresh before trying again.") from exc


@app.get("/api/v1/pipelines")
def get_pipelines() -> dict[str, list[dict]]:
    try:
        return {"pipelines": list_pipelines()}
    except PipelineCatalogError as exc:
        raise HTTPException(status_code=503, detail="Unable to load pipeline definitions") from exc


@app.get("/api/v1/pipelines/{pipeline_id}/activity")
def pipeline_activity(pipeline_id: str) -> dict:
    if pipeline_id not in {config["pipeline"]["name"] for config in get_pipelines()["pipelines"]}:
        raise HTTPException(status_code=404, detail="Pipeline not found")
    try:
        return get_pipeline_activity(pipeline_id)
    except AirflowCatalogError as exc:
        raise HTTPException(status_code=503, detail="Unable to load pipeline activity") from exc


def _pipeline_source_or_404(pipeline_id: str) -> tuple[str, str]:
    try:
        source = pipeline_source(pipeline_id)
    except PipelineCatalogError as exc:
        raise HTTPException(status_code=503, detail="Unable to load pipeline definitions") from exc
    if source is None:
        raise HTTPException(status_code=404, detail="Pipeline not found")
    return source


@app.post("/api/v1/pipelines/{pipeline_id}/runs", status_code=202)
def run_pipeline(pipeline_id: str) -> dict:
    _pipeline_source_or_404(pipeline_id)
    try:
        return trigger_pipeline(pipeline_id)
    except AirflowControlConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except AirflowCatalogError as exc:
        raise HTTPException(status_code=503, detail="Could not confirm whether the run started. Check run history before trying again.") from exc


@app.patch("/api/v1/pipelines/{pipeline_id}/pause")
def pause_pipeline(pipeline_id: str, request: PauseRequest) -> dict:
    _pipeline_source_or_404(pipeline_id)
    try:
        return set_pipeline_paused(pipeline_id, request.is_paused)
    except AirflowControlConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except AirflowCatalogError as exc:
        raise HTTPException(status_code=503, detail="Could not confirm the pipeline status. Refresh before trying again.") from exc


@app.post("/api/v1/pipelines/{pipeline_id}/runs/{run_id}/stop", status_code=202)
def stop_run(pipeline_id: str, run_id: str) -> dict:
    _pipeline_source_or_404(pipeline_id)
    if not run_id or len(run_id) > 250:
        raise HTTPException(status_code=422, detail="Invalid run ID")
    try:
        return stop_pipeline_run(pipeline_id, run_id)
    except AirflowRunNotFound as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except AirflowControlConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except AirflowCatalogError as exc:
        raise HTTPException(status_code=503, detail="Could not confirm whether the stop was applied. Refresh run history before trying again.") from exc


@app.post("/api/v1/pipelines/{pipeline_id}/deletion-requests", status_code=202)
def request_pipeline_deletion(pipeline_id: str) -> dict:
    filename, content = _pipeline_source_or_404(pipeline_id)
    definition = yaml.safe_load(content)
    try:
        if isinstance(definition, dict) and isinstance(definition.get("pipeline"), dict) and definition["pipeline"].get("type") == "dbt":
            model_name = definition["model"]["name"]
            try:
                model_sql = (Path(DBT_PROJECT) / "models" / "platform" / f"{model_name}.sql").read_text(encoding="utf-8")
            except OSError as exc:
                raise HTTPException(status_code=503, detail="Unable to read the synced dbt model") from exc
            return GitHubClient().submit_transformation_deletion(pipeline_id, filename, content, model_name, model_sql)
        return GitHubClient().submit_deletion(pipeline_id, filename, content)
    except GitHubConfigurationError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except PipelineConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except GitHubError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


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


@app.post("/api/v1/transformation-pipelines", status_code=201)
def create_transformation_pipeline(payload: dict[str, Any]) -> dict[str, Any]:
    if set(payload) != {"pipeline", "destination", "model", "sql"}:
        raise HTTPException(status_code=422, detail="Expected pipeline, destination, model and sql")
    sql = payload["sql"]
    if not isinstance(sql, str) or not sql.strip() or len(sql) > 100_000:
        raise HTTPException(status_code=422, detail="SQL must be a non-empty string of at most 100,000 characters")
    config = {key: payload[key] for key in ("pipeline", "destination", "model")}
    try:
        validate_dbt_pipeline_config(config)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    if config["pipeline"]["name"] in {item["pipeline"]["name"] for item in get_pipelines()["pipelines"]}:
        raise HTTPException(status_code=409, detail="A pipeline with this name already exists")
    destination_id = config["destination"]["connection_id"]
    if destination_id not in {item["connection_id"] for item in get_destinations()["destinations"]}:
        raise HTTPException(status_code=422, detail="PostgreSQL destination connection was not found")
    model = config["model"]
    model_sql = render_model(model, sql)
    yaml_text = yaml.safe_dump(config, sort_keys=False, allow_unicode=True)
    try:
        return GitHubClient().submit_transformation(config["pipeline"]["name"], yaml_text, model["name"], model_sql)
    except GitHubConfigurationError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except PipelineConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except GitHubError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc


def _edit_snapshot(pipeline_id: str) -> tuple[str, str, dict, str | None]:
    filename, yaml_text = _pipeline_source_or_404(pipeline_id)
    try:
        config = validate_pipeline_config(yaml.safe_load(yaml_text))
        model_text = None
        if config["pipeline"].get("type") == "dbt":
            model_path = Path(DBT_PROJECT) / "models" / "platform" / f"{config['model']['name']}.sql"
            model_text = model_path.read_text(encoding="utf-8")
        return filename, yaml_text, config, model_text
    except (OSError, ValueError, yaml.YAMLError) as exc:
        raise HTTPException(status_code=503, detail="Unable to read the synced pipeline files") from exc


@app.get("/api/v1/pipelines/{pipeline_id}/edit")
def get_pipeline_edit(pipeline_id: str) -> dict:
    _, yaml_text, config, model_text = _edit_snapshot(pipeline_id)
    try:
        sql = model_query(config["model"], model_text) if model_text is not None else None
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    return {"config": config, "sql": sql, "revision": snapshot_revision(yaml_text, model_text)}


@app.post("/api/v1/pipelines/{pipeline_id}/edit-requests", status_code=202)
def request_pipeline_edit(pipeline_id: str, payload: dict[str, Any]) -> dict:
    filename, original_yaml, current, original_model = _edit_snapshot(pipeline_id)
    if payload.get("revision") != snapshot_revision(original_yaml, original_model):
        raise HTTPException(status_code=409, detail="The pipeline changed; reload before submitting")
    updated = copy.deepcopy(current)
    model_sql = None
    if current["pipeline"].get("type") == "dbt":
        allowed = {"revision", "description", "write_mode", "unique_key", "sql"}
        if set(payload) - allowed or not {"revision", "description", "write_mode", "sql"}.issubset(payload):
            raise HTTPException(status_code=422, detail="Only description, write mode, unique keys and SQL can be edited")
        sql = payload["sql"]
        if not isinstance(sql, str) or not sql.strip() or len(sql) > 100_000:
            raise HTTPException(status_code=422, detail="SQL must be a non-empty string of at most 100,000 characters")
        try:
            old_query = model_query(current["model"], original_model)
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        if payload["description"] != "" or "description" in current["pipeline"]:
            updated["pipeline"]["description"] = payload["description"]
        updated["model"]["write_mode"] = payload["write_mode"]
        updated["model"].pop("unique_key", None)
        if "unique_key" in payload:
            updated["model"]["unique_key"] = payload["unique_key"]
        try:
            validate_dbt_pipeline_config(updated)
        except (ValueError, TypeError) as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        model_sql = original_model if updated["model"] == current["model"] and sql == old_query else render_model(updated["model"], sql)
    else:
        if set(payload) != {"revision", "source", "transformation"}:
            raise HTTPException(status_code=422, detail="Only source and transformation can be edited")
        updated["source"] = payload["source"]
        updated["transformation"] = payload["transformation"]
        try:
            validate_pipeline_config(updated)
        except (ValueError, TypeError) as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc
        if updated["source"]["connection_id"] not in {x["connection_id"] for x in get_sources()["sources"]}:
            raise HTTPException(status_code=422, detail="API source connection was not found")
        if updated["transformation"]["enabled"] and updated["transformation"]["dag_id"] not in {x["dag_id"] for x in get_transformations()["transformations"]}:
            raise HTTPException(status_code=422, detail="Transformation DAG was not found")
    updated_yaml = original_yaml if updated == current else yaml.safe_dump(updated, sort_keys=False, allow_unicode=True)
    if updated_yaml == original_yaml and model_sql == original_model:
        raise HTTPException(status_code=422, detail="No changes to submit")
    files = {f"data-pipelines/dags/config/pipelines/{filename}": (original_yaml, updated_yaml)}
    if original_model is not None:
        files[f"data-pipelines/dbt/order_analytics/models/platform/{current['model']['name']}.sql"] = (original_model, model_sql)
    try:
        return GitHubClient().submit_edit(pipeline_id, files)
    except GitHubConfigurationError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except PipelineConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except GitHubError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
