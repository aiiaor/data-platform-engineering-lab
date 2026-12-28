import re
from typing import Any

import yaml
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from pipeline_lib.config import validate_pipeline_config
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
    transformation = config["transformation"]
    if transformation["enabled"]:
        model = transformation["model"]
        if model not in get_dbt_models()["models"]:
            raise HTTPException(
                status_code=422,
                detail=[{"field": "transformation.model", "message": f"dbt model '{model}' was not found"}],
            )
    try:
        return GitHubClient().submit(config["pipeline"]["name"], preview.yaml)
    except GitHubConfigurationError as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    except PipelineConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except GitHubError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
