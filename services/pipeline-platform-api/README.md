# Pipeline Platform API

This service validates pipeline definitions, previews YAML, and opens pull requests for review. It does not create DAGs, verify connections or dbt models, or authorize users.

## Run locally

From this directory, with `uv` installed:

```bash
uv sync --locked
PYTHONPATH="src:../../data-pipelines/dags" uv run --locked uvicorn pipeline_platform_api.main:app --reload --port 8002
```

The Python path includes the shared pipeline validator used by Airflow. Keep both project directories in place. Open `http://127.0.0.1:8002/docs` for the interactive API documentation.

## Try the API

In another terminal:

```bash
curl http://127.0.0.1:8002/health
```

To preview the current example, convert its YAML to JSON and post it:

```bash
cd services/pipeline-platform-api
uv run --locked python -c 'import json,yaml; print(json.dumps(yaml.safe_load(open("../../data-pipelines/dags/config/pipelines/orders_pipeline.yaml"))))' | \
  curl -sS -X POST http://127.0.0.1:8002/api/v1/pipelines/preview \
    -H 'Content-Type: application/json' --data-binary @-
```

Successful responses contain `valid: true` and a YAML string. Invalid pipeline definitions return HTTP 422 with a validation error. The endpoint doesn't write the result to disk or Git.

## Test

```bash
uv run --locked python -m pytest -v
```

The uv environment for this service is separate from the Airflow environment. When packaging this service, include `pipeline_lib/config.py` and its package initializer from `data-pipelines/dags` and set the Python import path accordingly.

## Submit a pipeline for review

Set `GITHUB_REPOSITORY` to `owner/repository`, `GITHUB_BASE_BRANCH` to the branch Airflow follows (defaults to `main`), and `GITHUB_TOKEN` to a GitHub App installation token with repository contents and pull request write permissions. Provide the token through a secret manager in deployed environments.

Send the same pipeline JSON used for preview to `POST /api/v1/pipelines`. The API creates a branch and opens a pull request. A successful response contains the pipeline ID, `awaiting_review` status, and pull request URL. Repeating an identical submission while its PR is open returns the existing PR. A different submission with the same ID or an ID already present on the base branch returns HTTP 409.

The API validates configuration syntax but does not yet check whether a connection or dbt model exists, or authorize users. The PR must be reviewed and merged before git-sync can deliver it to Airflow.
