# Pipeline Platform API

This service validates pipeline definitions, previews YAML, lists available dbt models and Airflow connections, and opens pull requests for review. It does not create DAGs or authorize platform users.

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

Before opening a PR, submission checks that the source ID is an Airflow HTTP connection and the destination ID is an Airflow PostgreSQL connection. When transformation is enabled, it also verifies that the selected DAG is in Airflow's transformation catalog. Missing IDs return 422; an unavailable catalog returns 503. The preview endpoint checks configuration syntax only. The PR must be reviewed and merged before git-sync can deliver it to Airflow.

## Select a transformation DAG

`GET /api/v1/transformations` lists active Airflow DAGs tagged `transformation`. The Airflow API account needs permission to read DAGs. Tag each eligible transformation DAG with `tags=["transformation"]` and allow Airflow to parse it before selecting it. The API does not change the DAG's paused state or guarantee execution.

For an enabled transformation, set `transformation: {enabled: true, dag_id: daily_order_summary_dbt}`. The ingestion DAG triggers that DAG after loading data, without passing a dbt model. Each transformation DAG controls its own work. Existing pipeline YAML using `transformation.model` must be migrated to `transformation.dag_id` with the same deployment of the factory and validator.

## List Airflow connections

`GET /api/v1/sources` lists Airflow `http` connections as `api` sources; `GET /api/v1/destinations` lists `postgres` connections as PostgreSQL destinations. Each item contains only `connection_id` and `type`. The API does not return hostnames, usernames, passwords, or connection extras. It reads every page of the Airflow connection catalog and returns 503 if the catalog is unavailable, rather than an incomplete list.

The platform API needs `AIRFLOW_API_URL`, `AIRFLOW_API_USERNAME`, and `AIRFLOW_API_PASSWORD`. The Kubernetes deployment references the `username` and `password` keys in the optional `airflow-platform-api-credentials` Secret in the `platform-api` namespace. Create this Secret separately with an Airflow account permitted to read connections, then restart the API Pod so it reads the values. Keep actual credentials out of Git. This implementation uses the username/password `/auth/token` flow; it requires an Airflow auth manager that supports this flow.

Airflow's catalog covers connections stored in its metadata database. Connections supplied only through environment variables or a secrets backend may not be listed. Listing a connection does not verify that it is reachable or appropriate for a given user. The platform currently has no user authorization, so do not expose these endpoints beyond trusted lab users.
