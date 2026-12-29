# Soft serve API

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

The lab Deployment sets the repository and branch and optionally reads `GITHUB_TOKEN` from the `token` key of the `github-platform-api-credentials` Secret in the `platform-api` namespace. GitHub App installation tokens expire and must be refreshed; the deployment does not generate or refresh them. Restart the API Pod after updating the Secret.

Send the same pipeline JSON used for preview to `POST /api/v1/pipelines`. The API creates a branch and opens a pull request. A successful response contains the pipeline ID, `awaiting_review` status, and pull request URL. Repeating an identical submission while its PR is open returns the existing PR. A different submission with the same ID or an ID already present on the base branch returns HTTP 409.

Before opening a PR, submission checks that the source ID is an Airflow HTTP connection and the destination ID is an Airflow PostgreSQL connection. When transformation is enabled, it also verifies that the selected DAG is in Airflow's transformation catalog. Missing IDs return 422; an unavailable catalog returns 503. The preview endpoint checks configuration syntax only. The PR must be reviewed and merged before git-sync can deliver it to Airflow.

## Select a transformation DAG

`GET /api/v1/transformations` lists active Airflow DAGs tagged `transformation`. The Airflow API account needs permission to read DAGs. Tag each eligible transformation DAG with `tags=["transformation"]` and allow Airflow to parse it before selecting it. The API does not change the DAG's paused state or guarantee execution.

For an enabled transformation, set `transformation: {enabled: true, dag_id: daily_order_summary_dbt}`. The ingestion DAG triggers that DAG after loading data, without passing a dbt model. Each transformation DAG controls its own work. Existing pipeline YAML using `transformation.model` must be migrated to `transformation.dag_id` with the same deployment of the factory and validator.

## List Airflow connections

`GET /api/v1/sources` lists Airflow `http` connections as `api` sources; `GET /api/v1/destinations` lists `postgres` connections as PostgreSQL destinations. Each item contains only `connection_id` and `type`. The API does not return hostnames, usernames, passwords, or connection extras. It reads every page of the Airflow connection catalog and returns 503 if the catalog is unavailable, rather than an incomplete list.

The platform API needs `AIRFLOW_API_URL`, `AIRFLOW_API_USERNAME`, and `AIRFLOW_API_PASSWORD`. The Kubernetes deployment references the `username` and `password` keys in the optional `airflow-platform-api-credentials` Secret in the `platform-api` namespace. Create this Secret separately with an Airflow account permitted to read connections, then restart the API Pod so it reads the values. Keep actual credentials out of Git. This implementation uses the username/password `/auth/token` flow; it requires an Airflow auth manager that supports this flow.

Airflow's catalog covers connections stored in its metadata database. Connections supplied only through environment variables or a secrets backend may not be listed. Listing a connection does not verify that it is reachable or appropriate for a given user. The platform currently has no user authorization, so do not expose these endpoints beyond trusted lab users.

## List pipeline definitions

`GET /api/v1/pipelines` returns validated pipeline definitions from the git-synced `data-pipelines/dags/config/pipelines` directory. It returns 503 if the directory cannot be read or contains invalid definitions, rather than an incomplete list. For local development, set `PIPELINE_CONFIG_DIR` to that directory's absolute path. `GET /api/v1/pipelines/{pipeline_id}/activity` reads the paused state and up to 20 recent runs from Airflow; the API's Airflow account needs DAG and DAG run read permissions. Both endpoints are read-only.

## Pipeline controls

The run, pause, stop and deletion-request endpoints require `Authorization: Bearer <token>`, checked against `PLATFORM_CONTROL_TOKEN`. Kubernetes reads it from the optional `platform-control-credentials` Secret, key `token`, in the API's namespace. Controls fail closed when the Secret or token is missing. Use a long random token and provide it through a Secret, not Git. Restart the API Pod after creating or changing the Secret. This is a shared lab credential, not per-user authentication or authorization; protect access to the UI and API and use an identity-aware access system before exposing them to other users. The existing pipeline-creation endpoint is not protected by this control token.

- `POST /api/v1/pipelines/{pipeline_id}/runs` starts a manual run; paused pipelines must be resumed first.
- `PATCH /api/v1/pipelines/{pipeline_id}/pause` accepts `{"is_paused": true}` or `false`. Pausing affects scheduling; it does not stop a running execution.
- `POST /api/v1/pipelines/{pipeline_id}/runs/{run_id}/stop` requests that Airflow mark a queued or running run as failed. Airflow stops or fails normal tasks asynchronously and skips pending tasks; external jobs, an already-triggered separate DAG, and completed writes may continue and are not rolled back.
- `POST /api/v1/pipelines/{pipeline_id}/deletion-requests` opens or reuses a GitHub PR removing only the matching YAML. The pipeline is not removed until review, merge and git-sync. This does not stop active runs or delete data. The configured GitHub token needs contents and pull request write access.

Airflow's configured service account needs permission to trigger DAG runs, change paused state and modify runs. The UI keeps the control token only in memory for the current tab; refreshing requires unlocking again.

### Transformation pipelines

`POST /api/v1/transformation-pipelines` accepts a `pipeline` (`name`, `type: dbt`, `schedule: null`, optional `description`), a PostgreSQL `destination` (`type`, `connection_id`), a `model` (`name`, `write_mode`, optional `unique_key` for upsert), and `sql`. Write modes are `table`, `view`, `append`, and `upsert`. It validates the destination against Airflow and creates one PR containing a pipeline YAML and a dbt model. Merge and git-sync are required before Airflow discovers the generated DAG.

On execution, the worker reads the selected Airflow PostgreSQL connection and writes an ephemeral dbt profile in a private temporary directory. The connection must provide host, database (Airflow's schema field), and login; the runtime uses the `analytics` target schema. Selected common PostgreSQL SSL options are passed through. The dbt account must have access to all input relations and to create the output. Generated dbt models can use Jinja/dbt expressions; reviewers must review the model before merging. Validation does not execute the SQL or guarantee the write behavior, and dbt configuration in the submitted SQL may override generated settings.

The API opens deletion PRs removing both the YAML and model. Review downstream dependencies before merging; deleting the pipeline does not delete the database table or stop runs.
