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

The generated lab Deployment sets the configured repository and branch and optionally reads `GITHUB_TOKEN` from the `token` key of the `github-platform-api-credentials` Secret in the `platform-api` namespace. GitHub App installation tokens expire and must be refreshed; the deployment does not generate or refresh them. Restart the API Pod after updating the Secret. See the [self-hosting guide](../../docs/SELF_HOSTING.md) for generating the deployment and installing a repository-scoped token.

For API ingestion, send the same pipeline JSON used for preview to `POST /api/v1/pipelines`. The API creates a branch and opens a pull request. A successful response contains the pipeline ID, `awaiting_review` status, and pull request URL. Repeating an identical submission while its PR is open returns the existing PR. A different submission with the same ID or an ID already present on the base branch returns HTTP 409.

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

The UI combines this catalog with `GET /api/v1/transformations`. A transformation DAG with the same ID as a YAML-managed pipeline is shown once as a managed pipeline. DAGs defined directly in Airflow can appear without a corresponding YAML definition.

## Pipeline controls

The run, pause, stop and deletion-request endpoints are available without an unlock token. This API has no user authentication or authorization; keep the UI and API accessible only to trusted lab users and add an identity-aware access system before exposing them more broadly.

- `POST /api/v1/pipelines/{pipeline_id}/runs` starts a manual run; paused pipelines must be resumed first.
- `PATCH /api/v1/pipelines/{pipeline_id}/pause` accepts `{"is_paused": true}` or `false`. Pausing affects scheduling; it does not stop a running execution.
- `POST /api/v1/pipelines/{pipeline_id}/runs/{run_id}/stop` requests that Airflow mark a queued or running run as failed. Airflow stops or fails normal tasks asynchronously and skips pending tasks; external jobs, an already-triggered separate DAG, and completed writes may continue and are not rolled back.
- `POST /api/v1/pipelines/{pipeline_id}/deletion-requests` opens or reuses a GitHub PR removing the matching YAML; for a generated transformation it also removes the associated dbt model. The pipeline is not removed until review, merge and git-sync. This does not stop active runs or delete data. The configured GitHub token needs contents and pull request write access.

Airflow's configured service account needs permission to trigger DAG runs, change paused state and modify runs.

For an Airflow transformation DAG, the list uses `GET /api/v1/transformations/{dag_id}/activity`, `POST /api/v1/transformations/{dag_id}/runs`, and `PATCH /api/v1/transformations/{dag_id}/pause`. Each request checks that the DAG is present in the transformation catalog; an unlisted ID returns 404, and an unavailable catalog returns 503. These routes support list status, run, and pause; they do not provide stop, edit, or delete operations for Airflow-only DAGs.

For a YAML-managed pipeline, a stop request for a run that Airflow cannot find returns 404. A request for a run that has already finished returns 409; other Airflow communication errors return 503 because the result may be unknown.

## Transformation pipelines

`POST /api/v1/transformation-pipelines` accepts a `pipeline` (`name`, `type: dbt`, `schedule: null`, optional `description`), a PostgreSQL `destination` (`type`, `connection_id`), a `model` (`name`, `write_mode`, optional `unique_key` for upsert), and `sql`. Write modes are `table`, `view`, `append`, and `upsert`. It validates the destination against Airflow and creates one PR containing a pipeline YAML and a dbt model. Merge and git-sync are required before Airflow discovers the generated DAG.

Example request (the selected connection must already exist in Airflow):

```json
{
  "pipeline": {
    "name": "daily_restaurant_sales",
    "type": "dbt",
    "schedule": null,
    "description": "Summarize sales by restaurant"
  },
  "destination": {"type": "postgres", "connection_id": "postgres"},
  "model": {"name": "restaurant_sales", "write_mode": "table"},
  "sql": "SELECT restaurant, SUM(amount) AS total_sales FROM public.raw_orders GROUP BY restaurant"
}
```

The selected mode maps to dbt as follows:

| Write mode | dbt configuration | Behavior |
| --- | --- | --- |
| `table` | `materialized='table'` | Rebuild the table from the query result. |
| `view` | `materialized='view'` | Create or update a view. |
| `append` | `materialized='incremental'`, `incremental_strategy='append'` | Append returned rows on incremental runs. |
| `upsert` | `materialized='incremental'`, `incremental_strategy='delete+insert'`, `unique_key` | Delete matching target rows, then insert the returned rows. |

For `upsert`, add a non-empty list such as `"unique_key": ["order_id"]` to `model`. The keys refer to output columns; dbt does not enforce their uniqueness or non-nullness. Incremental SQL must select appropriate new or changed rows; append can create duplicates on repeated runs. dbt expressions such as `ref()`, `source()`, and `is_incremental()` may be included in `sql`.

The transformation endpoint creates a PR directly; there is no separate preview step for this template. It validates the configuration, checks the Airflow destination and existing names, but does not run the SQL or verify table access or key uniqueness. An identical retry can reuse the existing PR; conflicting definitions are rejected. Use the API only in a trusted lab environment.

On execution, the worker reads the selected Airflow PostgreSQL connection and writes an ephemeral dbt profile in a private temporary directory. The connection must provide host, database (Airflow's schema field), and login; the runtime uses the `analytics` target schema. Selected common PostgreSQL SSL options are passed through. The dbt account must have access to all input relations and to create the output. Generated dbt models can use Jinja/dbt expressions; reviewers must review the model before merging. Validation does not execute the SQL or guarantee the write behavior, and dbt configuration in the submitted SQL may override generated settings.

The API opens deletion PRs removing both the YAML and model. Review downstream dependencies before merging; deleting the pipeline does not delete the database table or stop runs.

## Edit an existing pipeline

`GET /api/v1/pipelines/{pipeline_id}/edit` returns the current definition, a revision identifier, and the editable SQL for a platform-managed dbt model. `POST /api/v1/pipelines/{pipeline_id}/edit-requests` validates the revision and opens a PR. Use these endpoints only in a trusted lab environment.

For ingestion, the edit request accepts only the source and optional transformation DAG; the complete destination configuration is retained. For dbt pipelines, it accepts the description, write mode, unique keys, and model SQL; the destination connection and model name remain unchanged. The pipeline ID and manual schedule are retained for both types. The API checks the synced files against GitHub's base branch before submitting and returns a conflict if they changed. Identical retries reuse an open edit PR. A dbt model whose generated header was manually changed must be edited in Git.

The destination lock applies to platform configuration fields. dbt SQL/Jinja is still user-provided and can invoke dbt configuration or macros, so review the model in the PR and use appropriately restricted database permissions.
