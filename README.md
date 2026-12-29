# Soft serve — Data Platform Engineering Lab

Soft serve is a hands-on data platform lab for defining and operating data pipelines through a web interface. A user selects an API source, a PostgreSQL destination, and an optional Airflow transformation DAG. The platform validates the definition, previews its YAML, and proposes it as a GitHub pull request.

The project brings together infrastructure, orchestration, data transformation, observability, and platform tooling in a local Kubernetes environment. It is a learning and portfolio project, not a production-ready service.

## What it demonstrates

- **Self-service pipeline definitions:** a React UI and FastAPI service create reviewable PRs for API ingestion or dbt transformations of existing PostgreSQL tables.
- **Git-driven orchestration:** Airflow's git-sync pulls merged YAML definitions; a DAG factory parses them into ingestion DAGs.
- **Data movement and transformation:** an example API provides orders, an Airflow pipeline writes them to PostgreSQL, and an optional separate DAG runs a dbt model.
- **Platform operations:** Docker, Kubernetes, Helm, Terraform, Argo CD, and GitHub Actions are used across the lab.
- **Observability:** an Airflow StatsD ServiceMonitor is provided for a Prometheus Operator installation; Grafana can visualize collected metrics.

## Architecture

```mermaid
flowchart LR
    User[Platform user] --> UI[React UI]
    UI --> Platform[Platform API]
    Platform --> Catalog[Airflow connection and DAG catalog]
    Platform --> PR[GitHub pull request]
    PR -->|review and merge| Git[Git main branch]
    Git -->|git-sync| Factory[Airflow DAG factory]
    Factory --> Ingest[Generated ingestion DAG]
    Source[Example orders API] --> Ingest
    Ingest --> Raw[(PostgreSQL: raw orders)]
    Ingest -->|optional trigger| Transform[Transformation DAG]
    Transform --> DBT[dbt model]
    Raw --> DBT
    DBT --> Results[(PostgreSQL: restaurant totals)]
```

The diagram describes the intended end-to-end flow. The trigger schedules a separate DAG; the ingestion DAG does not wait for that DAG to finish. If the source returns no records, the example pipeline skips the load and transformation trigger.

The platform API and Airflow each have their own git-synced copy. They can briefly be on different commits while syncing. Creating a PR alone does not deploy a pipeline: the PR must be reviewed and merged into the branch that Airflow follows.

## Example pipeline

[`orders_pipeline.yaml`](data-pipelines/dags/config/pipelines/orders_pipeline.yaml) defines the example:

1. Read the `orders` array from the example API's `/orders` endpoint using the `orders_api` Airflow connection.
2. Map source fields to destination columns and upsert them into the existing `raw_orders` PostgreSQL table.
3. Trigger `daily_order_summary_dbt` after the load. That DAG runs the `restaurant_totals` dbt model, which groups amounts by restaurant and load date.

```yaml
transformation:
  enabled: true
  dag_id: daily_order_summary_dbt
```

The platform chooses a transformation **DAG**, not a dbt model; the DAG owns its transformation logic. Eligible DAGs are tagged `transformation` in Airflow. The destination table and its constraints must already exist.

## Repository layout

```text
services/
  pipeline-status-api/       Example FastAPI data source and Prometheus metrics
  pipeline-platform-api/     Configuration validation, catalog, PRs and controls
  pipeline-platform-ui/      React interface
data-pipelines/
  dags/                      DAG factory, connectors and pipeline YAML
  dbt/order_analytics/       dbt project and restaurant totals model
  tests/                     Pipeline tests
infrastructure/
  airflow/                   Custom Airflow image with dbt
  argocd/                    Argo CD Application for the example API
  helm/                      API chart and Airflow lab values
  k8s/                       Kubernetes workloads and ServiceMonitor
  nginx/                     Reverse proxy lab configuration
  terraform/local_docker/    Local Docker/Compose infrastructure exercise
.github/workflows/           CI and a manual secrets practice workflow
```

## Quick start: local API preview

This path requires Python 3.12+ and [uv](https://docs.astral.sh/uv/). It runs the configuration preview without requiring Airflow or Kubernetes.

From the repository root:

```bash
cd services/pipeline-platform-api
uv sync --locked
export PIPELINE_CONFIG_DIR="$(cd ../../data-pipelines/dags/config/pipelines && pwd)"
PYTHONPATH="src:../../data-pipelines/dags" \
  uv run --locked uvicorn pipeline_platform_api.main:app --port 8002
```

In another terminal:

```bash
curl http://127.0.0.1:8002/health
```

Open [http://127.0.0.1:8002/docs](http://127.0.0.1:8002/docs) for the API documentation. To preview the example YAML as a JSON request, run this from the repository root in a second terminal:

```bash
cd services/pipeline-platform-api
uv run --locked python -c 'import json,yaml; print(json.dumps(yaml.safe_load(open("../../data-pipelines/dags/config/pipelines/orders_pipeline.yaml"))))' | \
  curl -sS -X POST http://127.0.0.1:8002/api/v1/pipelines/preview \
    -H 'Content-Type: application/json' --data-binary @-
```

Preview validates the definition's structure but does not create a PR or verify that connections are reachable. Catalog lookups, dbt listing, pipeline controls, and PR creation require their respective integrations to be configured.

### Run the UI

The UI requires a compatible Node.js version and npm. With the local API above running, open another terminal:

```bash
cd services/pipeline-platform-ui
npm ci
VITE_API_PROXY_TARGET=http://127.0.0.1:8002 npm run dev
```

Open the URL printed by Vite. The local API can serve the pipeline catalog and YAML preview; Airflow-backed dropdowns and activity require Airflow credentials and network access. The dbt-model endpoint also expects dbt and the project at the paths configured for the API container. See the [UI README](services/pipeline-platform-ui/README.md) and [API README](services/pipeline-platform-api/README.md) for the Kubernetes lab setup.

## Kubernetes lab

The checked-in manifests are adapted to the author's kind lab and are not a one-command cluster bootstrap. The main namespaces are `airflow-lab`, `data-platform` for the results PostgreSQL instance, `platform-api`, `gitops-dev` for the example API, and `monitoring`.

The platform API Deployment uses an API container and a git-sync sidecar with a shared volume. Its repository URL, image tag, namespace, and Airflow Service address are lab-specific; update them for another environment. Airflow's `values-lab.yaml` also references the repository and a locally built Airflow/dbt image.

Secrets are created separately from Git:

| Secret | Namespace | Purpose |
| --- | --- | --- |
| `postgres-credentials` | `data-platform` | Results PostgreSQL password |
| `dbt-postgres-credentials` | `airflow-lab` | PostgreSQL password used by the dbt profile |
| `airflow-platform-api-credentials` | `platform-api` | Airflow account used by the platform API |
| `platform-control-credentials` | `platform-api` | Shared token for state-changing pipeline controls |
| `github-platform-api-credentials` | `platform-api` | GitHub App installation token for PRs |

The Airflow account needs permissions appropriate for the requested API operations. GitHub App installation tokens expire; this lab does not automatically renew them. Never commit tokens, private keys, or real credentials. Full configuration and endpoint details are in the [platform API README](services/pipeline-platform-api/README.md).

The Argo CD Application in this repository manages the **example API's Helm chart**. The CI workflow builds and pushes that API image on a push to `main` after its API and pipeline tests pass. Publishing an image does not by itself update the Helm image tag; a manifest change is still needed for Argo CD to deploy a new tag.

## Tests

Run each suite from the repository root (each Python project uses its own `uv` environment):

```bash
cd services/pipeline-status-api && uv sync --locked && uv run --locked python -m pytest
```

```bash
cd data-pipelines && uv sync --locked && uv run --locked python -m pytest
```

```bash
cd services/pipeline-platform-api && uv sync --locked && uv run --locked python -m pytest
```

```bash
cd services/pipeline-platform-ui && npm ci && npm test && npm run build
```

GitHub Actions runs the Python suites and the UI test/build job. A separate manually triggered workflow demonstrates using a GitHub Secret with a temporary PostgreSQL service.

## Current boundaries

- Ingestion supports HTTP API sources and PostgreSQL destinations; transformation pipelines run dbt against an Airflow PostgreSQL connection. JSON extraction supports the root array or one top-level key; the current scheduler accepts manual-only (`schedule: null`) pipelines.
- The connection catalog lists supported connections visible through the Airflow metadata API. It does not discover every secrets backend connection or verify connection health.
- Run, pause, stop, and delete controls are implemented for the lab. Pause does not stop active runs. Stop marks a run failed and requests task termination; external jobs, a separately triggered DAG, and completed writes may continue. Delete opens a PR and does not delete data or automatically stop runs.
- Controls use a shared token and the API's Airflow account, not per-user authorization. The existing pipeline creation endpoint and read endpoints do not require that token. Keep the lab in a trusted environment; authentication, authorization, audit logging, and secure deployment need further work before wider use.
- The UI is served by Vite in local development. Cluster provisioning, monitoring installation, GitHub App token renewal, and a deployed frontend are not fully automated in this repository.
