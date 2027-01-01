# Soft serve — Data Platform Engineering Lab

Soft serve is a hands-on data platform lab for defining and operating data pipelines through a web interface. Users can import data from an API into PostgreSQL or transform existing PostgreSQL data with a new dbt model. The platform validates each submission and proposes the generated files in a GitHub pull request.

The project brings together infrastructure, orchestration, data transformation, observability, and platform tooling in a local Kubernetes environment. It is a learning and portfolio project, not a production-ready service.

## What it demonstrates

- **Self-service pipeline definitions:** a React UI and FastAPI service create reviewable PRs for API ingestion or dbt transformations of existing PostgreSQL tables.
- **Git-driven orchestration:** Airflow's git-sync pulls merged definitions and dbt models; a DAG factory creates ingestion or transformation DAGs.
- **Data movement and transformation:** an example API provides orders, an Airflow pipeline writes them to PostgreSQL, and an optional separate DAG runs a dbt model.
- **Platform operations:** Docker, Kubernetes, Helm, Terraform, Argo CD, and GitHub Actions are used across the lab.
- **Observability:** an Airflow StatsD ServiceMonitor is provided for a Prometheus Operator installation; Grafana can visualize collected metrics.
- **Read-only MCP access:** an MCP server lets a connected AI client list YAML-managed pipelines through the platform API.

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
    Factory --> GeneratedTransform[Generated transformation DAG]
    Git -->|git-sync dbt model| GeneratedDBT[Generated dbt model]
    GeneratedTransform --> GeneratedDBT
    Existing[(Existing PostgreSQL tables)] --> GeneratedDBT
    GeneratedDBT --> Output[(PostgreSQL table or view)]
    Source[Example orders API] --> Ingest
    Ingest --> Raw[(PostgreSQL: raw orders)]
    Ingest -->|optional trigger| Transform[Transformation DAG]
    Transform --> DBT[dbt model]
    Raw --> DBT
    DBT --> Results[(PostgreSQL: restaurant totals)]
```

The diagram shows both templates. An ingestion pipeline can trigger an existing transformation DAG after loading; it does not wait for that DAG to finish. If the source returns no records, the example ingestion pipeline skips the load and trigger. A transformation pipeline instead generates its own DAG and dbt model.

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

For this ingestion template, the user optionally chooses an existing transformation **DAG**; the DAG owns its transformation logic. Eligible DAGs are tagged `transformation` in Airflow. The ingestion destination table and its constraints must already exist.

## Transform existing data

Choose **Transform existing data** in the creation form, select an Airflow PostgreSQL connection, provide a model name and SQL, and choose a write mode. Soft serve submits the generated pipeline YAML and dbt model together in one PR, without a separate preview step. After review and merge, git-sync delivers the files and Airflow generates a separate manual DAG for the transformation.

The output schema is `analytics`. The supported modes are table rebuild, view, incremental append, and incremental upsert; upsert requires one or more unique-key columns. Users can write dbt expressions in the query. Incremental queries must select the rows to process, and dbt does not automatically enforce uniqueness of the key. SQL is not executed during submission. The PostgreSQL account must be able to read input relations and create or modify the output. See the [platform API README](services/pipeline-platform-api/README.md#transformation-pipelines) for the API contract and runtime behavior.

## Browse and operate pipelines

The **Pipelines** page combines Soft serve's Git-synced YAML definitions with Airflow DAGs tagged `transformation`. A DAG present in both catalogs appears once as a Soft serve pipeline. Airflow-only DAGs are labeled separately: they can be run or paused from the list, but their configuration and run history must be managed in Airflow. The overview count covers YAML-managed pipelines only.

For a Soft serve pipeline, open its details to see up to 20 recent Airflow runs, run or pause it, request a stop for a queued or running execution, edit its permitted fields, or request deletion through a PR. Edits and deletions take effect after review, merge, and Git-sync. Airflow-only DAGs do not have Soft serve edit, delete, or stop controls.

## Repository layout

```text
services/
  pipeline-status-api/       Example FastAPI data source and Prometheus metrics
  pipeline-platform-api/     Configuration validation, catalog, PRs and controls
  pipeline-platform-ui/      React interface
  soft-serve-mcp/            Read-only MCP tool and tunnel client image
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

This preview is for the ingestion template: it validates the definition's structure but does not create a PR or verify connections. The transformation template submits directly for review. Catalog lookups, dbt listing, pipeline controls, and PR creation require their respective integrations to be configured.

### Run the UI

The UI requires a compatible Node.js version and npm. With the local API above running, open another terminal:

```bash
cd services/pipeline-platform-ui
npm ci
VITE_API_PROXY_TARGET=http://127.0.0.1:8002 npm run dev
```

Open the URL printed by Vite. The local API can serve the pipeline catalog and YAML preview; Airflow-backed dropdowns and activity require Airflow credentials and network access. The dbt-model endpoint also expects dbt and the project at the paths configured for the API container. See the [UI README](services/pipeline-platform-ui/README.md) and [API README](services/pipeline-platform-api/README.md) for the Kubernetes lab setup.

## Self-host your own copy

To create an independent repository and configure it for your own GitHub App and local kind cluster, follow the [self-hosting setup guide](docs/SELF_HOSTING.md). Copy `soft-serve.example.toml` to `soft-serve.toml`, set your repository and branch, and run `python3 scripts/render_lab_config.py` before deploying. The renderer writes ignored manifests under `generated/`; it never defaults to the author's repository. The complete fresh-install path has not yet been verified end to end in a separate repository.

## Kubernetes lab

The checked-in manifests contain configuration placeholders and are not a one-command cluster bootstrap. The main namespaces are `airflow-lab`, `data-platform` for the results PostgreSQL instance, `platform-api`, `gitops-dev` for the example API, and `monitoring`.

The generated platform API Deployment uses an API container and a git-sync sidecar with a shared volume. The renderer configures its repository, branch, and image together with Airflow's git-sync and image values. Namespace and Service addresses remain local-lab defaults; see the setup guide for their requirements.

Secrets are created separately from Git:

| Secret | Namespace | Purpose |
| --- | --- | --- |
| `postgres-credentials` | `data-platform` | Results PostgreSQL password |
| `dbt-postgres-credentials` | `airflow-lab` | PostgreSQL password used by the dbt profile |
| `airflow-platform-api-credentials` | `platform-api` | Airflow account used by the platform API |
| `github-platform-api-credentials` | `platform-api` | GitHub App installation token for PRs |

Pipeline controls are available without an unlock token. The API has no user authentication or authorization, so keep this lab accessible only to trusted users. The Airflow account needs permissions appropriate for the requested API operations. GitHub App installation tokens expire; this lab does not automatically renew them. Never commit tokens, private keys, or real credentials. Full configuration and endpoint details are in the [platform API README](services/pipeline-platform-api/README.md).

The optional [MCP service](services/soft-serve-mcp/README.md) provides the read-only `list_pipelines` tool through an OpenAI Secure MCP Tunnel. It uses its own runtime key stored in a Kubernetes Secret. Its tunnel configuration is separate from the self-hosting renderer.

The optional Argo CD Application manages the **example API's Helm chart**. The CI workflow builds and pushes that API image to the repository owner's GHCR namespace on a push to the default branch after its API and pipeline tests pass. Publishing an image does not by itself update the Helm image tag; a manifest change is still needed for Argo CD to deploy a new tag.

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
- Controls use the API's Airflow account without per-user authentication or authorization. Keep the lab in a trusted environment; authentication, authorization, audit logging, and secure deployment need further work before wider use.
- The UI is served by Vite in local development. Cluster provisioning, monitoring installation, GitHub App token renewal, and a deployed frontend are not fully automated in this repository.
