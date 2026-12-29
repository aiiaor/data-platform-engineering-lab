# Soft serve UI

A local React interface for browsing pipeline definitions and resources, creating API ingestion and dbt transformation pipelines, and requesting pipeline changes through the platform API.

## Start locally

The UI expects the platform API on `http://127.0.0.1:8003`. Start the Kubernetes port-forward in a separate terminal:

```bash
kubectl port-forward -n platform-api service/pipeline-platform-api-service 8003:8000
```

Then from this directory:

```bash
npm ci
npm run dev
```

Open the URL shown by Vite. The development server proxies `/api` requests to the forwarded API. To use another API address, set `VITE_API_PROXY_TARGET` when starting the dev server. The platform API must include `GET /api/v1/pipelines`; rebuild and redeploy it after adding that endpoint.

## Available functionality

- Browse pipeline definitions from the API's git-synced repository and view their details.
- Browse existing source and destination connections, transformation DAGs, and dbt models.
- **Import from API:** configure the source, destination, column mappings, and optional transformation DAG. Preview the YAML before requesting a PR.
- **Transform existing data:** select a PostgreSQL connection, output name and write mode, enter SQL or dbt expressions, and request a PR directly. Incremental upsert also requires unique-key columns. The output uses the `analytics` schema.
- Pipeline creation requires the API's GitHub credentials and Airflow connection catalog. The transformation PR contains both the pipeline YAML and dbt model.
- Manual scheduling is currently the only supported option.

Run status and the most recent 20 runs come from Airflow. Use the pipeline controls to run or pause a pipeline, request that a run stop, or open a deletion PR. Controls are available without an unlock token. Pausing doesn't stop running tasks; a stop request marks the run failed and may not stop external jobs or a separately triggered DAG. Deletion opens a PR for the pipeline YAML and, for a generated transformation, its dbt model. It does not delete data or stop runs. See the platform API README for Secret setup and permissions. The UI does not show example data when a service is unavailable. A pipeline appears in the catalog after its configuration is merged and git-sync has updated.

```bash
npm test
npm run build
```

This Vite proxy is for local development; a deployed UI will need its own routing and authentication configuration.

## Edit a pipeline

Open a pipeline's details and select **Edit**. API ingestion pipelines can change their source and transformation DAG; their destination settings are read-only. dbt transformation pipelines can change their description, write mode, unique keys, and query; their connection and output name are read-only. Submitting opens a PR for review rather than changing the running pipeline immediately. If the pipeline changes while the form is open, reload it before submitting.
