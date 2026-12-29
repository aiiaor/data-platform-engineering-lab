# Soft serve UI

A local React interface for browsing pipeline definitions and available resources, previewing configurations, and requesting pipeline creation through the platform API.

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
- Create a pipeline configuration, preview its YAML, and submit a request for a GitHub pull request. Submission requires the API's GitHub credentials.
- Manual scheduling is currently the only supported option.

Run status and the most recent 20 runs come from Airflow. Use **Unlock controls** and the platform control token to run or pause a pipeline, request that a run stop, or open a deletion PR. The token is kept in memory until the tab is refreshed or controls are locked. Pausing doesn't stop running tasks; a stop request marks the run failed and may not stop external jobs or a separately triggered DAG. Deletion opens a PR and does not delete data or stop runs. See the platform API README for Secret setup and permissions. The UI does not show example data when a service is unavailable. A pipeline appears in the catalog after its configuration is merged and git-sync has updated.

```bash
npm test
npm run build
```

This Vite proxy is for local development; a deployed UI will need its own routing and authentication configuration.
