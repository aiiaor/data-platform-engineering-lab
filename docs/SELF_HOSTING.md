# Set up your own Soft serve lab

This guide is for someone who creates an independent GitHub repository from this code. It configures the platform API, both git-sync copies, and the optional example API Argo CD Application to use **your** repository. These manifests are for a trusted local lab, not a production deployment.

The steps below assume a **public GitHub repository** and a local kind cluster. Private repositories need separate git-sync credentials in the Airflow and platform API namespaces, and Argo CD also needs repository credentials if you use it. Those private-repository credentials and their renewal are not configured by the renderer.

This guide documents the intended setup, but a complete fresh installation in a separate repository has not yet been verified end to end.

## 1. Create and configure your repository

Create a new repository from the template or copy the code into a repository you own. Clone **your** repository, and work from its root. Commit and push your changes to the branch you want Airflow to follow before deploying; git-sync reads GitHub, not uncommitted local files.

You need Python 3.12+ for the renderer and platform API, Git, Docker, kind, kubectl, Helm, Node.js/npm, uv, and OpenSSL. CI uses Node.js 24; the example orders API's Python project requires Python 3.15+, which uv can install when running its tests locally. The instructions use a kind cluster named `dpe-lab`; adjust `--name` if yours differs. The Kubernetes resources in this guide use the lab namespaces `airflow-lab`, `data-platform`, `platform-api`, and `gitops-dev`.

Copy the example configuration:

```bash
cp soft-serve.example.toml soft-serve.toml
```

Edit `soft-serve.toml`:

```toml
[github]
repository = "YOUR_USERNAME/YOUR_REPOSITORY"
branch = "main"

[images]
platform_api = "pipeline-platform-api:local"
airflow_repository = "airflow-dbt"
airflow_tag = "local"
example_api_repository = "pipeline-status-api"
example_api_tag = "local"
```

Replace the repository placeholder with your actual `owner/repository`, without the URL or `.git`. The branch must already exist on GitHub. The example image values are for local builds; adjust them if using a registry. Keep credentials out of this file.

Render the configuration:

```bash
python3 scripts/render_lab_config.py
```

The renderer validates the inputs and writes ignored files under `generated/`:

- `pipeline-platform-api-deployment.yaml` — API image, PR repository and git-sync URL/ref.
- `airflow-values.yaml` — Airflow git-sync URL/ref and custom image.
- `example-api-values.yaml` — example API image values for a manual Helm install.
- `pipeline-api-argocd.yaml` — optional Argo CD Application, including image overrides.

The checked-in manifests under `infrastructure/` contain placeholders and are **templates**. Use the rendered files; do not apply the unrendered placeholders. Rerun the renderer after changing your configuration. `soft-serve.toml` and `generated/` are ignored by Git. They contain settings, not credentials.

## 2. Build the images and prepare PostgreSQL

For a new local cluster, create it with `kind create cluster --name dpe-lab`. Check the selected context with `kubectl config current-context`. The following build and load commands match the default image values above; if you changed the names or tags, use your values instead.

```bash
docker build -f services/pipeline-platform-api/Dockerfile -t pipeline-platform-api:local .
docker build -f infrastructure/airflow/Dockerfile -t airflow-dbt:local .
docker build -t pipeline-status-api:local services/pipeline-status-api
kind load docker-image pipeline-platform-api:local airflow-dbt:local pipeline-status-api:local --name dpe-lab
```

Use a new tag when rebuilding so Kubernetes picks up the new image, update `soft-serve.toml`, and render again.

Create the namespaces:

```bash
kubectl create namespace data-platform
kubectl create namespace airflow-lab
kubectl create namespace platform-api
kubectl create namespace gitops-dev
```

Create a password file **outside the repository**, readable only by you. Use the same PostgreSQL password for these two Secrets; replace the example path with your file:

```bash
kubectl -n data-platform create secret generic postgres-credentials --from-file=password=/secure/path/postgres-password
kubectl -n airflow-lab create secret generic dbt-postgres-credentials --from-file=password=/secure/path/postgres-password
kubectl apply -f infrastructure/k8s/postgresql/
kubectl rollout status statefulset/postgresql -n data-platform
```

`dbt-postgres-credentials` supplies the checked-in example dbt profile; PostgreSQL itself uses `postgres-credentials`. PostgreSQL initializes its password when the data directory is first created. Updating a Kubernetes Secret later does **not** rotate an existing database user's password.

Initialize the example destination table. This command creates the table only if it does not exist:

```bash
kubectl exec -n data-platform postgresql-0 -- psql -U platform_lab -d platform_data -c \
  'CREATE TABLE IF NOT EXISTS public.raw_orders (order_id bigint PRIMARY KEY, restaurant text NOT NULL, amount numeric(12,2) NOT NULL, loaded_at timestamptz NOT NULL DEFAULT now());'
```

## 3. Install Airflow and the example API

The lab was developed with the [official Airflow Helm chart](https://airflow.apache.org/docs/helm-chart/1.22.0/) version `1.22.0` and the custom Airflow/dbt image built above:

```bash
helm repo add apache-airflow https://airflow.apache.org
helm repo update
helm upgrade --install airflow apache-airflow/airflow -n airflow-lab \
  --version 1.22.0 -f generated/airflow-values.yaml --timeout 10m
kubectl get pods -n airflow-lab
```

Install the example orders API with the generated image values:

```bash
helm upgrade --install pipeline-api-gitops-dev infrastructure/helm/pipeline-status-api \
  -n gitops-dev -f generated/example-api-values.yaml
kubectl get pods,svc -n gitops-dev
```

The generated example values include the lab's optional Ingress settings. The example pipeline uses the Kubernetes Service; an Ingress controller is not required for its in-cluster API calls.

Access Airflow locally:

```bash
kubectl port-forward -n airflow-lab service/airflow-api-server 8080:8080
```

Use the account configured by your Airflow installation. In Airflow, create these connections in its connection catalog:

| Connection ID | Type | Lab settings |
| --- | --- | --- |
| `orders_api` | HTTP | Host: `http://pipeline-api-gitops-dev-pipeline-status-api.gitops-dev.svc.cluster.local:8000` |
| `postgres` | Postgres | Host: `postgresql-service.data-platform.svc.cluster.local`; database/schema: `platform_data`; login: `platform_lab`; password: the PostgreSQL password; port: `5432` |

Create or select an Airflow account allowed to read the connection and DAG catalog. It also needs the appropriate Airflow permissions if you use run, pause, or stop controls. Airflow connection details and credentials are managed by the operator, not by the platform form.

## 4. Configure platform Secrets

The platform API reads an Airflow account from `airflow-platform-api-credentials`. Create username and password files outside the repository and provide their paths:

```bash
kubectl -n platform-api create secret generic airflow-platform-api-credentials \
  --from-file=username=/secure/path/airflow-username \
  --from-file=password=/secure/path/airflow-password
```

Run, pause, stop, and deletion-request controls are available without a separate unlock token. The API has no user authentication or authorization, so keep this lab accessible only to trusted users.

Register your own [GitHub App](https://docs.github.com/en/apps/creating-github-apps/registering-a-github-app/registering-a-github-app), grant repository **Contents: read and write** and **Pull requests: read and write**, and install it on your repository. Generate and securely store its [private key](https://docs.github.com/en/apps/creating-github-apps/authenticating-with-a-github-app/managing-private-keys-for-github-apps); note its App ID and installation ID.

Create the API's repository-scoped token Secret. The helper sends the token to kubectl through standard input and does not print it:

```bash
python3 scripts/install_github_app_token.py \
  --app-id YOUR_APP_ID \
  --installation-id YOUR_INSTALLATION_ID \
  --private-key /secure/path/github-app-private-key.pem
```

The helper verifies that the installation belongs to the configured repository owner and requests access to the configured repository. GitHub App installation tokens expire; rerun the helper before expiry and restart the API Deployment after updating the Secret. **Automatic token renewal is not implemented.** Never commit private keys, token files, or passwords.

## 5. Deploy and open the UI

Apply the generated platform API Deployment and the Service:

```bash
kubectl apply -n platform-api -f generated/pipeline-platform-api-deployment.yaml
kubectl apply -f infrastructure/k8s/pipeline-platform-api/service.yaml
kubectl rollout status deployment/pipeline-platform-api -n platform-api
kubectl port-forward -n platform-api service/pipeline-platform-api-service 8003:8000
```

In a second terminal, from the repository root:

```bash
cd services/pipeline-platform-ui
npm ci
npm run dev
```

Open the local URL printed by Vite. The UI is served by the development server; a production frontend deployment and authentication are not provided by this lab.

## 6. Verify your repository is being used

1. Check `curl http://127.0.0.1:8003/health`, the UI's PostgreSQL connection list, and `kubectl get pods -n airflow-lab`.
2. Create a small pipeline in the UI and inspect the resulting PR. It must be in **your** repository. If it points elsewhere, stop and check `soft-serve.toml`, rerender, and redeploy.
3. Review and merge your PR. Confirm the API and Airflow git-sync containers have picked up your configured branch and that the DAG appears in Airflow. The API and Airflow sync independently, so there may be a delay.
4. Trigger the DAG only after checking the destination and SQL. Example ingestion requires the `raw_orders` table and Airflow connections created above.

For the optional Argo CD lab, install Argo CD separately and apply `generated/pipeline-api-argocd.yaml` instead of installing the example API with Helm yourself. The generated Application uses your repository and passes the configured example image to the chart. Use one manager for the same example API release to avoid conflicts.

CI publishes the example orders API image to `ghcr.io/<repository-owner>/<repository-name>-pipeline-status-api` on pushes to the repository's default branch, after the API and pipeline test jobs pass. The owner or organization must allow package publishing. It does not automatically publish the platform API or Airflow image, or update deployment image tags.
