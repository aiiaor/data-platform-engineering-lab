# Soft serve MCP server

This optional, read-only MCP server exposes `list_pipelines`, which calls the Soft serve API's `GET /api/v1/pipelines` endpoint. It returns YAML-managed pipeline configurations; it does not list Airflow-only DAGs or operate pipelines. API errors are reported as tool errors rather than an empty list.

The server uses stdio. It can run locally under MCP Inspector, or in Kubernetes as a child of OpenAI's tunnel client. The tunnel client initiates an outbound connection to OpenAI, allowing a connected ChatGPT plugin to use the private server without a public MCP listener. See the [OpenAI tunnel guide](https://developers.openai.com/api/docs/guides/secure-mcp-tunnels) for current prerequisites and permissions.

## Local development

Requires Python 3.12+ and [uv](https://docs.astral.sh/uv/). From this directory:

```bash
uv sync --locked
uv run --locked python -m pytest -v
uv run --locked mcp dev server.py:mcp
```

The API defaults to `http://127.0.0.1:8003`. Set `SOFT_SERVE_API_URL` if it is elsewhere. If the API runs only inside Kubernetes, port-forward its Service before using the local server:

```bash
kubectl port-forward -n platform-api service/pipeline-platform-api-service 8003:8000
```

## Kubernetes lab

Prerequisites: a running kind cluster named `dpe-lab`, the platform API Service in namespace `platform-api`, a Secure MCP Tunnel associated with your Platform organization and ChatGPT workspace, and a runtime API key with Tunnels Read + Use access. Create your own tunnel and key; never commit the key or paste it into chat.

From the repository root, build and load the local image:

```bash
docker build -t soft-serve-mcp:lab2 services/soft-serve-mcp
kind load docker-image soft-serve-mcp:lab2 --name dpe-lab
```

The manifest uses this local image and `IfNotPresent`. When the code changes, use a new image tag and update the Deployment, then load the new tag into kind. A Docker image built on your laptop is not automatically available to kind or a remote cluster.

Create the tunnel ID ConfigMap, replacing the placeholder with your own tunnel ID:

```bash
kubectl create configmap soft-serve-mcp-settings -n platform-api \
  --from-literal=tunnel-id=YOUR_TUNNEL_ID
```

Create the runtime-key Secret without putting the key in your command history or a file. In zsh, enter the key at the prompt:

```bash
read -rs "CONTROL_PLANE_API_KEY?Paste your runtime API key: "
echo
printf '%s' "$CONTROL_PLANE_API_KEY" | \
  kubectl create secret generic soft-serve-mcp-runtime -n platform-api \
    --from-file=api-key=/dev/stdin
unset CONTROL_PLANE_API_KEY
```

These `create` commands are for first-time setup; they will report an error if the objects already exist. Rotate or update a Secret intentionally rather than committing a manifest with the key. Kubernetes Secrets require appropriate cluster access controls and encryption at rest in real deployments.

Stop any existing local tunnel client using this tunnel before starting the Kubernetes client. Then apply and check the Deployment:

```bash
kubectl apply -f infrastructure/k8s/soft-serve-mcp/deployment.yaml
kubectl rollout status -n platform-api deployment/soft-serve-mcp
kubectl get pods -n platform-api -l app=soft-serve-mcp
kubectl logs -n platform-api deployment/soft-serve-mcp
```

The single container runs the tunnel client, which starts the MCP server over stdio. `SOFT_SERVE_API_URL` points to the platform API's Kubernetes Service, so this path needs no laptop port-forward. The tunnel client requires outbound HTTPS to OpenAI. A kind cluster still depends on the laptop running.

Connect the existing tunnel as a custom MCP server in ChatGPT, or follow the OpenAI guide to create the connection. Ask it to use `list_pipelines` and compare the answer with the platform API. Keep the Pod running for discovery and tool calls.

This lab server and platform API do not authenticate individual users. The tool is read-only, but pipeline configuration may still be sensitive. Use trusted users and appropriate access controls; production deployment needs user authentication, authorization, and stronger secret management.
