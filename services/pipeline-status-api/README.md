# Example orders API

A small FastAPI service used as the source for the example ingestion pipeline. It returns in-memory sample data and exposes a Prometheus endpoint for the observability lab.

| Endpoint | Purpose |
| --- | --- |
| `GET /orders` | Sample order records |
| `GET /health` | Health response and health-request counter |
| `GET /instance` | `INSTANCE_NAME`, or `local` if it is unset |
| `GET /pipeline` | Example static pipeline status |
| `GET /metrics` | Prometheus metrics for this process |

From this directory, with `uv` installed (the project requires Python 3.15 or newer; uv can install a compatible Python version):

```bash
uv sync --locked
uv run --locked uvicorn main:app --port 8000
```

Visit `http://127.0.0.1:8000/orders` or `http://127.0.0.1:8000/docs`. Run the tests with `uv run --locked python -m pytest`. Data and metric counters are local to the process and reset when it restarts.
