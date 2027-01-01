import os

import requests


def list_pipelines() -> dict:
    """Return the YAML-managed pipelines from the Soft serve API."""
    base_url = os.getenv("SOFT_SERVE_API_URL", "http://127.0.0.1:8003").rstrip("/")
    response = requests.get(f"{base_url}/api/v1/pipelines", timeout=10.0)
    response.raise_for_status()
    return response.json()
