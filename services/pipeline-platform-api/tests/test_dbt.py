import subprocess
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from pipeline_platform_api import dbt
from pipeline_platform_api.main import app


def test_list_models_runs_dbt_and_cleans_up_temporary_files(monkeypatch):
    temp_paths = []

    def fake_run(command, **kwargs):
        assert command[:3] == [dbt.DBT_EXECUTABLE, "--quiet", "--log-path"]
        assert command[4] == "ls"
        assert command[command.index("--project-dir") + 1] == dbt.DBT_PROJECT
        assert command[command.index("--profiles-dir") + 1] == dbt.DBT_PROJECT
        assert command[-4:] == ["--resource-type", "model", "--output", "name"]
        assert kwargs == {"capture_output": True, "text": True, "check": True, "timeout": 30}
        temp_paths.append(Path(command[3]).parent)
        assert temp_paths[0].is_dir()
        assert Path(command[command.index("--target-path") + 1]).parent == temp_paths[0]
        return subprocess.CompletedProcess(command, 0, stdout="restaurant_totals\n\nother_model\n")

    monkeypatch.setattr(dbt.subprocess, "run", fake_run)
    assert dbt.list_dbt_models() == ["restaurant_totals", "other_model"]
    assert not temp_paths[0].exists()


def test_list_models_can_return_empty_list(monkeypatch):
    monkeypatch.setattr(dbt.subprocess, "run", lambda *args, **kwargs: subprocess.CompletedProcess([], 0, stdout="\n"))
    assert dbt.list_dbt_models() == []


@pytest.mark.parametrize("error", [
    subprocess.CalledProcessError(1, "dbt", stderr="private dbt error"),
    subprocess.TimeoutExpired("dbt", 30),
    FileNotFoundError("dbt not installed"),
])
def test_dbt_failure_returns_503_without_internal_details(monkeypatch, error):
    def fail(*args, **kwargs):
        raise error

    monkeypatch.setattr(dbt.subprocess, "run", fail)
    response = TestClient(app).get("/api/v1/dbt/models")
    assert response.status_code == 503
    assert response.json() == {"detail": "Unable to load dbt models"}
    assert "private dbt error" not in response.text


def test_models_endpoint_returns_models(monkeypatch):
    monkeypatch.setattr("pipeline_platform_api.main.list_dbt_models", lambda: ["restaurant_totals"])
    response = TestClient(app).get("/api/v1/dbt/models")
    assert response.status_code == 200
    assert response.json() == {"models": ["restaurant_totals"]}
