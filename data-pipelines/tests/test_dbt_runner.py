import subprocess

import pytest

from pipeline_lib.transformations.dbt import run_dbt_model


def test_runs_selected_model(monkeypatch):
    calls = []
    monkeypatch.setattr(subprocess, "run", lambda args, **kwargs: calls.append((args, kwargs)))

    run_dbt_model("daily_sales")

    assert len(calls) == 1
    assert calls[0][0][-2:] == ["--select", "daily_sales"]
    assert calls[0][1]["check"] is True
    assert not calls[0][1].get("shell", False)


def test_propagates_dbt_failure(monkeypatch):
    def fail(args, **kwargs):
        raise subprocess.CalledProcessError(1, args)

    monkeypatch.setattr(subprocess, "run", fail)
    with pytest.raises(subprocess.CalledProcessError):
        run_dbt_model("daily_sales")
