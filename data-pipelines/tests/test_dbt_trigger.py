from pathlib import Path
from types import SimpleNamespace

import pytest

from pipeline_lib.config import load_pipeline_config
from pipeline_lib.factory import create_pipeline
from pipeline_lib.transformations.dbt import run_dbt_model


def test_factory_triggers_selected_separate_dag():
    config_path = Path(__file__).parents[1] / "dags/config/pipelines/orders_pipeline.yaml"
    config = load_pipeline_config(config_path)
    config["transformation"]["dag_id"] = "another_transformation"
    dag = create_pipeline(config)
    trigger = dag.task_dict["trigger_transformation"]
    assert trigger.trigger_dag_id == "another_transformation"
    assert not trigger.conf
    assert "trigger_transformation" in dag.task_dict["load_records"].downstream_task_ids


def test_invalid_model_rejected_before_execution():
    with pytest.raises(ValueError, match="Invalid dbt model"):
        run_dbt_model("invalid; echo unsafe")


def test_dbt_dag_uses_model_from_run_configuration(monkeypatch):
    import dags.daily_order_summary as module

    calls = []
    monkeypatch.setattr(module, "get_current_context", lambda: {"dag_run": SimpleNamespace(conf={"model": "daily_sales"})})
    monkeypatch.setattr(module, "run_dbt_model", calls.append)
    dag = module.daily_order_summary()
    dag.task_dict["run_dbt_model"].python_callable()
    assert calls == ["daily_sales"]


def test_dbt_dag_manual_run_defaults_to_existing_model(monkeypatch):
    import dags.daily_order_summary as module

    calls = []
    monkeypatch.setattr(module, "get_current_context", lambda: {"dag_run": SimpleNamespace(conf={})})
    monkeypatch.setattr(module, "run_dbt_model", calls.append)
    module.daily_order_summary().task_dict["run_dbt_model"].python_callable()
    assert calls == ["restaurant_totals"]
