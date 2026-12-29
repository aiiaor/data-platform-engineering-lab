import json
from types import SimpleNamespace
from pathlib import Path
import pytest
import yaml
from airflow.sdk.bases.hook import BaseHook
from pipeline_lib.config import validate_pipeline_config
from pipeline_lib.transformations.dbt import run_dbt_for_connection

CONFIG = {'pipeline': {'name': 'sales', 'type': 'dbt', 'schedule': None}, 'destination': {'type': 'postgres', 'connection_id': 'warehouse'}, 'model': {'name': 'sales_model', 'write_mode': 'table'}}

def test_factory_validator_accepts_dbt_and_rejects_bad_keys():
    assert validate_pipeline_config(CONFIG) == CONFIG
    bad = {**CONFIG, 'model': {'name': 'sales_model', 'write_mode': 'upsert', 'unique_key': ['id', 'id']}}
    with pytest.raises(ValueError): validate_pipeline_config(bad)

def test_runtime_uses_airflow_connection_and_removes_profile(monkeypatch):
    import subprocess
    connection = SimpleNamespace(conn_type='postgres', host='db', schema='warehouse_db', login='worker', password='secret', port=5432, extra_dejson={'sslmode': 'require'})
    monkeypatch.setattr(BaseHook, 'get_connection', lambda _: connection)
    calls = []
    def run(args, **kwargs):
        profile = Path(args[args.index('--profiles-dir') + 1]) / 'profiles.yml'
        data = yaml.safe_load(profile.read_text())['order_analytics']['outputs']['runtime']
        assert data['dbname'] == 'warehouse_db' and data['password'] == 'secret' and data['sslmode'] == 'require'
        calls.append((args, profile))
        return SimpleNamespace(stdout=json.dumps({'name': 'sales_model'}) + '\n')
    monkeypatch.setattr(subprocess, 'run', run)
    run_dbt_for_connection('sales_model', 'warehouse')
    assert len(calls) == 2 and calls[1][0][-1] == 'fqn:order_analytics.platform.sales_model'
    assert not calls[0][1].exists()

def test_missing_model_does_not_run(monkeypatch):
    import subprocess
    connection = SimpleNamespace(conn_type='postgres', host='db', schema='db', login='u', password='', port=5432, extra_dejson={})
    monkeypatch.setattr(BaseHook, 'get_connection', lambda _: connection)
    calls = []
    monkeypatch.setattr(subprocess, 'run', lambda *args, **kwargs: (calls.append(args), SimpleNamespace(stdout=''))[1])
    with pytest.raises(ValueError, match='missing'): run_dbt_for_connection('sales_model', 'warehouse')
    assert len(calls) == 1

def test_generated_dag_has_own_single_dbt_task():
    from pipeline_lib.factory import create_pipeline
    dag = create_pipeline(CONFIG)
    assert dag.dag_id == 'sales'
    assert set(dag.task_ids) == {'run_dbt_model'}
    assert 'transformation' in dag.tags
