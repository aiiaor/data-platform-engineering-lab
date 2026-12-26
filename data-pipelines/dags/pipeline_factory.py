from pathlib import Path

from airflow.sdk import DAG

from pipeline_lib.config import load_pipeline_config
from pipeline_lib.factory import create_pipeline

CONFIG_DIR = Path(__file__).parent / "config" / "pipelines"

# This first version discovers YAML files under the git-synced DAG folder.
seen_dag_ids = set()
for config_path in sorted(CONFIG_DIR.glob("*.yaml")):
    config = load_pipeline_config(config_path)
    dag_id = config["pipeline"]["name"]
    if dag_id in seen_dag_ids:
        raise ValueError(f"Duplicate pipeline name: {dag_id}")
    seen_dag_ids.add(dag_id)
    generated_dag: DAG = create_pipeline(config)
    globals()[f"_generated_pipeline_{len(seen_dag_ids)}"] = generated_dag
