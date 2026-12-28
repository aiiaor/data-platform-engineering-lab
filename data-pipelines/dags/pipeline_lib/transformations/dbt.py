import re
import subprocess
import tempfile
from pathlib import Path

DBT_EXECUTABLE = "/home/airflow/dbt-venv/bin/dbt"
DBT_PROJECT_DIR = "/opt/airflow/dags/repo/data-pipelines/dbt/order_analytics"


def run_dbt_model(model: str) -> None:
    """Run the model selected by the pipeline configuration."""
    if not isinstance(model, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", model):
        raise ValueError("Invalid dbt model name")
    with tempfile.TemporaryDirectory(prefix="airflow-dbt-") as temp_dir:
        temp = Path(temp_dir)
        subprocess.run(
            [
                DBT_EXECUTABLE,
                "--log-path", str(temp / "logs"),
                "run",
                "--project-dir", DBT_PROJECT_DIR,
                "--profiles-dir", DBT_PROJECT_DIR,
                "--target-path", str(temp / "target"),
                "--select", model,
            ],
            check=True,
        )
