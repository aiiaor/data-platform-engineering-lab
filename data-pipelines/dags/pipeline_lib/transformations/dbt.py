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


def run_dbt_for_connection(model: str, connection_id: str) -> None:
    """Run a platform model using an Airflow PostgreSQL connection, without storing secrets in Git."""
    import json
    import yaml
    from airflow.sdk.bases.hook import BaseHook

    if not isinstance(model, str) or not re.fullmatch(r"[a-z_][a-z0-9_]{0,62}", model):
        raise ValueError("Invalid dbt model name")
    connection = BaseHook.get_connection(connection_id)
    if connection.conn_type != "postgres" or not connection.host or not connection.schema or not connection.login:
        raise ValueError("The Airflow connection must be a PostgreSQL connection with host, database and login")
    profile = {"type": "postgres", "host": connection.host, "port": connection.port or 5432,
               "user": connection.login, "password": connection.password or "", "dbname": connection.schema,
               "schema": "analytics", "threads": 1}
    extra = connection.extra_dejson
    for key in ("sslmode", "sslcert", "sslkey", "sslrootcert", "connect_timeout", "keepalives_idle"):
        if key in extra:
            profile[key] = extra[key]
    with tempfile.TemporaryDirectory(prefix="airflow-dbt-") as temp_dir:
        temp = Path(temp_dir)
        (temp / "profiles.yml").write_text(yaml.safe_dump({"order_analytics": {"target": "runtime", "outputs": {"runtime": profile}}}), encoding="utf-8")
        selector = f"fqn:order_analytics.platform.{model}"
        common = ["--project-dir", DBT_PROJECT_DIR, "--profiles-dir", str(temp), "--target-path", str(temp / "target")]
        result = subprocess.run([DBT_EXECUTABLE, "--quiet", "--log-path", str(temp / "logs"), "ls", *common,
                                 "--resource-type", "model", "--select", selector, "--output", "json"],
                                check=True, capture_output=True, text=True)
        models = [json.loads(line) for line in result.stdout.splitlines() if line.strip()]
        if len(models) != 1 or models[0].get("name") != model:
            raise ValueError("The requested dbt model is missing or ambiguous")
        subprocess.run([DBT_EXECUTABLE, "--log-path", str(temp / "logs"), "run", *common, "--select", selector], check=True)
