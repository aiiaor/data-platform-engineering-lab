import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory


DBT_EXECUTABLE = "/app/.venv/bin/dbt"
DBT_PROJECT = "/workspace/git/repo/data-pipelines/dbt/order_analytics"


class DbtListingError(Exception):
    """The dbt model list could not be retrieved."""


def list_dbt_models() -> list[str]:
    with TemporaryDirectory(prefix="dbt-models-") as tmp:
        command = [
            DBT_EXECUTABLE,
            "--quiet",
            "--log-path", str(Path(tmp) / "logs"),
            "ls",
            "--project-dir", DBT_PROJECT,
            "--profiles-dir", DBT_PROJECT,
            "--target-path", str(Path(tmp) / "target"),
            "--resource-type", "model",
            "--output", "name",
        ]
        try:
            result = subprocess.run(
                command, capture_output=True, text=True, check=True, timeout=30
            )
        except (subprocess.SubprocessError, OSError) as exc:
            raise DbtListingError("Unable to list dbt models") from exc

    return [line.strip() for line in result.stdout.splitlines() if line.strip()]
