from airflow.sdk import dag
from airflow.providers.standard.operators.bash import BashOperator


@dag(
    dag_id="daily_order_summary_dbt",
    schedule=None,
    catchup=False,
)

def daily_order_summary():
    BashOperator(
    task_id="run_dbt_restaurant_totals",
    bash_command=(
        "/home/airflow/dbt-venv/bin/dbt --log-path /tmp/dbt-logs run "
        "--project-dir /opt/airflow/dags/repo/data-pipelines/dbt/order_analytics "
        "--profiles-dir /opt/airflow/dags/repo/data-pipelines/dbt/order_analytics "
        "--target-path /tmp/dbt-target "
        "--select restaurant_totals"
        ),
    )


daily_order_summary()