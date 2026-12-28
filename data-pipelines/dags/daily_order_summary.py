from airflow.sdk import dag, get_current_context, task

from pipeline_lib.transformations.dbt import run_dbt_model


@dag(
    dag_id="daily_order_summary_dbt",
    schedule=None,
    catchup=False,
    tags=["transformation"],
)
def daily_order_summary():
    @task(task_id="run_dbt_model")
    def execute_model():
        context = get_current_context()
        run_config = context["dag_run"].conf or {}
        model = run_config.get("model", "restaurant_totals")
        run_dbt_model(model)

    execute_model()


daily_order_summary()
