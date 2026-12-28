import logging

from airflow.sdk import dag, task

from pipeline_lib.destinations import postgres as destination_connector
from pipeline_lib.sources import api as source_connector
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

logger = logging.getLogger(__name__)


def create_pipeline(config):
    @dag(dag_id=config["pipeline"]["name"], schedule=config["pipeline"]["schedule"], catchup=False)
    def pipeline():
        extract_records = task(task_id="extract_records")(source_connector.extract_orders)
        format_records = task(task_id="format_records")(destination_connector.format_records)
        load_records = task(task_id="load_records")(destination_connector.write_postgres)

        @task.short_circuit
        def has_records(records):
            if not records:
                logger.info("No records received; skipping load and transformation")
                return False
            return True

        records = extract_records(config["source"])
        check_records = has_records(records)
        formatted_records = format_records(records, config["destination"])
        loaded_records = load_records(formatted_records, config["destination"])
        check_records >> formatted_records
        if config["transformation"]["enabled"]:
            trigger_dbt = TriggerDagRunOperator(
                task_id="trigger_dbt",
                trigger_dag_id="daily_order_summary_dbt",
                conf={"model": config["transformation"]["model"]},
            )
            loaded_records >> trigger_dbt

    return pipeline()
