from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
import requests
import logging
from datetime import date
from psycopg2.extras import execute_values
from contextlib import closing


logger = logging.getLogger(__name__)


def format_order(raw_orders):
    output = []
    for raw_order in raw_orders:
        output.append(
            (
                raw_order['order_id'],
                raw_order['restaurant'],
                raw_order['amount']
            )
        )
    return output

@dag(
    dag_id="extract_order_raw",
    schedule=None,
    catchup=False,
)

def extract_order_raw():

    @task
    def extract_orders():
        response = requests.get('http://pipeline-api-gitops-dev-pipeline-status-api.gitops-dev.svc.cluster.local:8000/orders')

        if (response.ok):
            print(f'order = {response.json()['orders']}')
            orders = response.json()['orders']
            return orders
        else:
            raise ValueError(f'Found error {response}')

    @task
    def format_orders(raw_orders):
        formatted_raw_orders = format_order(raw_orders)
        return formatted_raw_orders
        
    
    @task
    def write_postgres(formatted_raw_orders):
        if not formatted_raw_orders:
            logger.info("No orders to load")
            return
        
        hook = PostgresHook(postgres_conn_id="postgres")

        sql =  """
                            INSERT INTO raw_orders
                                (order_id, restaurant, amount)
                            VALUES %s
                            ON CONFLICT (order_id)
                            DO UPDATE SET
                                restaurant = EXCLUDED.restaurant,
                                amount = EXCLUDED.amount,
                                loaded_at = now();
                        """

        with closing(hook.get_conn()) as conn:
            with conn:
                with conn.cursor() as cursor:
                    execute_values(cursor,sql,formatted_raw_orders,page_size=len(formatted_raw_orders))

    @task.short_circuit
    def has_orders(raw_orders):
        if not raw_orders:
            logger.info("No orders received; skipping load and dbt")
            return False

        return False

    # Connect the tasks here.
    raw_orders = extract_orders()

    check_orders = has_orders(raw_orders)
    formatted_raw_order = format_orders(raw_orders)
    write_data_to_postgres = write_postgres(formatted_raw_order)

    trigger_dbt = TriggerDagRunOperator(
        task_id="trigger_dbt_summary",
        trigger_dag_id="daily_order_summary_dbt",
    )

    # Only format and load if the check succeeds.
    check_orders >> formatted_raw_order

    # Only trigger dbt after the load succeeds.
    write_data_to_postgres >> trigger_dbt
        


extract_order_raw()