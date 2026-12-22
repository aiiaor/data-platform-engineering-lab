from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
import requests
import logging

logger = logging.getLogger(__name__)

def summarize_orders(orders):
    totals = {}

    for order in orders:
        restaurant = order["restaurant"]
        totals[restaurant] = totals.get(restaurant, 0) + order["amount"]

    return totals

@dag(
    dag_id="daily_order_summary",
    schedule=None,
    catchup=False,
)

def daily_order_summary():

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
    def calculate_summary(orders):
        total_sales_df = summarize_orders(orders)
        return total_sales_df

    
    @task
    def write_postgres(summary):
        try:
            hook = PostgresHook(postgres_conn_id="postgres")

            result = hook.get_first(
                "SELECT current_database(), current_user;"
            )

            logger.info("Connected to PostgreSQL: %s", result)

        except Exception:
            logger.exception("Failed to connect to or query PostgreSQL")
            raise
        

    # Connect the tasks here.
    orders = extract_orders()
    summary = calculate_summary(orders)
    write_postgres(summary)

daily_order_summary()