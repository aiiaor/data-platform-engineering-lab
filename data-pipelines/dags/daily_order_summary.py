from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
import requests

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
    def write_popstgres(summary):
        hook = PostgresHook(postgres_conn_id="postgres")
        result = hook.get_first(
        "SELECT current_database(), current_user;"
        )

        print(f"Connected to database: {result}")
        

    # Connect the tasks here.
    orders = extract_orders()
    summary = calculate_summary(orders)
    write_popstgres(summary)

daily_order_summary()