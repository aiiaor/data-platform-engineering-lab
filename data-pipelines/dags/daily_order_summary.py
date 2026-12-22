from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
import requests
import logging
from datetime import date
from psycopg2.extras import execute_values
from contextlib import closing


logger = logging.getLogger(__name__)

def summarize_orders(orders):
    total_order_summary = {}

    for order in orders:
        restaurant = order["restaurant"]
        total_order_summary[restaurant] = total_order_summary.get(restaurant, 0) + order["amount"]

    return total_order_summary

def format_order(total_order_summary):
    output = []
    for name,total in total_order_summary.items():
        output.append(
            (
                date.today(),
                name,
                total
            )
        )
    return output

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
        total_sales = summarize_orders(orders)
        total_sales_formatted = format_order(total_sales)
        return total_sales_formatted

    
    @task
    def write_postgres(summary):

        hook = PostgresHook(postgres_conn_id="postgres")

        sql =  """
                            INSERT INTO restaurant_sales_summary
                                (report_date, restaurant, total_amount)
                            VALUES %s
                            ON CONFLICT (report_date, restaurant)
                            DO UPDATE SET
                                total_amount = EXCLUDED.total_amount,
                                updated_at = now();
                        """

        with closing(hook.get_conn()) as conn:
            with conn:
                with conn.cursor() as cursor:
                    execute_values(cursor,sql,summary,page_size=len(summary))

   

    # Connect the tasks here.
    orders = extract_orders()
    summary = calculate_summary(orders)
    write_postgres(summary)


daily_order_summary()