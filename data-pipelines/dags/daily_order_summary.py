from airflow.sdk import dag, task
import requests


@dag(
    dag_id="daily_order_summary",
    schedule=None,
    catchup=False,
)
def daily_order_summary():

    @task
    def extract_orders():
        response = requests.get('http://pipeline-api-gitops-dev-pipeline-status-api.gitops-dev.svc.cluster.local:8000/orders')
        orders = response.json()
        print(f'order = {orders}')
        return orders
        

    @task
    def calculate_summary(orders):
        # Your code here
        pass

    @task
    def print_summary(summary):
        # Your code here
        pass

    # Connect the tasks here.
    orders = extract_orders()
    summary = calculate_summary(orders)
    print_summary(summary)
daily_order_summary()