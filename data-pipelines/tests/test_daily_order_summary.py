from pathlib import Path
import pytest
from airflow.dag_processing.dagbag import DagBag


DAGS_FOLDER = Path(__file__).resolve().parents[1] / "dags"

from dags.daily_order_summary import summarize_orders

def test_summarize_orders_by_restaurant():
    orders = [
        {"restaurant": "Restaurant A", "amount": 120},
        {"restaurant": "Restaurant B", "amount": 200},
        {"restaurant": "Restaurant A", "amount": 150},
    ]

    assert summarize_orders(orders) == {
        "Restaurant A": 270,
        "Restaurant B": 200,
    }