from dags.ingest_orders import format_order


def test_format_order_preserves_each_order():
    orders = [
        {"order_id": 1, "restaurant": "Restaurant A", "amount": 120},
        {"order_id": 2, "restaurant": "Restaurant B", "amount": 200},
        {"order_id": 3, "restaurant": "Restaurant A", "amount": 150},
    ]

    assert format_order(orders) == [
        (1, "Restaurant A", 120),
        (2, "Restaurant B", 200),
        (3, "Restaurant A", 150),
    ]


def test_format_order_handles_empty_orders():
    assert format_order([]) == []
