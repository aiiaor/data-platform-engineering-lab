from fastapi.testclient import TestClient

from main import app

client = TestClient(app)


def test_health_returns_ok():
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


def test_instance_returns_configured_name(monkeypatch):
    monkeypatch.setenv("INSTANCE_NAME", "api-dev")
    assert client.get("/instance").json() == {"instance": "api-dev"}


def test_orders_provide_fields_used_by_the_example_pipeline():
    response = client.get("/orders")
    assert response.status_code == 200
    orders = response.json()["orders"]
    assert len(orders) == 3
    assert all({"order_id", "restaurant", "amount"} <= order.keys() for order in orders)


def test_health_requests_are_counted_in_metrics():
    def current_count():
        metrics = client.get("/metrics").text
        line = next(line for line in metrics.splitlines() if line.startswith("health_requests_total "))
        return float(line.split()[1])

    before = current_count()
    client.get("/health")
    assert current_count() == before + 1
