from fastapi.testclient import TestClient
from main import app

def test_health_return_ok():
    client = TestClient(app)

    response = client.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status":"ok"}

def test_instance_return_configured_name(monkeypatch):
        monkeypatch.setenv("INSTANCE_NAME","api-dev")
        client = TestClient(app)

        response = client.get("/instance")

        assert response.status_code == 200
        assert response.json() == {"instance": "api-dev"}