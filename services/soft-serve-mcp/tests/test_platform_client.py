from unittest.mock import Mock

import pytest
import requests

import platform_client


def test_list_pipelines_uses_default_api_url(monkeypatch):
    monkeypatch.delenv("SOFT_SERVE_API_URL", raising=False)
    response = Mock()
    response.json.return_value = {"pipelines": [{"name": "orders"}]}
    get = Mock(return_value=response)
    monkeypatch.setattr(platform_client.requests, "get", get)

    assert platform_client.list_pipelines() == {"pipelines": [{"name": "orders"}]}
    get.assert_called_once_with("http://127.0.0.1:8003/api/v1/pipelines", timeout=10.0)
    response.raise_for_status.assert_called_once()


def test_list_pipelines_uses_configured_url(monkeypatch):
    monkeypatch.setenv("SOFT_SERVE_API_URL", "http://platform-api:8000/")
    response = Mock()
    get = Mock(return_value=response)
    monkeypatch.setattr(platform_client.requests, "get", get)

    platform_client.list_pipelines()

    get.assert_called_once_with("http://platform-api:8000/api/v1/pipelines", timeout=10.0)


def test_list_pipelines_propagates_http_failure(monkeypatch):
    response = Mock()
    response.raise_for_status.side_effect = requests.HTTPError("API unavailable")
    monkeypatch.setattr(platform_client.requests, "get", Mock(return_value=response))

    with pytest.raises(requests.HTTPError, match="API unavailable"):
        platform_client.list_pipelines()

    response.json.assert_not_called()
