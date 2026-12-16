from fastapi.testclient import TestClient
from backend.app.main import app

client = TestClient(app)


def test_health_endpoint():
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"


def test_readiness_endpoint():
    response = client.get("/ready")
    assert response.status_code == 200
    assert response.json()["status"] == "ready"


def test_openapi_is_available():
    response = client.get("/openapi.json")
    assert response.status_code == 200
    assert response.json()["info"]["title"] == "Enterprise AI-Powered Lakehouse API"


def test_readiness_unavailable_warehouse(monkeypatch):
    import psycopg
    monkeypatch.setenv("COPILOT_DSN", "postgresql://secret@localhost/db")
    def offline(*args, **kwargs):
        raise psycopg.OperationalError("secret connection detail")
    monkeypatch.setattr(psycopg, "connect", offline)
    response = client.get("/ready")
    assert response.status_code == 503
    assert response.json() == {"detail": "Reporting warehouse unavailable"}


def test_readiness_cloud_missing_configuration(monkeypatch):
    from backend.app.main import settings
    monkeypatch.delenv("COPILOT_DSN", raising=False)
    monkeypatch.delenv("LOCAL_DEMO_DB", raising=False)
    monkeypatch.setattr(settings, "app_env", "cloud")
    response = client.get("/ready")
    assert response.status_code == 503
