from fastapi.testclient import TestClient
from backend.app.main import app
import pytest
@pytest.fixture
def client(monkeypatch):
    monkeypatch.setenv('PORTFOLIO_ENGINEER_TOKEN','e'*40)
    monkeypatch.setenv('PORTFOLIO_ANALYST_TOKEN','a'*40)
    return TestClient(app)
def headers(c): return {'Authorization':'Bearer '+c*40}
def test_health(client): assert client.get('/health').status_code==200
def test_unauthorized(client): assert client.get('/api/lineage').status_code==401
def test_role(client): assert client.get('/api/lineage',headers=headers('a')).status_code==403
def test_lineage(client): assert 'gold.fact_orders' in client.get('/api/lineage',headers=headers('e')).json()['affected']
def test_injection(client): assert client.get('/api/reports/orders;DROP',headers=headers('a')).status_code==404
def test_copilot_reject(client): assert client.post('/api/copilot',headers=headers('a'),json={'question':'drop revenue'}).status_code==422
def test_observability_role(client): assert client.get('/api/reports/observability',headers=headers('a')).status_code==403
def test_length(client): assert client.post('/api/copilot',headers=headers('a'),json={'question':'x'*301}).status_code==422
