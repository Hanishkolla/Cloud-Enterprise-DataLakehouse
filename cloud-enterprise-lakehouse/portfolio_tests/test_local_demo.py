import csv, sqlite3
from fastapi.testclient import TestClient
from backend.app.main import app
from scripts.local_demo import build, query, cents
from datasets.generator.generate import generate
import pytest

@pytest.fixture
def demo(tmp_path,monkeypatch):
    source=tmp_path/'source'; target=tmp_path/'demo.sqlite'
    generate(source,300,60,20,100,42); build(source,target)
    monkeypatch.setenv('LOCAL_DEMO_DB',str(target)); monkeypatch.setenv('PORTFOLIO_ADMIN_TOKEN','z'*40)
    return source,target

def test_reports(demo):
    source,target=demo
    with (source/'orders.csv').open() as f:
        expected=sum(cents(r['order_amount']) for r in csv.DictReader(f) if r['order_status']!='CANCELLED')
    client=TestClient(app); headers={'Authorization':'Bearer '+'z'*40}
    for name in ('executive','sales','customers','operations','observability'):
        response=client.get('/api/reports/'+name,headers=headers); assert response.status_code==200; assert response.json()['rows']; assert response.json()['mode']=='sqlite_demo'
    assert round(client.get('/api/reports/executive',headers=headers).json()['rows'][0][2]*100)==expected
    for question in ('total revenue','profit','customer count','delivery late rate','payment failures'):
        assert client.post('/api/copilot',headers=headers,json={'question':question}).status_code==200
    assert client.get('/api/reports/executive').status_code==401

def test_atomic_rebuild(demo):
    source,target=demo; before=query(target,'executive'); build(source,target); assert query(target,'executive')==before
    (source/'payments.csv').write_text('payment_id,order_id,payment_amount,payment_status\nP,missing,1,FAILED\n')
    with pytest.raises(sqlite3.IntegrityError): build(source,target)
    assert query(target,'executive')==before

def test_demo_page():
    response=TestClient(app).get('/demo'); assert response.status_code==200; assert 'Local SQLite demonstration' in response.text
