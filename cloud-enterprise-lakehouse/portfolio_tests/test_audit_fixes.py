import json, pytest
from fastapi.testclient import TestClient
from backend.app.main import app
from ingestion.kafka_spool import land
from monitoring.runner import run_stage
from data_quality.engine import evaluate

def test_duplicate_tokens(monkeypatch):
    for role in ('ADMIN','ANALYST'): monkeypatch.setenv('PORTFOLIO_'+role+'_TOKEN','x'*40)
    assert TestClient(app).get('/api/lineage',headers={'Authorization':'Bearer '+'x'*40}).status_code==401

def test_partial_job_history(monkeypatch,tmp_path):
    monkeypatch.chdir(tmp_path); monkeypatch.setenv('PORTFOLIO_ENGINEER_TOKEN','e'*40)
    p=tmp_path/'data/monitoring/jobs.jsonl'; p.parent.mkdir(parents=True)
    p.write_text('{"status":"success","error":"secret"}\n[]\n{')
    r=TestClient(app).get('/api/jobs',headers={'Authorization':'Bearer '+'e'*40})
    assert r.status_code==200 and r.json()=={'jobs':[{'status':'success'}],'skipped_invalid_records':2}

def test_kafka_invalid_coordinates(tmp_path):
    with pytest.raises(ValueError): land(tmp_path,'orders','../escape',0,b'{}')
    assert 'dead_letter' in str(land(tmp_path,'orders',0,0,b'[]'))

def test_negative_retries(tmp_path):
    with pytest.raises(ValueError): run_stage('bad',[],tmp_path/'log',retries=-1)

def test_invalid_quality_identifier():
    with pytest.raises(ValueError): evaluate(None,[{'table':'bad;drop','predicate':'1=1'}])
