import json,sys
import pytest
from monitoring.runner import run_stage
from ingestion.kafka_spool import land
from ai_engine.copilot import intent
from forecasting.engine import analyze
import pandas as pd

def test_retry(tmp_path):
    p=tmp_path/'history'; marker=tmp_path/'marker'
    code=f'from pathlib import Path; p=Path({str(marker)!r}); existed=p.exists(); p.touch(); raise SystemExit(0 if existed else 1)'
    run_stage('test',[sys.executable,'-c',code],p,retries=1,delay=0)
    assert [json.loads(x)['status'] for x in p.read_text().splitlines()]==['failed','success']
def test_terminal_failure(tmp_path):
    with pytest.raises(RuntimeError): run_stage('bad',[sys.executable,'-c','raise SystemExit(1)'],tmp_path/'history',retries=0)
def test_kafka(tmp_path):
    a=land(tmp_path,'orders',0,1,b'{"id":1}'); assert a==land(tmp_path,'orders',0,1,b'{"id":1}'); assert json.loads(a.read_text())=={'id':1}
    assert 'dead_letter' in str(land(tmp_path,'orders',0,2,b'bad'))
def test_intents():
    assert intent('total revenue')=='revenue'
    for q in ['drop revenue','why revenue decreased','revenue and profit','revenue by month']:
        with pytest.raises(ValueError): intent(q)
def test_forecast():
    f=pd.DataFrame({'day':pd.date_range('2025-01-01',periods=60),'currency':'INR','revenue':[100+i%7 for i in range(60)]})
    r=analyze(f)[0]; assert r['train_days']+r['test_days']==60; assert len(r['forecast'])==7; assert r['weekly_mae']==0
