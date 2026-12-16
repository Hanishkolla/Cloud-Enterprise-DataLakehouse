import csv
import pytest
from enterprise.stream import materialize
from enterprise.configure import configure
from enterprise.pipeline import commands

def test_snapshot(tmp_path):
    p=tmp_path/'orders.csv'; row={'order_id':'1','amount':'20'}
    materialize([row,row],p,list(row),1)
    with p.open() as f: assert list(csv.DictReader(f))==[row]
    with pytest.raises(ValueError): materialize([row],p,list(row),2)
    assert p.exists()
    with pytest.raises(ValueError): materialize([row,dict(row,amount='21')],p,list(row),1)

def test_config(tmp_path):
    p=tmp_path/'env'; configure(p); old=p.read_text()
    assert 'COPILOT_DSN=postgresql://portfolio_reader:' in old
    with pytest.raises(FileExistsError): configure(p)
    assert p.read_text()==old

def test_stage_order():
    names=[n for n,c in commands('data/source')]
    assert names.index('kafka')<names.index('lakehouse')<names.index('spark')<names.index('warehouse')<names.index('dbt')

def test_publish(tmp_path):
    from enterprise.publish import publish
    with pytest.raises(ValueError): publish(tmp_path,lambda p,k:None,'snapshot')
    log=tmp_path/'gold'/'orders'/'_delta_log'; log.mkdir(parents=True); (log/'000.json').write_text('{}')
    calls=[]
    assert publish(tmp_path,lambda p,k:calls.append(k),'snapshot')==1
    assert calls==['snapshot/gold/orders/_delta_log/000.json']
