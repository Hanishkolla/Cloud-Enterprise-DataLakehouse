import csv, os, stat
import pytest
from enterprise.stream import materialize
from enterprise.configure import configure
from enterprise.pipeline import commands

def test_large_stream(tmp_path):
    p=tmp_path/'orders.csv'
    materialize(({'order_id':str(i),'amount':'20'} for i in range(20000)),p,['order_id','amount'],20000)
    with p.open() as f: assert sum(1 for _ in csv.DictReader(f))==20000
    assert list(tmp_path.iterdir())==[p]

@pytest.mark.parametrize('rows,expected', [([{'order_id':'1'}],2),([{'order_id':'1'},{'order_id':'2'}],1),([{'order_id':1}],1),([None],1)])
def test_atomic_failure(tmp_path,rows,expected):
    p=tmp_path/'orders.csv'; p.write_text('original')
    with pytest.raises(ValueError): materialize(iter(rows),p,['order_id'],expected)
    assert p.read_text()=='original'
    assert list(tmp_path.iterdir())==[p]

def test_permissions(tmp_path):
    p=configure(tmp_path/'env')
    if os.name=='posix': assert stat.S_IMODE(p.stat().st_mode)==0o600

def test_scale():
    cmd=commands('data/source',1000000,7)[0][1]
    assert cmd[cmd.index('--orders')+1]=='1000000'
    assert cmd[cmd.index('--seed')+1]=='7'
    with pytest.raises(ValueError): commands('data/source',0)
