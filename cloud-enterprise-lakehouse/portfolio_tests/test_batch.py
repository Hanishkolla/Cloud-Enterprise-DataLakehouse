import sqlite3
from lineage.graph import edges,impact
from data_quality.engine import evaluate
from warehouse.load import TABLES

def test_impact():
    assert 'gold.fact_returns' in impact(edges(),'source.orders')
    assert 'spark.daily_sales' in impact(edges(),'source.products')
def test_cycle():
    assert impact([('a','b'),('b','a')],'a')==['b']
def test_manifest():
    m={'sources':{'s':{'resource_type':'source','source_name':'gold','name':'fact_orders'}},'nodes':{'m':{'resource_type':'model','depends_on':{'nodes':['s']}}}}
    assert 'm' in impact(edges(m),'source.orders')
def test_quality():
    c=sqlite3.connect(':memory:'); c.execute('create table t (x int)'); c.executemany('insert into t values (?)',[(1,),(-1,)])
    r=evaluate(c,[{'id':'x','table':'t','predicate':'x < 0','max_failures':0}])[0]
    assert r['failed']==1 and r['score']==50 and not r['passed']
def test_empty():
    c=sqlite3.connect(':memory:'); c.execute('create table t (x int)')
    assert evaluate(c,[{'id':'x','table':'t','predicate':'x < 0','max_failures':0}])[0]['score'] is None
def test_tables():
    assert len(set(TABLES))==8
