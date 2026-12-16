import json
from datetime import datetime,timezone
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock
import sqlite3
import pytest

from gcp_migration.orders import normalize,select_sql,run
from gcp_migration.bigquery_orders import load,read_migration
from gcp_platform.pubsub_stream import pull_once,land,canonical_event
from gcp_platform.lineage import event,submit
from gcp_ai.retrieval import retrieve
from enterprise.cloud_snapshot import publish
from scripts.verify_portability import LocalStore

PREFIX='lakehouse-snapshots/'+'f'*32

@pytest.mark.parametrize('provider',['databricks','snowflake','oracle','cloudsql','alloydb','sqlite'])
def test_query_contract(provider):
    sql=select_sql(provider,'sales.canonical_orders')
    assert sql.startswith('SELECT ') and 'FROM ' in sql and ';' not in sql
    with pytest.raises(ValueError):select_sql(provider,'orders;delete')


@pytest.mark.parametrize('amount',[0.1,'0.123','NaN','10000000000000000',None])
def test_invalid_amount(amount):
    with pytest.raises(ValueError):normalize(('1','2026-01-01T00:00:00Z','INR',amount,False))


def test_time_zone():
    row=normalize(('1','2026-01-01T05:30:00+05:30','INR','100.25',0))
    assert row['order_timestamp']==datetime(2026,1,1,tzinfo=timezone.utc)
    assert row['net_amount']==Decimal('100.25')
    with pytest.raises(ValueError):normalize(('1','2026-01-01T00:00:00','INR','5',0))


def fixture(path,duplicate=False):
    with sqlite3.connect(path) as c:
        c.execute('CREATE TABLE orders(order_id TEXT,order_timestamp TEXT,currency TEXT,net_amount TEXT,is_cancelled INT)')
        rows=[('a','2026-01-01T00:00:00Z','INR','12.15',0),('b','2026-01-02T00:00:00Z','INR','9.44',1),('c','2026-01-01T00:00:00Z','USD','2.05',0)]
        c.executemany('INSERT INTO orders VALUES(?,?,?,?,?)',rows+([rows[0]] if duplicate else []))


def test_real_local_migration(tmp_path):
    db=tmp_path/'source.sqlite';fixture(db)
    result=run('sqlite','orders',tmp_path/'export',sqlite_path=db)
    assert result['rows']==3
    assert result['booked_summary']==[{'currency':'INR','orders':1,'revenue':'12.15'},{'currency':'USD','orders':1,'revenue':'2.05'}]
    store=LocalStore(tmp_path/'remote')
    publish(tmp_path/'export',store,PREFIX)
    assert read_migration(store,PREFIX)==result


def test_duplicate_no_commit(tmp_path):
    db=tmp_path/'source.sqlite';fixture(db,True)
    with pytest.raises(ValueError,match='Duplicate'):
        run('sqlite','orders',tmp_path/'failed',sqlite_path=db)
    assert not (tmp_path/'failed').exists()


def test_bigquery_partition_and_reconcile():
    pytest.importorskip('google.cloud.bigquery')
    from google.api_core.exceptions import NotFound
    client=MagicMock()
    client.get_table.side_effect=[NotFound('missing'),SimpleNamespace(num_rows=3)]
    client.query.return_value.result.return_value=[SimpleNamespace(currency='INR',orders=2,revenue=Decimal('15.00'))]
    result=load(client,'test-bucket',PREFIX,'test-project','gold','orders',{'rows':3,'booked_summary':[{'currency':'INR','orders':2,'revenue':'15.00'}]})
    assert result['reconciled']
    config=client.load_table_from_uri.call_args.kwargs['job_config']
    assert config.time_partitioning.field=='order_timestamp'
    assert config.clustering_fields==['currency','order_id'] and config.write_disposition=='WRITE_EMPTY'


def message(event_id='e1',payload=None):
    obj={'event_id':event_id,'order_id':'o1','payload':payload or {'status':'booked'}}
    return SimpleNamespace(ack_id='ack-'+event_id,message=SimpleNamespace(data=canonical_event(obj),attributes={'event_id':event_id}))


def test_pubsub_ack_after_commit(tmp_path):
    pytest.importorskip('google.cloud.pubsub_v1')
    client=MagicMock()
    client.pull.return_value.received_messages=[message(),message()]
    db=tmp_path/'events.sqlite'
    def ack(**kwargs):
        with sqlite3.connect(db) as conn:assert conn.execute('SELECT count(*) FROM events').fetchone()[0]==1
    client.acknowledge.side_effect=ack
    result=pull_once(client,'subscription',db)
    assert result=={'received':2,'inserted':1}
    assert client.acknowledge.called


def test_pubsub_conflict_rollback(tmp_path):
    pytest.importorskip('google.cloud.pubsub_v1')
    db=tmp_path/'events.sqlite'
    client=MagicMock();client.pull.return_value.received_messages=[message(),message(payload={'status':'different'})]
    with pytest.raises(ValueError,match='Conflicting'):pull_once(client,'sub',db)
    client.acknowledge.assert_not_called()
    with sqlite3.connect(db) as conn:assert conn.execute('SELECT count(*) FROM events').fetchone()[0]==0


def test_lineage_requires_verified_report():
    with pytest.raises(ValueError):event({'reconciled':False},'a','b','c','d')
    payload=event({'reconciled':True},'sqlite','orders','file','orders.parquet')
    assert payload['eventType']=='COMPLETE'
    pytest.importorskip('google.cloud.datacatalog_lineage_v1')
    client=MagicMock()
    submit(client,'project','us',payload)
    request=client.process_open_lineage_run_event.call_args.kwargs['request']
    assert request.parent=='projects/project/locations/us'
    assert request.request_id==payload['run']['runId']


def test_rag_retrieval():
    results=retrieve('booked revenue orders')
    assert results and results[0]['source'].startswith('docs/')
    assert retrieve('zzxqvvvzyzz')==[]


def test_biglake_contract():
    from gcp_platform.biglake import create
    client=MagicMock()
    client.query.return_value.result.side_effect=[[],[SimpleNamespace(rows=3)],[SimpleNamespace(currency='INR',orders=2,revenue=Decimal('15.00'))]]
    manifest={'tables':{'fact_orders':{'files':['fact_orders/part-000000.parquet'],'rows':3}},'booked_summary':[{'currency':'INR','orders':2,'booked_revenue':'15.00'}]}
    result=create(client,'test-project','gold','orders_ext','us','connection','test-bucket',PREFIX,manifest)
    assert result['reconciled']
    ddl=client.query.call_args_list[0].args[0]
    assert 'WITH CONNECTION' in ddl and 'CREATE EXTERNAL TABLE' in ddl and '/_delta_log/' not in ddl


def test_actual_iceberg_conversion(tmp_path):
    pytest.importorskip('pyiceberg')
    import pyarrow as pa
    from deltalake import write_deltalake
    from gcp_platform.iceberg import convert
    schema=pa.schema([('order_id',pa.string()),('order_timestamp',pa.timestamp('us',tz='UTC')),('currency',pa.string()),('net_amount',pa.decimal128(18,2)),('is_cancelled',pa.bool_())])
    rows=[dict(order_id='a',order_timestamp=datetime(2026,1,1,tzinfo=timezone.utc),currency='INR',net_amount=Decimal('10.50'),is_cancelled=False),dict(order_id='b',order_timestamp=datetime(2026,2,1,tzinfo=timezone.utc),currency='INR',net_amount=Decimal('5.00'),is_cancelled=True)]
    write_deltalake(str(tmp_path/'delta'),pa.Table.from_pylist(rows,schema=schema))
    result=convert(tmp_path/'delta',tmp_path/'iceberg')
    assert result['rows']==2 and result['row_differences']==0 and result['booked_summary']==[{'currency':'INR','orders':1,'revenue':'10.50'}]
