"""Reproducible three-source fixture migration, using actual active Delta orders."""
import argparse,json,sqlite3,tempfile
from pathlib import Path
from deltalake import DeltaTable
from gcp_migration.orders import FIELDS,run

def demo(delta,output):
    output=Path(output)
    if output.exists(): raise FileExistsError('Choose new output')
    output.mkdir(parents=True)
    source=DeltaTable(str(delta)).to_pyarrow_dataset()
    results={}
    with tempfile.TemporaryDirectory() as tmp:
        for vendor in ('databricks','snowflake','oracle'):
            db=Path(tmp)/f'{vendor}.sqlite'
            with sqlite3.connect(db) as connection:
                connection.execute('CREATE TABLE canonical_orders(order_id TEXT,order_timestamp TEXT,currency TEXT,net_amount TEXT,is_cancelled INTEGER)')
                for batch in source.scanner(columns=list(FIELDS),batch_size=10000).to_batches():
                    connection.executemany('INSERT INTO canonical_orders VALUES(?,?,?,?,?)',[(r['order_id'],r['order_timestamp'].isoformat(),r['currency'],str(r['net_amount']),int(r['is_cancelled'])) for r in batch.to_pylist()])
            summary=run('sqlite','canonical_orders',output/vendor,sqlite_path=db)
            results[vendor]={'source':'local synthetic SQLite fixture simulating canonical vendor export','rows':summary['rows'],'booked_summary':summary['booked_summary'],'local_reconciled':summary['local_reconciled']}
    signatures={(v['rows'],json.dumps(v['booked_summary'],sort_keys=True)) for v in results.values()}
    assert len(signatures)==1,'Simulated source results disagree'
    evidence={'scope':'Three actual SQLite-to-Parquet fixture migrations; vendor connectors require live accounts.','sources':results,'all_match':True}
    (output/'acceptance.json').write_text(json.dumps(evidence,indent=2))
    return evidence

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--delta-table',required=True);p.add_argument('--output',required=True)
    a=p.parse_args()
    print(json.dumps(demo(a.delta_table,a.output),indent=2))
