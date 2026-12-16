"""Materialize a version-pinned active Delta orders table as actual Apache Iceberg."""
import argparse
import json
from pathlib import Path

def convert(delta_path, output):
    from deltalake import DeltaTable
    from pyiceberg.catalog import load_catalog
    from pyiceberg.transforms import MonthTransform
    import duckdb
    output=Path(output).resolve()
    if output.exists(): raise FileExistsError('Choose a new Iceberg catalog directory')
    delta=DeltaTable(str(delta_path))
    version=delta.version()
    if delta.count()>1000000:
        raise ValueError("Local verification is limited to 1 million rows; use a distributed scan for larger snapshots")
    dataset=delta.to_pyarrow_dataset()
    output.mkdir(parents=True)
    catalog=load_catalog('local',type='sql',uri=f'sqlite:///{output / "catalog.sqlite"}',warehouse=(output/'warehouse').as_uri())
    catalog.create_namespace('gold')
    table=catalog.create_table('gold.fact_orders',schema=dataset.schema)
    with table.update_spec() as spec:
        spec.add_field('order_timestamp',MonthTransform(),'order_month')
    # An actual Iceberg append writes data files, manifests and metadata through its catalog.
    # Each bounded batch is committed separately; the directory is usable only after acceptance.
    for batch in dataset.scanner(batch_size=50000).to_batches():
        import pyarrow as pa
        if batch.num_rows: table.append(pa.Table.from_batches([batch]))
    table=catalog.load_table('gold.fact_orders')
    # This validation is deliberately bounded to the portfolio-scale sample.
    with duckdb.connect(':memory:') as con:
        con.register('source_orders',dataset.to_table())
        con.register('iceberg_orders',table.scan().to_arrow())
        checks={}
        for name in ('source_orders','iceberg_orders'):
            count,distinct=con.execute(f'SELECT count(*),count(DISTINCT order_id) FROM {name}').fetchone()
            totals=[{'currency':r[0],'orders':r[1],'revenue':str(r[2])} for r in con.execute(f'SELECT currency,count(*),sum(net_amount) FROM {name} WHERE NOT is_cancelled GROUP BY currency ORDER BY currency').fetchall()]
            checks[name]={'rows':count,'distinct_orders':distinct,'booked_summary':totals}
        # Multiset comparison, not only an aggregate match.
        differing=con.execute('SELECT count(*) FROM ((SELECT * FROM source_orders EXCEPT ALL SELECT * FROM iceberg_orders) UNION ALL (SELECT * FROM iceberg_orders EXCEPT ALL SELECT * FROM source_orders))').fetchone()[0]
    if differing or checks['source_orders']!=checks['iceberg_orders'] or DeltaTable(str(delta_path)).version()!=version:
        raise RuntimeError('Iceberg snapshot mismatch or Delta source changed')
    result={'delta_version':version,'iceberg_snapshot_id':table.current_snapshot().snapshot_id if table.current_snapshot() else None,'partition_spec':str(table.spec()),'rows':checks['iceberg_orders']['rows'],'booked_summary':checks['iceberg_orders']['booked_summary'],'row_differences':differing,'reconciled':True}
    (output/'acceptance.json').write_text(json.dumps(result,indent=2))
    return result

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--delta-table',default='data/lake/gold/fact_orders')
    p.add_argument('--output',required=True)
    a=p.parse_args()
    print(json.dumps(convert(a.delta_table,a.output),indent=2))
