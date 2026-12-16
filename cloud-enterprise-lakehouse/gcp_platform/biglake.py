"""Expose a verified committed Gold orders Parquet file through a BigLake connection."""
import argparse
import json
import re
from decimal import Decimal
from enterprise.bigquery_load import PROJECT,DATASET,read_committed_export
from enterprise.cloud_snapshot import PREFIX_PATTERN


def create(client,project,dataset,table,connection_region,connection_id,bucket,prefix,manifest):
    if not PROJECT.fullmatch(project) or not all(DATASET.fullmatch(n) for n in (dataset,table,connection_id)) or not re.fullmatch(r'[A-Za-z0-9-]+',connection_region) or not re.fullmatch(r'[a-z0-9][a-z0-9._-]+[a-z0-9]',bucket) or not PREFIX_PATTERN.fullmatch(prefix):
        raise ValueError('Invalid BigLake identifier')
    paths=manifest['tables']['fact_orders']['files']
    if paths!=['fact_orders/part-000000.parquet']:
        raise ValueError('Expected exact portable orders Parquet path')
    target=f'{project}.{dataset}.{table}'
    uri=f'gs://{bucket}/{prefix}/{paths[0]}'
    connection=f'{project}.{connection_region}.{connection_id}'
    ddl=f"CREATE EXTERNAL TABLE `{target}` WITH CONNECTION `{connection}` OPTIONS (format='PARQUET', uris=['{uri}'])"
    client.query(ddl).result()
    actual=next(iter(client.query(f'SELECT COUNT(*) AS rows FROM `{target}`').result())).rows
    if actual!=manifest['tables']['fact_orders']['rows']:raise RuntimeError('BigLake row count mismatch')
    records=client.query(f'SELECT currency,COUNT(*) AS orders,SUM(net_amount) AS revenue FROM `{target}` WHERE NOT is_cancelled GROUP BY currency').result()
    observed={r.currency:(r.orders,Decimal(str(r.revenue))) for r in records}
    expected={r['currency']:(r['orders'],Decimal(r['booked_revenue'])) for r in manifest['booked_summary']}
    if observed!=expected:raise RuntimeError('BigLake booked totals mismatch')
    return {'table':target,'rows':actual,'reconciled':True}


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('project','dataset','table','connection-region','connection-id','bucket','prefix','location'):p.add_argument('--'+name,required=True)
    p.add_argument('--confirm-create',action='store_true')
    a=p.parse_args()
    if not a.confirm_create:p.error('Explicit consent required; external queries may incur charges')
    if not PREFIX_PATTERN.fullmatch(a.prefix):p.error('Invalid prefix')
    from google.cloud import bigquery,storage
    from enterprise.cloud_snapshot import GCSStore,verify
    store=GCSStore(storage.Client(project=a.project).bucket(a.bucket))
    verify(store,a.prefix)
    manifest=read_committed_export(store,a.prefix)
    print(json.dumps(create(bigquery.Client(project=a.project,location=a.location),a.project,a.dataset,a.table,a.connection_region,a.connection_id,a.bucket,a.prefix,manifest),indent=2))
