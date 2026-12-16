"""Verify a committed canonical migration and load a new BigQuery table."""
import argparse
from decimal import Decimal
import json
import re
import tempfile
from pathlib import Path
from enterprise.cloud_snapshot import MANIFEST, PREFIX_PATTERN, check_manifest, fingerprint, verify
from enterprise.bigquery_load import PROJECT, DATASET


def read_migration(store,prefix):
    with tempfile.TemporaryDirectory() as folder:
        path=Path(folder)/'object'
        store.get(prefix+'/'+MANIFEST,path)
        commit=json.loads(path.read_text())
        check_manifest(commit)
        if commit.get('prefix')!=prefix or {x['path'] for x in commit['files']}!={'orders.parquet','migration.json'}:
            raise ValueError('Expected a canonical committed migration')
        files={x.pop('path'):x for x in commit['files']}
        store.get(prefix+'/migration.json',path)
        if fingerprint(path)!=files['migration.json']:
            raise ValueError('Migration manifest mismatch')
        manifest=json.loads(path.read_text())
        if manifest.get('format')!=1 or not manifest.get('local_reconciled') or manifest.get('parquet')!=files['orders.parquet'] or type(manifest.get('rows')) is not int or manifest['rows']<0:
            raise ValueError('Invalid migration')
        return manifest


def load(client,bucket,prefix,project,dataset,table,manifest):
    from google.cloud import bigquery
    from google.api_core.exceptions import NotFound
    if not PROJECT.fullmatch(project) or not DATASET.fullmatch(dataset) or not DATASET.fullmatch(table) or not PREFIX_PATTERN.fullmatch(prefix) or not re.fullmatch(r'[a-z0-9][a-z0-9._-]+[a-z0-9]',bucket):
        raise ValueError('Invalid target or prefix')
    target=f'{project}.{dataset}.{table}'
    try:
        client.get_table(target)
    except NotFound:
        pass
    else:
        raise ValueError('Table exists: choose a new destination')
    config=bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.PARQUET,
        write_disposition=bigquery.WriteDisposition.WRITE_EMPTY,
        time_partitioning=bigquery.TimePartitioning(field='order_timestamp'),
        clustering_fields=['currency','order_id'],
    )
    client.load_table_from_uri(f'gs://{bucket}/{prefix}/orders.parquet',target,job_config=config).result()
    actual_rows=client.get_table(target).num_rows
    if actual_rows != manifest['rows']:
        raise RuntimeError('BigQuery row count differs from source')
    q=f'SELECT currency, COUNT(*) AS orders, SUM(net_amount) AS revenue FROM `{target}` WHERE NOT is_cancelled GROUP BY currency'
    actual={r.currency:(r.orders,Decimal(str(r.revenue))) for r in client.query(q).result()}
    expected={r['currency']:(r['orders'],Decimal(r['revenue'])) for r in manifest['booked_summary']}
    if actual!=expected: raise RuntimeError('BigQuery booked totals differ from source')
    return {'table':target,'rows':actual_rows,'reconciled':True,'partition':'order_timestamp','clustering':['currency','order_id']}


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    for name in ('project','dataset','table','bucket','prefix','location'):
        p.add_argument('--'+name,required=True)
    p.add_argument('--confirm-load',action='store_true')
    a=p.parse_args()
    if not a.confirm_load: p.error('Explicit cloud load consent required; charges may apply')
    from google.cloud import bigquery, storage
    from enterprise.cloud_snapshot import GCSStore
    if not PREFIX_PATTERN.fullmatch(a.prefix): p.error('Invalid prefix')
    store=GCSStore(storage.Client(project=a.project).bucket(a.bucket))
    verify(store,a.prefix)
    print(json.dumps(load(bigquery.Client(project=a.project,location=a.location),a.bucket,a.prefix,a.project,a.dataset,a.table,read_migration(store,a.prefix)),indent=2))
