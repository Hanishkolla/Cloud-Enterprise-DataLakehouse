"""Load a committed portable Gold export into a new, empty BigQuery dataset."""
import argparse
import json
import re
import tempfile
from pathlib import Path
from decimal import Decimal

from enterprise.cloud_snapshot import MANIFEST, PREFIX_PATTERN, check_manifest, fingerprint
from warehouse.load import TABLES

PROJECT = re.compile(r'^[a-z][a-z0-9-]{4,28}[a-z0-9]$')
DATASET = re.compile(r'^[A-Za-z_][A-Za-z0-9_]{0,1023}$')


def validate_export(manifest, objects):
    if manifest.get('format') != 1 or set(manifest.get('tables', {})) != set(TABLES):
        raise ValueError('Gold export must include exactly all eight tables')
    for name, info in manifest['tables'].items():
        paths = info.get('files')
        if not isinstance(paths,list) or not paths or len(set(paths)) != len(paths):
            raise ValueError('Invalid file list for ' + name)
        if type(info.get('rows')) is not int or info['rows'] < 0 or type(info.get('delta_version')) is not int or info['delta_version'] < 0:
            raise ValueError('Invalid row/version information for ' + name)
        if any(not re.fullmatch(re.escape(name) + r'/part-[0-9]{6}\.parquet', p) or p not in objects for p in paths):
            raise ValueError('Unexpected or missing Parquet path for ' + name)
    summary = manifest.get('booked_summary')
    if not isinstance(summary,list) or len({v['currency'] for v in summary}) != len(summary):
        raise ValueError('Invalid booked summary')
    for item in summary:
        if not isinstance(item['currency'], str) or type(item['orders']) is not int or item['orders'] < 0 or not Decimal(item['booked_revenue']).is_finite():
            raise ValueError('Invalid booked summary entry')
    if objects != {'gold-export.json'} | {p for info in manifest['tables'].values() for p in info['files']}:
        raise ValueError('Unlisted files in export')


def read_committed_export(store, prefix):
    with tempfile.TemporaryDirectory() as folder:
        path = Path(folder)/'manifest'
        store.get(prefix+'/'+MANIFEST, path)
        commit = json.loads(path.read_text(encoding='utf-8'))
        check_manifest(commit)
        if commit.get('prefix') != prefix:
            raise ValueError('Manifest refers to a different prefix')
        objects = {entry['path']:entry for entry in commit['files']}
        if 'gold-export.json' not in objects:
            raise ValueError('Publish a portable Gold export, not raw Delta transaction files')
        store.get(prefix+'/gold-export.json',path)
        entry = objects['gold-export.json']
        if fingerprint(path) != {'size':entry['size'],'sha256':entry['sha256']}:
            raise ValueError('Gold manifest checksum mismatch')
        manifest = json.loads(path.read_text(encoding='utf-8'))
        validate_export(manifest,set(objects))
        return manifest


def load(client, bucket, prefix, project, dataset, manifest):
    from google.cloud import bigquery
    if not PROJECT.fullmatch(project) or not DATASET.fullmatch(dataset) or not PREFIX_PATTERN.fullmatch(prefix):
        raise ValueError('Invalid project, dataset or prefix')
    if not re.fullmatch(r'[a-z0-9][a-z0-9._-]+[a-z0-9]',bucket):
        raise ValueError('Invalid GCS bucket name')
    # An intentionally fresh dataset avoids overwriting any existing warehouse.
    target = f'{project}.{dataset}'
    if any(client.list_tables(target)):
        raise ValueError('Destination dataset must be empty; use a new dataset for every run')
    config = bigquery.LoadJobConfig(source_format=bigquery.SourceFormat.PARQUET,
                                    write_disposition=bigquery.WriteDisposition.WRITE_EMPTY,
                                    create_disposition=bigquery.CreateDisposition.CREATE_IF_NEEDED)
    results = {}
    for table in TABLES:
        info = manifest['tables'][table]
        sources = [f'gs://{bucket}/{prefix}/{path}' for path in info['files']]
        table_config = config
        if table == 'fact_orders':
            table_config = bigquery.LoadJobConfig(source_format=bigquery.SourceFormat.PARQUET,
                write_disposition=bigquery.WriteDisposition.WRITE_EMPTY,
                create_disposition=bigquery.CreateDisposition.CREATE_IF_NEEDED,
                time_partitioning=bigquery.TimePartitioning(field='order_timestamp'),
                clustering_fields=['currency','order_id'])
        job = client.load_table_from_uri(sources, f'{target}.{table}', job_config=table_config)
        job.result()
        actual = client.get_table(f'{target}.{table}').num_rows
        if actual != info['rows']:
            raise RuntimeError(f'Row count mismatch: {table}: {actual} != {info["rows"]}')
        results[table] = actual
    # Read-only KPI verification; currencies stay separate.
    query = f'SELECT currency, COUNT(*) AS orders, SUM(net_amount) AS booked_revenue FROM `{target}.fact_orders` WHERE NOT is_cancelled GROUP BY currency ORDER BY currency'
    rows = client.query(query).result()
    summary = [{'currency':r.currency,'orders':r.orders,'booked_revenue':str(r.booked_revenue)} for r in rows]
    expected = {item['currency']:(item['orders'], Decimal(item['booked_revenue'])) for item in manifest['booked_summary']}
    actual = {item['currency']:(item['orders'], Decimal(item['booked_revenue'])) for item in summary}
    if actual != expected:
        raise RuntimeError('BigQuery booked revenue or order totals differ from the source export')
    return {'dataset':target,'rows':results,'booked_summary':summary,'reconciled':True}


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--project',required=True)
    p.add_argument('--dataset',required=True)
    p.add_argument('--bucket',required=True)
    p.add_argument('--prefix',required=True)
    p.add_argument('--location',required=True)
    p.add_argument('--confirm-load',action='store_true')
    a=p.parse_args()
    if not a.confirm_load:
        p.error('Explicit --confirm-load required; BigQuery charges may apply')
    if not PROJECT.fullmatch(a.project) or not DATASET.fullmatch(a.dataset) or not PREFIX_PATTERN.fullmatch(a.prefix):
        p.error('Invalid project, dataset or prefix')
    from google.cloud import bigquery, storage
    from enterprise.cloud_snapshot import GCSStore, verify
    store = GCSStore(storage.Client(project=a.project).bucket(a.bucket))
    # Verify all remote bytes before any warehouse mutation.
    verify(store,a.prefix)
    manifest = read_committed_export(store,a.prefix)
    result = load(bigquery.Client(project=a.project,location=a.location),a.bucket,a.prefix,a.project,a.dataset,manifest)
    print(json.dumps(result,indent=2))


if __name__ == '__main__':
    main()
