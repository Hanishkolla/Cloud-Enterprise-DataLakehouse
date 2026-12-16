"""Actual offline end-to-end Gold export and checksummed file-store verification."""
import argparse
import json
import shutil
import tempfile
import uuid
from importlib.metadata import version
from pathlib import Path

from enterprise.bigquery_load import read_committed_export
from enterprise.cloud_snapshot import publish, verify
from enterprise.gold_export import export
from warehouse.load import TABLES


class LocalStore:
    """A local filesystem stand-in, not a cloud service or emulator."""
    def __init__(self, root):
        self.root = Path(root)
    def put(self, path, key):
        destination = self.root / key
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, destination)
    def get(self, key, path):
        shutil.copyfile(self.root / key, path)


def run(lake, acceptance):
    from deltalake import DeltaTable
    import duckdb
    lake = Path(lake)
    baseline = json.loads(Path(acceptance).read_text(encoding='utf-8'))
    if not all(baseline['checks'].values()):
        raise ValueError('Baseline acceptance checks must already pass')
    with tempfile.TemporaryDirectory() as folder:
        folder = Path(folder)
        source = folder/'portable'
        export(lake, source)
        store = LocalStore(folder/'transfer')
        prefix = 'lakehouse-snapshots/' + uuid.uuid4().hex
        publish(source, store, prefix)
        checked = verify(store, prefix)
        manifest = read_committed_export(store, prefix)
        with duckdb.connect(':memory:') as conn:
            for name in TABLES:
                files = [str(store.root/prefix/f) for f in manifest['tables'][name]['files']]
                count = conn.execute('SELECT count(*) FROM read_parquet(?)',[files]).fetchone()[0]
                if count != manifest['tables'][name]['rows'] or count != DeltaTable(str(lake/'gold'/name)).count():
                    raise RuntimeError('Table row count mismatch: '+name)
        revenue = {item['currency']:item['booked_revenue'] for item in manifest['booked_summary']}
        if revenue != baseline['booked_revenue_by_currency'] or sum(item['orders'] for item in manifest['booked_summary']) != baseline['booked_orders']:
            raise RuntimeError('Export totals differ from the cross-engine acceptance result')
        return {'scope':'Actual local Delta to Parquet export, filesystem transfer, checksum verification and DuckDB reconciliation. Cloud SDK calls are unit-tested, not live cloud requests.',
                'sdk_versions':{name:version(name) for name in ['boto3','azure-identity','azure-storage-blob','google-cloud-storage','google-cloud-bigquery']},
                'tables':{name:info['rows'] for name,info in manifest['tables'].items()},
                'booked_summary':manifest['booked_summary'],'transfer':checked,'matches_previous_postgresql_spark_dbt':True}


if __name__ == '__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--lake',default='data/lake')
    p.add_argument('--acceptance',default='data/monitoring/acceptance.json')
    args=p.parse_args()
    print(json.dumps(run(args.lake,args.acceptance),indent=2))
