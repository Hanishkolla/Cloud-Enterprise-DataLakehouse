"""Export active, version-pinned Gold snapshots as portable Parquet (not raw Delta files)."""
import argparse
import json
import os
import tempfile
from pathlib import Path
from warehouse.load import TABLES

def export(lake, output):
    from deltalake import DeltaTable
    import pyarrow.parquet as pq
    lake, output = Path(lake), Path(output)
    if output.exists():
        raise FileExistsError(f'Choose a new output directory: {output}')
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output.parent) as folder:
        root = Path(folder) / 'export'
        root.mkdir()
        tables = {}
        for name in TABLES:
            delta = DeltaTable(str(lake / 'gold' / name))
            dataset = delta.to_pyarrow_dataset()
            target = root / name
            target.mkdir()
            rows = 0
            # Consolidate small partition fragments; write bounded Arrow batches into one file.
            path = target / 'part-000000.parquet'
            with pq.ParquetWriter(path, dataset.schema, compression='snappy') as writer:
                for batch in dataset.scanner(batch_size=50000).to_batches():
                    writer.write_batch(batch)
                    rows += batch.num_rows
            files = [path.relative_to(root).as_posix()]
            tables[name] = {'delta_version': delta.version(), 'rows': rows, 'files': files}
        # A writer modifying Gold during export invalidates the cross-table snapshot.
        for name, info in tables.items():
            if DeltaTable(str(lake / 'gold' / name)).version() != info['delta_version']:
                raise RuntimeError('Gold changed during export; stop all writers and retry')
        import duckdb
        with duckdb.connect(':memory:') as conn:
            summary = conn.execute('SELECT currency, count(*) AS orders, sum(net_amount) AS booked_revenue FROM read_parquet(?) WHERE NOT is_cancelled GROUP BY currency ORDER BY currency', [str(root / tables['fact_orders']['files'][0])]).fetchall()
        manifest = {'format': 1, 'tables': tables, 'booked_summary': [
            {'currency': currency, 'orders': orders, 'booked_revenue': str(revenue)}
            for currency, orders, revenue in summary
        ]}
        (root / 'gold-export.json').write_text(json.dumps(manifest, indent=2), encoding='utf-8')
        os.rename(root, output)
    return manifest

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--lake',default='data/lake')
    p.add_argument('--output',required=True)
    a=p.parse_args()
    print(json.dumps(export(a.lake,a.output),indent=2))
