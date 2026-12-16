"""Atomic full refresh of canonical Gold snapshots into PostgreSQL."""
import argparse, os
from pathlib import Path
TABLES=('dim_date','dim_location','dim_customers','dim_products','fact_orders','fact_payments','fact_deliveries','fact_returns')
def pg_type(t):
    import pyarrow.types as a
    if a.is_boolean(t): return 'boolean'
    if a.is_integer(t): return 'bigint'
    if a.is_decimal(t): return f'numeric({t.precision},{t.scale})'
    if a.is_floating(t): return 'double precision'
    if a.is_timestamp(t): return 'timestamptz' if t.tz else 'timestamp'
    if a.is_date(t): return 'date'
    if a.is_string(t) or a.is_large_string(t): return 'text'
    raise ValueError(f'Unsupported Arrow type: {t}')
def load(lake, dsn):
    import psycopg
    from psycopg import sql
    from deltalake import DeltaTable
    with psycopg.connect(dsn, connect_timeout=10) as conn, conn.cursor() as cur:
        cur.execute('CREATE SCHEMA IF NOT EXISTS gold')
        cur.execute('SELECT pg_advisory_xact_lock(817326)')
        for name in TABLES:
            dt=DeltaTable(str(Path(lake)/'gold'/name)); ds=dt.to_pyarrow_dataset(); table=sql.Identifier('gold',name)
            cols=sql.SQL(', ').join(sql.SQL('{} {}').format(sql.Identifier(f.name),sql.SQL(pg_type(f.type))) for f in ds.schema)
            cur.execute(sql.SQL('CREATE TABLE IF NOT EXISTS {} ({})').format(table,cols))
            cur.execute(sql.SQL('TRUNCATE {}').format(table))
            names=sql.SQL(', ').join(map(sql.Identifier,ds.schema.names))
            with cur.copy(sql.SQL('COPY {} ({}) FROM STDIN').format(table,names)) as copy:
                for batch in ds.scanner(batch_size=10000).to_batches():
                    for row in batch.to_pylist(): copy.write_row([row[k] for k in ds.schema.names])
            print(name,dt.version())
        cur.execute((Path(__file__).resolve().parents[1] / "dashboards" / "reporting.sql").read_text())
if __name__=='__main__':
    p=argparse.ArgumentParser(); p.add_argument('--lake',default='data/lake'); a=p.parse_args(); load(a.lake,os.environ['WAREHOUSE_DSN'])
