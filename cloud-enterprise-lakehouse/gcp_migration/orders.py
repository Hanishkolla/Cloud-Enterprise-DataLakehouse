"""Bounded-memory, read-only migration of a canonical orders view to Parquet."""
from __future__ import annotations
import argparse
from collections import defaultdict
from contextlib import closing
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import json
import os
from pathlib import Path
import re
import sqlite3
import tempfile

FIELDS = ('order_id','order_timestamp','currency','net_amount','is_cancelled')
PROVIDERS = ('databricks','snowflake','oracle','cloudsql','alloydb','sqlite')
IDENT = re.compile(r'^[A-Za-z_][A-Za-z0-9_]*$')


def select_sql(provider, table):
    parts = table.split('.')
    if provider not in PROVIDERS or not 1 <= len(parts) <= 3 or not all(IDENT.fullmatch(x) for x in parts):
        raise ValueError('Only a simple qualified canonical orders view is allowed')
    quote = '`' if provider == 'databricks' else '"'
    # Oracle and Snowflake store conventional unquoted object/column identifiers uppercase.
    if provider in ('oracle','snowflake'):
        parts = [x.upper() for x in parts]
        columns = [x.upper() for x in FIELDS]
    else:
        columns = FIELDS
    return 'SELECT '+', '.join(quote+x+quote for x in columns)+' FROM '+'.'.join(quote+x+quote for x in parts)


def connect(provider, sqlite_path=None):
    def env(name): return os.environ[name]
    if provider=='sqlite':
        if not sqlite_path:
            raise ValueError('SQLite fixture path required')
        return sqlite3.connect(Path(sqlite_path).resolve().as_uri()+'?mode=ro',uri=True)
    if provider=='databricks':
        from databricks import sql
        return sql.connect(server_hostname=env('DATABRICKS_SERVER_HOSTNAME'),http_path=env('DATABRICKS_HTTP_PATH'),access_token=env('DATABRICKS_TOKEN'))
    if provider=='snowflake':
        import snowflake.connector
        return snowflake.connector.connect(account=env('SNOWFLAKE_ACCOUNT'),user=env('SNOWFLAKE_USER'),password=env('SNOWFLAKE_PASSWORD'),warehouse=env('SNOWFLAKE_WAREHOUSE'),database=env('SNOWFLAKE_DATABASE'),schema=env('SNOWFLAKE_SCHEMA'),role=env('SNOWFLAKE_ROLE'),login_timeout=30,network_timeout=60)
    if provider=='oracle':
        import oracledb
        oracledb.defaults.fetch_decimals = True
        return oracledb.connect(user=env('ORACLE_USER'),password=env('ORACLE_PASSWORD'),dsn=env('ORACLE_DSN'))
    if provider in ('cloudsql','alloydb'):
        import psycopg
        conn=psycopg.connect(env('MIGRATION_POSTGRES_DSN'),connect_timeout=10)
        # Explicit read-only transaction; cloud database TLS and user grants remain operator responsibilities.
        conn.execute('SET TRANSACTION READ ONLY')
        return conn
    raise ValueError('Unknown provider')


def normalize(row, assume_utc=False):
    if len(row)!=5: raise ValueError('Expected five canonical columns')
    key, timestamp, currency, amount, cancelled = row
    if not isinstance(key,str) or not key.strip() or len(key)>512:
        raise ValueError('Invalid order_id')
    if not isinstance(currency,str) or not re.fullmatch(r'[A-Z]{3}',currency):
        raise ValueError('Invalid ISO-style currency code')
    if isinstance(timestamp,str):
        timestamp=datetime.fromisoformat(timestamp.replace('Z','+00:00'))
    if not isinstance(timestamp,datetime):
        raise ValueError('Expected timestamp')
    if timestamp.tzinfo is None or timestamp.utcoffset() is None:
        if not assume_utc: raise ValueError('Naive timestamp; explicitly confirm source timestamps are UTC')
        timestamp=timestamp.replace(tzinfo=timezone.utc)
    timestamp=timestamp.astimezone(timezone.utc)
    if isinstance(amount,(float,bool)):
        raise ValueError('Floating-point or boolean amount is not a lossless decimal')
    try:
        amount=Decimal(str(amount))
        rounded=amount.quantize(Decimal('0.01'))
        if not amount.is_finite() or amount!=rounded or abs(amount)>=Decimal('10000000000000000'):
            raise ValueError('Amount does not fit DECIMAL(18,2)')
    except (InvalidOperation,TypeError) as e:
        raise ValueError('Invalid decimal amount') from e
    if cancelled not in (True,False,0,1) or isinstance(cancelled,float):
        raise ValueError('Cancellation flag must be boolean or numeric 0/1')
    return dict(zip(FIELDS,(key,timestamp,currency,rounded,bool(cancelled))))


def export_cursor(cursor, provider, table, output, assume_utc=False, batch_size=10000):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from enterprise.cloud_snapshot import fingerprint
    import duckdb
    output=Path(output)
    if output.exists(): raise FileExistsError('Choose a new migration output directory')
    if not 1 <= batch_size <= 50000: raise ValueError('Invalid batch size')
    schema=pa.schema([
        ('order_id',pa.string()),('order_timestamp',pa.timestamp('us',tz='UTC')),
        ('currency',pa.string()),('net_amount',pa.decimal128(18,2)),('is_cancelled',pa.bool_())
    ])
    output.parent.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output.parent) as directory:
        root=Path(directory)/'export'; root.mkdir()
        file=root/'orders.parquet'
        totals=defaultdict(lambda:[0,Decimal('0.00')])
        rows=0
        cursor.execute(select_sql(provider,table))
        with closing(sqlite3.connect(str(Path(directory)/'keys.sqlite'))) as keys, pq.ParquetWriter(file,schema,compression='snappy') as writer:
            keys.execute('CREATE TABLE seen (id TEXT PRIMARY KEY)')
            while True:
                batch=cursor.fetchmany(batch_size)
                if not batch: break
                records=[normalize(row,assume_utc) for row in batch]
                try:
                    keys.executemany('INSERT INTO seen VALUES (?)',[(row['order_id'],) for row in records])
                except sqlite3.IntegrityError as e:
                    raise ValueError('Duplicate order_id in source') from e
                keys.commit()
                for record in records:
                    if not record['is_cancelled']:
                        value=totals[record['currency']]
                        value[0]+=1; value[1]+=record['net_amount']
                writer.write_table(pa.Table.from_pylist(records,schema=schema))
                rows+=len(records)
        # Independent Parquet scan validates counts, distinct IDs and decimal totals.
        with duckdb.connect(':memory:') as con:
            counts=con.execute('SELECT count(*),count(DISTINCT order_id) FROM read_parquet(?)',[str(file)]).fetchone()
            actual={currency:(count,amount) for currency,count,amount in con.execute('SELECT currency,count(*),sum(net_amount) FROM read_parquet(?) WHERE NOT is_cancelled GROUP BY currency',[str(file)]).fetchall()}
        if counts!=(rows,rows) or actual!={key:tuple(value) for key,value in totals.items()}:
            raise RuntimeError('Independent reconciliation failed; no migration committed')
        manifest={'format':1,'source_provider':provider,'source_view':table,'rows':rows,
                  'booked_summary':[{'currency':key,'orders':value[0],'revenue':str(value[1])} for key,value in sorted(totals.items())],
                  'parquet':fingerprint(file),'local_reconciled':True}
        (root/'migration.json').write_text(json.dumps(manifest,indent=2),encoding='utf-8')
        os.rename(root,output)
    return manifest


def run(provider,table,output,sqlite_path=None,assume_utc=False):
    with closing(connect(provider,sqlite_path)) as connection, closing(connection.cursor()) as cursor:
        return export_cursor(cursor,provider,table,output,assume_utc)


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('provider',choices=PROVIDERS)
    p.add_argument('--table',required=True)
    p.add_argument('--output',required=True)
    p.add_argument('--sqlite-path')
    p.add_argument('--assume-utc',action='store_true')
    p.add_argument('--confirm-source-read',action='store_true')
    a=p.parse_args()
    if a.provider!='sqlite' and not a.confirm_source_read:
        p.error('Live source reads require --confirm-source-read; use a read-only account')
    print(json.dumps(run(a.provider,a.table,a.output,a.sqlite_path,a.assume_utc),indent=2))
