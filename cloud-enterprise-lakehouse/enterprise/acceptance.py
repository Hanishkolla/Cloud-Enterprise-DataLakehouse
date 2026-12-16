"""Verify actual warehouse, Spark and reporting totals. No cloud claims."""
import os, json
from pathlib import Path
from decimal import Decimal
from collections import defaultdict


def verify(dsn, spark_dir, sql_path=Path('dashboards/acceptance.sql')):
    import psycopg
    import pyarrow.dataset as ds
    with psycopg.connect(dsn,connect_timeout=10) as conn,conn.cursor() as cur:
        cur.execute('SET TRANSACTION READ ONLY')
        cur.execute(sql_path.read_text()); checks=dict(cur.fetchall())
        cur.execute('SELECT day,currency,sum(orders),sum(booked_revenue) FROM bi.sales GROUP BY day,currency ORDER BY day,currency')
        expected={(day,currency):(count,revenue) for day,currency,count,revenue in cur.fetchall()}
        cur.execute('SELECT order_day,currency,order_count,booked_revenue FROM analytics.daily_sales')
        dbt={(day,currency):(count,revenue) for day,currency,count,revenue in cur.fetchall()}
    observed={}
    for batch in ds.dataset(str(spark_dir),format='parquet',partitioning='hive',exclude_invalid_files=True).scanner(columns=['day','currency','orders','revenue']).to_batches():
        for row in batch.to_pylist():
            key=row['day'],row['currency']
            if key in observed: raise ValueError('Duplicate daily Spark key')
            observed[key]=(row['orders'],row['revenue'])
    checks['spark daily totals equal PostgreSQL']=bool(expected) and expected==observed
    checks['dbt daily totals equal PostgreSQL']=bool(expected) and expected==dbt
    results={'checks':checks,'daily_groups':len(expected),'booked_orders':int(sum(n for n,_ in expected.values())),'booked_revenue_by_currency':{}}
    totals=defaultdict(Decimal)
    for (_,currency),(_,revenue) in expected.items(): totals[currency]+=revenue
    results['booked_revenue_by_currency']={k:str(v) for k,v in totals.items()}
    return results

if __name__=='__main__':
    result=verify(os.environ['WAREHOUSE_DSN'],Path('data/spark_daily'))
    print(json.dumps(result,indent=2)); out=Path('data/monitoring/acceptance.json'); out.parent.mkdir(parents=True,exist_ok=True); out.write_text(json.dumps(result,indent=2)); raise SystemExit(0 if all(result['checks'].values()) else 1)
