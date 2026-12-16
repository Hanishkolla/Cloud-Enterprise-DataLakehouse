"""Dependency-light, explicitly separate SQLite demo; never substitutes for Delta ETL."""
import argparse, csv, sqlite3, os, secrets
from pathlib import Path
from contextlib import closing
from decimal import Decimal, ROUND_HALF_UP
from datasets.generator.generate import generate

def cents(value):
    return int((Decimal(value)*100).quantize(Decimal('1'), rounding=ROUND_HALF_UP))

def build(source, target):
    source, target = Path(source), Path(target)
    target.parent.mkdir(parents=True, exist_ok=True)
    temp=target.with_name(target.name+'.'+secrets.token_hex(6)+'.tmp')
    try:
        with closing(sqlite3.connect(temp)) as db, db:
            db.execute('PRAGMA foreign_keys=ON')
            db.executescript('''CREATE TABLE products(id TEXT PRIMARY KEY,cost INTEGER NOT NULL);
CREATE TABLE customers(id TEXT PRIMARY KEY);
CREATE TABLE orders(id TEXT PRIMARY KEY, customer TEXT REFERENCES customers(id), product TEXT REFERENCES products(id), day TEXT, currency TEXT, amount INTEGER CHECK(amount>=0), profit INTEGER, cancelled INTEGER);
CREATE TABLE payments(id TEXT PRIMARY KEY, order_id TEXT REFERENCES orders(id), amount INTEGER, failed INTEGER);
CREATE TABLE shipments(id TEXT PRIMARY KEY, order_id TEXT REFERENCES orders(id), carrier TEXT, late INTEGER, delivered INTEGER);
CREATE TABLE metadata(dataset TEXT PRIMARY KEY, records INTEGER, last_loaded TEXT);''')
            def rows(name):
                with (source/(name+'.csv')).open(newline='',encoding='utf-8') as f: yield from csv.DictReader(f)
            db.executemany('INSERT INTO products VALUES (?,?)',((r['product_id'],cents(r['unit_cost'])) for r in rows('products')))
            db.executemany('INSERT INTO customers VALUES (?)',((r['customer_id'],) for r in rows('customers')))
            costs=dict(db.execute('SELECT * FROM products'))
            db.executemany('INSERT INTO orders VALUES (?,?,?,?,?,?,?,?)',((r['order_id'],r['customer_id'],r['product_id'],r['order_timestamp'][:10],r['currency'],cents(r['order_amount']),cents(r['order_amount'])-int(r['quantity'])*costs[r['product_id']],int(r['order_status']=='CANCELLED')) for r in rows('orders')))
            db.executemany('INSERT INTO payments VALUES (?,?,?,?)',((r['payment_id'],r['order_id'],cents(r['payment_amount']),int(r['payment_status']=='FAILED')) for r in rows('payments')))
            db.executemany('INSERT INTO shipments VALUES (?,?,?,?,?)',((r['shipment_id'],r['order_id'],r['carrier'],int(bool(r['actual_delivery_date']) and r['actual_delivery_date']>r['promised_delivery_date']),int(r['shipment_status']=='DELIVERED' and bool(r['actual_delivery_date']))) for r in rows('shipments')))
            if db.execute('SELECT count(*) FROM payments p JOIN orders o ON p.order_id=o.id WHERE p.amount<>o.amount').fetchone()[0]: raise ValueError('Payment reconciliation failed')
            for table in ('orders','payments','shipments'):
                db.execute(f"INSERT INTO metadata SELECT ?,count(*),datetime('now') FROM {table}",(table,))
        os.replace(temp,target)
    finally:
        temp.unlink(missing_ok=True)

REPORTS={
'executive': 'SELECT currency,count(*) AS orders,sum(amount)/100.0 AS booked_revenue,sum(profit)/100.0 AS estimated_profit,avg(amount)/100.0 AS average_order_value FROM orders WHERE NOT cancelled GROUP BY currency',
'sales':'SELECT day,currency,product AS product_key,count(*) AS orders,sum(amount)/100.0 AS booked_revenue FROM orders WHERE NOT cancelled GROUP BY day,currency,product',
'customers':'SELECT customer AS customer_key,currency,count(*) AS orders,sum(amount)/100.0 AS booked_revenue,min(day) AS first_order,max(day) AS last_order FROM orders WHERE NOT cancelled GROUP BY customer,currency',
'operations':'SELECT carrier,count(*) AS delivered,sum(late) AS late FROM shipments WHERE delivered GROUP BY carrier',
'observability':'SELECT * FROM metadata'}
QUESTIONS={'revenue':'SELECT currency,sum(amount)/100.0 AS booked_revenue FROM orders WHERE NOT cancelled GROUP BY currency','profit':'SELECT currency,sum(profit)/100.0 AS estimated_profit FROM orders WHERE NOT cancelled GROUP BY currency','customers':'SELECT count(DISTINCT customer) AS customers FROM orders WHERE NOT cancelled','delivery':'SELECT carrier,avg(late) AS late_rate FROM shipments WHERE delivered GROUP BY carrier','payments':'SELECT count(*) AS attempts,sum(failed) AS failed FROM payments'}
def query(path, name, copilot=False):
    sql=(QUESTIONS if copilot else REPORTS)[name]
    with closing(sqlite3.connect(Path(path).resolve().as_uri()+'?mode=ro',uri=True)) as db:
        db.execute('PRAGMA query_only=ON')
        cur=db.execute('SELECT * FROM ('+sql+') ORDER BY 1 LIMIT 101'); rows=cur.fetchall()
        return {'columns':[c[0] for c in cur.description],'rows':rows[:100],'truncated':len(rows)>100,'mode':'sqlite_demo','sql':sql} 

def main():
    p=argparse.ArgumentParser(); p.add_argument('--orders',type=int,default=10000); p.add_argument('--source',default='data/demo/source'); p.add_argument('--db',default='data/demo/analytics.sqlite'); a=p.parse_args()
    generate(Path(a.source),a.orders,max(1,a.orders//5),100,1000,42); build(a.source,a.db); print(query(a.db,'executive'))
if __name__=='__main__': main()
