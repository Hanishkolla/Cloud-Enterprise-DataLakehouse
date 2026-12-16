"""Allowlisted intent-to-SQL analytics. No arbitrary SQL or LLM execution."""
import argparse, json, os
QUERIES={
'revenue': 'SELECT currency, sum(net_amount) AS booked_revenue FROM gold.fact_orders WHERE NOT is_cancelled GROUP BY currency',
'profit': 'SELECT currency, sum(est_gross_profit) AS estimated_profit FROM gold.fact_orders WHERE NOT is_cancelled GROUP BY currency',
'delivery': 'SELECT carrier, avg(CASE WHEN is_late THEN 1.0 ELSE 0.0 END) AS late_rate FROM gold.fact_deliveries WHERE is_delivered_status AND actual_delivery_date IS NOT NULL AND promised_delivery_date IS NOT NULL GROUP BY carrier',
'customers': 'SELECT count(DISTINCT customer_key) AS customers FROM gold.fact_orders WHERE NOT is_cancelled AND customer_key <> -1',
'payments': 'SELECT count(*) AS attempts, sum(CASE WHEN is_failed THEN 1 ELSE 0 END) AS failed FROM gold.fact_payments'}
def intent(question):
    q=question.lower(); matches=[k for k,words in {'revenue':['revenue','sales'],'profit':['profit'],'delivery':['delivery','shipment'],'customers':['customer'],'payments':['payment']}.items() if any(w in q for w in words)]
    if len(matches)!=1 or any(w in q for w in ('why','forecast','trend','month','city','product','retention','return','delete','drop','update','insert',';')): raise ValueError('Unsupported question; ask for total revenue, profit, delivery late rate, customer count or payment failures.')
    return matches[0]
def ask(question,dsn):
    import psycopg
    key=intent(question); query=QUERIES[key]
    with psycopg.connect(dsn, connect_timeout=5) as conn,conn.cursor() as cur:
        cur.execute('SET TRANSACTION READ ONLY'); cur.execute("SET LOCAL statement_timeout = '5s'")
        cur.execute(query+' LIMIT 100'); rows=cur.fetchall(); columns=[c.name for c in cur.description]
    return {'intent':key,'sql':query,'columns':columns,'rows':rows,'scope':'All available history; booked revenue excludes cancellations, not refunds.'}
if __name__=='__main__':
    p=argparse.ArgumentParser(); p.add_argument('question'); a=p.parse_args(); print(json.dumps(ask(a.question,os.environ['COPILOT_DSN']),default=str,indent=2))
