"""Configurable aggregate SQL checks on Delta snapshots via DuckDB."""
import argparse,json
from pathlib import Path
RULES=[{'id':'order_key','table':'fact_orders','predicate':'order_id IS NULL','max_failures':0},{'id':'negative_amount','table':'fact_orders','predicate':'net_amount IS NULL OR net_amount < 0','max_failures':0},{'id':'shipment_timeline','table':'fact_deliveries','predicate':'is_timeline_consistent IS DISTINCT FROM TRUE','max_failures':0},{'id':'payment_variance','table':'fact_payments','predicate':"is_captured AND (amount_variance IS NULL OR abs(amount_variance) > 0.01)",'max_failures':0}]
def evaluate(con,rules):
    out=[]
    for r in rules:
        if not r.get('enabled',True): continue
        table=r['table']
        if not table.isidentifier(): raise ValueError('Invalid table identifier')
        total,failed=con.execute(f'SELECT count(*), count(*) FILTER (WHERE {r["predicate"]}) FROM "{table}"').fetchone()
        out.append({'id':r['id'],'table':table,'total':total,'failed':failed,'passed':failed<=r['max_failures'],'score':100*(total-failed)/total if total else None})
    return out

def run(lake,rules,output):
    from lakehouse import delta_io
    from lakehouse.config import LakehouseConfig
    from datetime import datetime,timezone
    config=LakehouseConfig(lake_dir=Path(lake)); con=delta_io.connect(config,'quality')
    try:
        for table in {r['table'] for r in rules if r.get('enabled',True)}: delta_io.register(con,table,config.table_path('gold',table))
        result=evaluate(con,rules)
    finally: con.close()
    path=Path(output); path.parent.mkdir(parents=True,exist_ok=True)
    with path.open('a') as f: f.write(json.dumps({'timestamp':datetime.now(timezone.utc).isoformat(),'rules':result})+'\n')
    return result
if __name__=='__main__':
    p=argparse.ArgumentParser(); p.add_argument('--lake',default='data/lake'); p.add_argument('--rules'); p.add_argument('--output',default='data/quality/history.jsonl'); a=p.parse_args(); result=run(a.lake,json.loads(Path(a.rules).read_text()) if a.rules else RULES,a.output); print(json.dumps(result,indent=2)); raise SystemExit(0 if all(r['passed'] for r in result) else 1)
