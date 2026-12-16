"""Declared lakehouse lineage plus discovered dbt manifest dependencies."""
import argparse,json
from pathlib import Path
from collections import defaultdict,deque
ENTITIES=('customers','products','orders','payments','shipments','returns')
def edges(manifest=None):
    e=set()
    for n in ENTITIES:
        chain=[f'source.{n}',f'bronze.{n}',f'silver.{n}']; e.update(zip(chain,chain[1:]))
    for target,sources in {'dim_customers':['silver.customers'],'dim_products':['silver.products'],'dim_location':['silver.customers','silver.orders'],'fact_orders':['silver.orders','gold.dim_customers','gold.dim_products','gold.dim_location'],'fact_payments':['silver.payments','gold.fact_orders'],'fact_deliveries':['silver.shipments','gold.fact_orders'],'fact_returns':['silver.returns','gold.fact_orders']}.items():
        e.update((s,'gold.'+target) for s in sources)
    e.update((s,'spark.daily_sales') for s in ('gold.fact_orders','gold.dim_products'))
    if manifest:
        nodes={**manifest.get('sources',{}),**manifest.get('nodes',{})}
        def label(k):
            n=nodes.get(k,{}); return 'gold.'+n['name'] if n.get('resource_type')=='source' and n.get('source_name')=='gold' else k
        for k,n in manifest.get('nodes',{}).items():
            if n.get('resource_type')=='model': e.update((label(s),label(k)) for s in n.get('depends_on',{}).get('nodes',[]))
    return sorted(e)
def impact(graph,start):
    adj=defaultdict(set)
    for a,b in graph: adj[a].add(b)
    seen={start}; q=deque([start])
    while q:
        for b in adj[q.popleft()]-seen: seen.add(b); q.append(b)
    return sorted(seen-{start})
if __name__=='__main__':
    p=argparse.ArgumentParser(); p.add_argument('--manifest'); p.add_argument('--impact'); a=p.parse_args(); graph=edges(json.loads(Path(a.manifest).read_text()) if a.manifest else None); print(json.dumps(impact(graph,a.impact) if a.impact else graph,indent=2))
