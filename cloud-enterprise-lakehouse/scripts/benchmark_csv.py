"""Measure streaming CSV aggregation, not Spark or end-to-end ETL."""
import argparse,csv,json,platform,time,os
from decimal import Decimal
from collections import defaultdict
from pathlib import Path

def aggregate(path):
    totals=defaultdict(lambda: [0,Decimal(0)]); count=0
    with open(path,newline='',encoding='utf-8') as f:
        for row in csv.DictReader(f):
            count+=1
            if row['order_status'].upper()=='CANCELLED': continue
            key=(row['currency'],row['order_timestamp'][:10]); totals[key][0]+=1; totals[key][1]+=Decimal(row['order_amount'])
    return count,totals

def main():
    p=argparse.ArgumentParser(); p.add_argument('csv'); p.add_argument('--output',default='data/csv-benchmark.json'); a=p.parse_args(); start=time.perf_counter(); count,totals=aggregate(a.csv); elapsed=time.perf_counter()-start
    report={'scope':'Python streaming CSV aggregation only','rows':count,'groups':len(totals),'seconds':elapsed,'rows_per_second':count/elapsed,'input_bytes':Path(a.csv).stat().st_size,'python':platform.python_version(),'platform':platform.platform(),'logical_cpus':os.cpu_count()}; out=Path(a.output); out.parent.mkdir(parents=True,exist_ok=True); out.write_text(json.dumps(report,indent=2)); print(json.dumps(report,indent=2))
if __name__=='__main__': main()
