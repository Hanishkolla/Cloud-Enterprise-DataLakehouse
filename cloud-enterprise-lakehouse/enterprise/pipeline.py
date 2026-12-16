"""Shared stage definitions for the CLI and Airflow, with logged retries."""
import argparse
import os
import sys
from pathlib import Path
from monitoring.runner import run_stage, stages

STAGE_NAMES = ('generate','kafka','lakehouse','reconcile','spark','quality','warehouse','dbt','grants','analytics','acceptance')

def commands(dataset, orders=10000, seed=42):
    if orders < 1: raise ValueError('orders must be positive')
    base=stages(dataset)
    dbt=Path(sys.executable).with_name('dbt.exe' if os.name=='nt' else 'dbt')
    return [('generate',[sys.executable,'-m','datasets.generator.generate','--output',dataset,'--orders',str(orders),'--customers',str(max(1,orders//5)),'--products','100','--seed',str(seed)]),('kafka',[sys.executable,'-m','enterprise.stream',str(Path(dataset)/'orders.csv')]),*base[:2],('spark',[sys.executable,'-m','spark.engine']),*base[2:4],('dbt',[str(dbt),'build','--project-dir','dbt','--profiles-dir','dbt']),('grants',[sys.executable,'-m','enterprise.grants']),base[4],('acceptance',[sys.executable,'-m','enterprise.acceptance'])]

def main():
    parser=argparse.ArgumentParser(); parser.add_argument('--stage',choices=STAGE_NAMES); args=parser.parse_args()
    planned=commands(os.environ.get('LAKEHOUSE_DATASET','data/enterprise_source'), int(os.environ.get('LAKEHOUSE_ORDERS','10000')), int(os.environ.get('LAKEHOUSE_SEED','42')))
    for name,cmd in planned:
        if args.stage is None or args.stage==name:
            run_stage(name,cmd,'data/monitoring/jobs.jsonl',retries=0 if args.stage else 2)
if __name__=='__main__': main()
