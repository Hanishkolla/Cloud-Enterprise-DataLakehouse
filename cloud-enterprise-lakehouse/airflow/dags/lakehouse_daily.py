"""Airflow orchestrates explicit stages; the ETL virtualenv is separate."""
import os
import shlex
from pathlib import Path
from datetime import datetime,timedelta,timezone
from airflow import DAG
from airflow.operators.bash import BashOperator
from enterprise.pipeline import STAGE_NAMES

root=os.environ.get('LAKEHOUSE_ROOT',str(Path(__file__).resolve().parents[2]))
python=os.environ.get('ETL_PYTHON','/opt/etl/bin/python')
with DAG('lakehouse_daily',start_date=datetime(2025,1,1,tzinfo=timezone.utc),schedule='@daily',catchup=False,max_active_runs=1,default_args={'retries':1,'retry_delay':timedelta(minutes=2)}) as dag:
    previous=None
    for stage in STAGE_NAMES:
        task=BashOperator(task_id=stage,bash_command=f'{shlex.quote(python)} -m enterprise.pipeline --stage {stage}',cwd=root,execution_timeout=timedelta(hours=2))
        if previous is not None: previous >> task
        previous=task
