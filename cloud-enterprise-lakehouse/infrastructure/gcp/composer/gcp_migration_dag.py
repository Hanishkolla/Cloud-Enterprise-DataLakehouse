"""Cloud Composer DAG for one verified GCS export -> Dataproc -> BigQuery.

Upload this single file into an existing Composer environment. External writes
are disabled unless the operator sets GCP_MIGRATION_ENABLED=1.
"""
from datetime import datetime,timedelta,timezone
from hashlib import sha256
import json
import os
import re
import time
import uuid
from decimal import Decimal
from airflow import DAG
from airflow.operators.python import PythonOperator,get_current_context


def config():
    if os.environ.get('GCP_MIGRATION_ENABLED')!='1':
        raise RuntimeError('Set GCP_MIGRATION_ENABLED=1 only in the authorized Composer environment')
    names=['GCP_PROJECT','GCP_REGION','GCP_BQ_LOCATION','GCP_BQ_DATASET','GCP_BUCKET','GCP_INPUT_PREFIX','GCP_SPARK_URI','GCP_OUTPUT_BUCKET','GCP_BATCH_SERVICE_ACCOUNT','GCP_SUBNETWORK_URI']
    ctx={name:os.environ[name] for name in names}
    if not re.fullmatch(r'lakehouse-snapshots/[0-9a-f]{32}',ctx['GCP_INPUT_PREFIX']) or not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*',ctx['GCP_BQ_DATASET']) or not re.fullmatch(r'[a-z][a-z0-9-]{4,28}[a-z0-9]',ctx['GCP_PROJECT']):
        raise ValueError('Invalid project, dataset or committed input prefix')
    return ctx


def inspect_commit():
    from google.cloud import storage
    c=config();bucket=storage.Client(project=c['GCP_PROJECT']).bucket(c['GCP_BUCKET']);prefix=c['GCP_INPUT_PREFIX']
    commit=json.loads(bucket.blob(prefix+'/_snapshot_manifest.json').download_as_bytes())
    if commit.get('prefix')!=prefix or commit.get('format')!=1:raise ValueError('Missing committed snapshot')
    rows={item['path']:item for item in commit['files']}
    manifest_bytes=bucket.blob(prefix+'/gold-export.json').download_as_bytes()
    entry=rows['gold-export.json']
    if entry['sha256']!=sha256(manifest_bytes).hexdigest() or entry['size']!=len(manifest_bytes):raise ValueError('Manifest checksum mismatch')
    manifest=json.loads(manifest_bytes)
    files=manifest['tables']['fact_orders']['files']
    if files!=['fact_orders/part-000000.parquet'] or files[0] not in rows:
        raise ValueError('Expected portable single-file Gold orders export')
    # The operator verifies full object hashes via enterprise.cloud_snapshot verify before enabling the DAG.
    return manifest['booked_summary']


def spark_batch():
    from google.cloud import dataproc_v1
    from google.api_core.exceptions import AlreadyExists
    c=config();run=get_current_context()['run_id']
    suffix=sha256(run.encode()).hexdigest()[:20]
    batch_id='lakehouse-'+suffix
    parent=f"projects/{c['GCP_PROJECT']}/locations/{c['GCP_REGION']}"
    output=f"gs://{c['GCP_OUTPUT_BUCKET']}/daily-sales/{suffix}/"
    source=f"gs://{c['GCP_BUCKET']}/{c['GCP_INPUT_PREFIX']}/fact_orders/part-000000.parquet"
    client=dataproc_v1.BatchControllerClient(client_options={'api_endpoint':c['GCP_REGION']+'-dataproc.googleapis.com:443'})
    batch=dataproc_v1.Batch(pyspark_batch=dataproc_v1.PySparkBatch(main_python_file_uri=c['GCP_SPARK_URI'],args=['--source',source,'--output',output]),
        environment_config=dataproc_v1.EnvironmentConfig(execution_config=dataproc_v1.ExecutionConfig(service_account=c['GCP_BATCH_SERVICE_ACCOUNT'],subnetwork_uri=c['GCP_SUBNETWORK_URI'])))
    name=parent+'/batches/'+batch_id
    try:
        client.create_batch(parent=parent,batch=batch,batch_id=batch_id,request_id=str(uuid.uuid5(uuid.NAMESPACE_URL,name))).result(timeout=1800)
    except AlreadyExists:
        # Same DAG run reuses its deterministic batch instead of launching a second job.
        pass
    deadline=time.monotonic()+1800
    while True:
        state=client.get_batch(name=name).state
        if state==dataproc_v1.Batch.State.SUCCEEDED:break
        if state in (dataproc_v1.Batch.State.FAILED,dataproc_v1.Batch.State.CANCELLED):raise RuntimeError('Dataproc batch failed or cancelled')
        if time.monotonic()>deadline:raise TimeoutError('Dataproc batch still running; inspect its state')
        time.sleep(10)
    return {'output':output,'suffix':suffix}


def bigquery_load(**context):
    from google.cloud import bigquery
    from google.api_core.exceptions import Conflict
    c=config();source=context['ti'].xcom_pull(task_ids='spark_batch')
    expected=context['ti'].xcom_pull(task_ids='inspect_commit')
    target=f"{c['GCP_PROJECT']}.{c['GCP_BQ_DATASET']}.daily_sales_{source['suffix']}"
    client=bigquery.Client(project=c['GCP_PROJECT'],location=c['GCP_BQ_LOCATION'])
    job_id='lakehouse_daily_'+source['suffix']
    settings=bigquery.LoadJobConfig(source_format='PARQUET',write_disposition='WRITE_EMPTY',time_partitioning=bigquery.TimePartitioning(field='day'),clustering_fields=['currency'])
    try:
        job=client.load_table_from_uri(source['output']+'*.parquet',target,job_config=settings,job_id=job_id)
    except Conflict:
        job=client.get_job(job_id,location=c['GCP_BQ_LOCATION'])
        if str(job.destination).replace(':','.')!=target:raise ValueError('Job destination conflict')
    job.result(timeout=600)
    query=f'SELECT currency,SUM(booked_orders) orders,SUM(booked_revenue) revenue FROM `{target}` GROUP BY currency'
    actual={r.currency:(r.orders,Decimal(str(r.revenue))) for r in client.query(query).result(timeout=600)}
    wanted={r['currency']:(r['orders'],Decimal(r['booked_revenue'])) for r in expected}
    if actual!=wanted:raise RuntimeError('Cloud daily total mismatch')
    return {'target':target,'reconciled':True}


with DAG('gcp_lakehouse_migration',start_date=datetime(2025,1,1,tzinfo=timezone.utc),schedule=None,catchup=False,max_active_runs=1,default_args={'retries':1,'retry_delay':timedelta(minutes=2)}) as dag:
    PythonOperator(task_id='inspect_commit',python_callable=inspect_commit) >> PythonOperator(task_id='spark_batch',python_callable=spark_batch,execution_timeout=timedelta(hours=1,minutes=5)) >> PythonOperator(task_id='bigquery_load',python_callable=bigquery_load,execution_timeout=timedelta(minutes=20))
