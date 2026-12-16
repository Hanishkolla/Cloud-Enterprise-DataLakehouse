"""Generate an OpenLineage event from an observed migration acceptance report."""
import argparse
import json
import uuid
from datetime import datetime,timezone
from pathlib import Path


def event(report,source_namespace,source_name,target_namespace,target_name,run_id=None):
    if not report.get('reconciled'):
        raise ValueError('Only a reconciled migration may be reported as COMPLETE')
    run_id=str(uuid.UUID(run_id)) if run_id else str(uuid.uuid4())
    if not all(isinstance(x,str) and x and len(x)<=1024 for x in (source_namespace,source_name,target_namespace,target_name)):
        raise ValueError('Invalid dataset identifiers')
    return {'eventType':'COMPLETE','eventTime':datetime.now(timezone.utc).isoformat().replace('+00:00','Z'),
            'run':{'runId':run_id},
            'job':{'namespace':'google-cloud-enterprise-lakehouse','name':'canonical-orders-migration'},
            'inputs':[{'namespace':source_namespace,'name':source_name}],
            'outputs':[{'namespace':target_namespace,'name':target_name}],
            'producer':'urn:google-cloud-enterprise-lakehouse:lineage',
            'schemaURL':'https://openlineage.io/spec/1-0-5/OpenLineage.json#/definitions/RunEvent'}


def submit(client,project,location,payload):
    from google.cloud import datacatalog_lineage_v1
    from google.protobuf.struct_pb2 import Struct
    document=Struct(); document.update(payload)
    # Stable ID for the saved run event; no new random ID on retries.
    request=datacatalog_lineage_v1.ProcessOpenLineageRunEventRequest(parent=f'projects/{project}/locations/{location}',open_lineage=document,request_id=payload['run']['runId'])
    return client.process_open_lineage_run_event(request=request,timeout=30)


if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--event',required=True,help='Previously generated OpenLineage JSON')
    p.add_argument('--project',required=True);p.add_argument('--location',required=True)
    p.add_argument('--confirm-publish',action='store_true')
    a=p.parse_args()
    if not a.confirm_publish:p.error('Explicit publishing consent required')
    from google.cloud import datacatalog_lineage_v1
    payload=json.loads(Path(a.event).read_text())
    print(submit(datacatalog_lineage_v1.LineageClient(),a.project,a.location,payload))
