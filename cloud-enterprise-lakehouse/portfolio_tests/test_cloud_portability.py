import json
import shutil
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock
import pytest

from enterprise.cloud_snapshot import (
    MANIFEST, AzureStore, GCSStore, S3Store, inventory, publish, verify, check_manifest
)
from enterprise.bigquery_load import validate_export, read_committed_export, load
from warehouse.load import TABLES

PREFIX = 'lakehouse-snapshots/'+'a'*32


class LocalStore:
    def __init__(self, root):
        self.root = root
        self.uploads = []
    def put(self, path, key):
        dest = self.root/key
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, dest)
        self.uploads.append(key)
    def get(self, key, path):
        shutil.copyfile(self.root/key, path)


def test_snapshot_roundtrip_and_corruption(tmp_path):
    source = tmp_path/'source'
    source.mkdir()
    (source/'gold.parquet').write_bytes(b'data1234')
    store = LocalStore(tmp_path/'remote')
    manifest = publish(source, store, PREFIX)
    assert store.uploads[-1] == PREFIX+'/'+MANIFEST
    assert manifest['files'][0]['size'] == 8
    assert verify(store, PREFIX)['files_verified'] == 1
    (store.root/PREFIX/'gold.parquet').write_bytes(b'tampered')
    with pytest.raises(ValueError,match='Checksum mismatch'):
        verify(store, PREFIX)


def test_failed_upload_never_commits(tmp_path):
    source = tmp_path/'source'
    source.mkdir()
    (source/'a').write_text('data')
    store = LocalStore(tmp_path/'remote')
    def fail(*args):
        raise RuntimeError('unavailable')
    store.put = fail
    with pytest.raises(RuntimeError):
        publish(source,store,PREFIX)
    assert not (store.root/PREFIX/MANIFEST).exists()


def test_mutation_during_upload(tmp_path):
    source=tmp_path/'source'
    source.mkdir()
    path=source/'a'
    path.write_text('before')
    store=LocalStore(tmp_path/'remote')
    put=store.put
    def mutate(p,k):
        put(p,k)
        path.write_text('after')
    store.put=mutate
    with pytest.raises(RuntimeError,match='Source changed'):
        publish(source,store,PREFIX)
    assert not (store.root/PREFIX/MANIFEST).exists()


@pytest.mark.parametrize('name',['../escape','/absolute','a//b','a/../b','_snapshot_manifest.json','a\\b'])
def test_invalid_manifest_path(name):
    with pytest.raises(ValueError):
        check_manifest({'format':1,'files':[{'path':name,'size':1,'sha256':'a'*64}]})


def export_fixture(tmp_path):
    root=tmp_path/'gold'
    root.mkdir()
    tables={}
    for name in TABLES:
        path=root/name/'part-000000.parquet'
        path.parent.mkdir()
        path.write_bytes(b'example-not-real-parquet')
        tables[name]={'rows':2,'delta_version':0,'files':[path.relative_to(root).as_posix()]}
    manifest={'format':1,'tables':tables,'booked_summary':[{'currency':'INR','orders':1,'booked_revenue':'12.00'}]}
    (root/'gold-export.json').write_text(json.dumps(manifest))
    return root,manifest


def test_committed_export_contract(tmp_path):
    root,manifest=export_fixture(tmp_path)
    store=LocalStore(tmp_path/'remote')
    publish(root,store,PREFIX)
    assert read_committed_export(store,PREFIX)==manifest
    with pytest.raises(ValueError):
        validate_export(manifest,{'gold-export.json'})


def test_sdk_adapter_operations(tmp_path):
    path=tmp_path/'a'
    path.write_bytes(b'a')
    s3=MagicMock()
    S3Store(s3,'bucket').put(path,'key')
    S3Store(s3,'bucket').get('key',path)
    s3.upload_file.assert_called_once_with(str(path),'bucket','key')
    s3.download_file.assert_called_once_with('bucket','key',str(path))
    azure=MagicMock()
    AzureStore(azure).put(path,'key')
    assert azure.upload_blob.call_args.kwargs=={'overwrite':False}
    gcs=MagicMock()
    GCSStore(gcs).put(path,'key')
    GCSStore(gcs).get('key',path)
    gcs.blob.return_value.upload_from_filename.assert_called_once_with(str(path),if_generation_match=0,checksum='auto')
    gcs.blob.return_value.download_to_filename.assert_called_once_with(str(path),checksum='auto')


def test_bigquery_load_contract(tmp_path):
    pytest.importorskip('google.cloud.bigquery')
    _,manifest=export_fixture(tmp_path)
    client=MagicMock()
    client.list_tables.return_value=[]
    client.get_table.return_value=SimpleNamespace(num_rows=2)
    client.query.return_value.result.return_value=[SimpleNamespace(currency='INR',orders=1,booked_revenue=12)]
    result=load(client,'test-bucket',PREFIX,'test-project','fresh_gold',manifest)
    assert set(result['rows'])==set(TABLES)
    assert client.load_table_from_uri.call_count==8
    for call in client.load_table_from_uri.call_args_list:
        assert call.kwargs['job_config'].write_disposition=='WRITE_EMPTY'
        assert all(uri.startswith('gs://test-bucket/'+PREFIX+'/') for uri in call.args[0])
    client.list_tables.return_value=['existing']
    with pytest.raises(ValueError,match='empty'):
        load(client,'test-bucket',PREFIX,'test-project','fresh_gold',manifest)


def test_bigquery_row_mismatch(tmp_path):
    pytest.importorskip('google.cloud.bigquery')
    _,manifest=export_fixture(tmp_path)
    client=MagicMock()
    client.list_tables.return_value=[]
    client.get_table.return_value=SimpleNamespace(num_rows=1)
    with pytest.raises(RuntimeError,match='Row count mismatch'):
        load(client,'test-bucket',PREFIX,'test-project','fresh_gold',manifest)
    assert client.load_table_from_uri.call_count==1


def test_cloud_templates():
    import yaml
    root=Path('infrastructure')
    aws=json.loads((root/'aws/ecs-task.json').read_text())
    container=aws['containerDefinitions'][0]
    assert aws['networkMode']=='awsvpc' and 'FARGATE' in aws['requiresCompatibilities']
    assert container['portMappings'][0]['containerPort']==8000
    assert {s['name'] for s in container['secrets']}=={'COPILOT_DSN','PORTFOLIO_ENGINEER_TOKEN'}
    gcp=yaml.safe_load((root/'gcp/cloud-run.yaml').read_text())
    assert gcp['kind']=='Service'
    assert gcp['spec']['template']['spec']['containers'][0]['ports'][0]['containerPort']==8000
    azure=yaml.safe_load((root/'azure/containerapp.yaml').read_text())
    assert azure['properties']['configuration']['ingress']['allowInsecure'] is False
