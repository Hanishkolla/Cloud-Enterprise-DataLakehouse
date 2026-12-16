"""Explicit opt-in publication of a quiescent lakehouse snapshot to object storage."""
import argparse, uuid
from pathlib import Path

def publish(root, put, prefix):
    root=Path(root)
    if not root.is_dir(): raise ValueError('Lake directory missing')
    files=sorted(p for p in root.rglob('*') if p.is_file() and '_tmp' not in p.relative_to(root).parts)
    if not any('_delta_log' in p.parts for p in files): raise ValueError('No Delta tables found')
    for p in files: put(p, prefix+'/'+p.relative_to(root).as_posix())
    return len(files)

def main():
    from enterprise.cloud_snapshot import cloud_store, publish as verified_publish
    p=argparse.ArgumentParser(); p.add_argument('provider',choices=['aws','azure','gcp']); p.add_argument('--bucket',required=True); p.add_argument('--account-url'); p.add_argument('--project'); p.add_argument('--root',default='data/lake'); p.add_argument('--confirm-upload',action='store_true'); a=p.parse_args()
    if not a.confirm_upload: p.error('Explicit --confirm-upload required; storage charges may apply')
    root=Path(a.root)
    if not root.is_dir() or not any(root.rglob('_delta_log')): p.error('No Delta tables found')
    prefix='lakehouse-snapshots/'+uuid.uuid4().hex
    store=cloud_store(a.provider,a.bucket,a.account_url,a.project)
    result=verified_publish(root,store,prefix)
    print('Uploaded',len(result['files']),'files to',prefix)
    print('Run enterprise.cloud_snapshot verify before consuming this prefix.')
if __name__=='__main__': main()
