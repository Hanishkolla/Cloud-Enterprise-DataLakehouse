"""Immutable, checksummed cloud transfer of a stopped-writer snapshot."""
import argparse
import hashlib
import json
import os
import re
import tempfile
import uuid
from pathlib import Path, PurePosixPath

MANIFEST = '_snapshot_manifest.json'
PREFIX_PATTERN = re.compile(r'^lakehouse-snapshots/[0-9a-f]{32}$')


def fingerprint(path):
    digest = hashlib.sha256()
    size = 0
    with path.open('rb') as file:
        for chunk in iter(lambda: file.read(1024 * 1024), b''):
            digest.update(chunk)
            size += len(chunk)
    return {'size': size, 'sha256': digest.hexdigest()}


def safe_relative(name):
    path = PurePosixPath(name)
    if not name or path.is_absolute() or any(part in ('', '.', '..') for part in name.split('/')) or '\\' in name or name == MANIFEST:
        raise ValueError(f'Unsafe snapshot path: {name!r}')
    return path


def inventory(root):
    root = Path(root)
    if not root.is_dir() or root.is_symlink():
        raise ValueError('Snapshot directory missing or a symlink')
    entries = []
    for path in sorted(root.rglob('*')):
        relative = path.relative_to(root)
        if '_tmp' in relative.parts:
            continue
        if path.is_symlink():
            raise ValueError(f'Symlinks not allowed: {relative}')
        if path.is_file():
            name = relative.as_posix()
            safe_relative(name)
            entries.append({'path': name, **fingerprint(path)})
    if not entries:
        raise ValueError('Snapshot is empty')
    return entries


def check_manifest(manifest):
    if manifest.get('format') != 1 or not isinstance(manifest.get('files'), list) or not manifest['files']:
        raise ValueError('Invalid snapshot manifest')
    seen = set()
    for entry in manifest['files']:
        name = entry['path']
        safe_relative(name)
        if name in seen or type(entry['size']) is not int or entry['size'] < 0 or not re.fullmatch(r'[0-9a-f]{64}', entry['sha256']):
            raise ValueError('Invalid or duplicate manifest entry')
        seen.add(name)


def publish(root, store, prefix):
    """Write manifest only after all uploads and local inventory verification succeed."""
    root = Path(root)
    entries = inventory(root)
    for entry in entries:
        store.put(root / entry['path'], prefix + '/' + entry['path'])
    if inventory(root) != entries:
        raise RuntimeError('Source changed during upload: stop all writers and retry with a new prefix')
    manifest = {'format': 1, 'prefix': prefix, 'files': entries}
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / MANIFEST
        path.write_text(json.dumps(manifest, indent=2), encoding='utf-8')
        store.put(path, prefix + '/' + MANIFEST)
    return manifest


def verify(store, prefix):
    """Read back all remote files and verify lengths/checksums, without persisting data."""
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / 'object'
        store.get(prefix + '/' + MANIFEST, path)
        manifest = json.loads(path.read_text(encoding='utf-8'))
        check_manifest(manifest)
        if manifest.get('prefix') != prefix:
            raise ValueError('Manifest prefix mismatch')
        total = 0
        for entry in manifest['files']:
            store.get(prefix + '/' + entry['path'], path)
            actual = fingerprint(path)
            if actual != {'size': entry['size'], 'sha256': entry['sha256']}:
                raise ValueError('Checksum mismatch: ' + entry['path'])
            total += actual['size']
    return {'prefix': prefix, 'files_verified': len(manifest['files']), 'bytes_verified': total}


class S3Store:
    def __init__(self, client, bucket):
        self.client, self.bucket = client, bucket
    def put(self, path, key):
        self.client.upload_file(str(path), self.bucket, key)
    def get(self, key, path):
        self.client.download_file(self.bucket, key, str(path))


class AzureStore:
    def __init__(self, container):
        self.container = container
    def put(self, path, key):
        with path.open('rb') as stream:
            self.container.upload_blob(key, stream, overwrite=False)
    def get(self, key, path):
        with path.open('wb') as stream:
            self.container.download_blob(key).readinto(stream)


class GCSStore:
    def __init__(self, bucket):
        self.bucket = bucket
    def put(self, path, key):
        self.bucket.blob(key).upload_from_filename(str(path), if_generation_match=0, checksum='auto')
    def get(self, key, path):
        self.bucket.blob(key).download_to_filename(str(path), checksum='auto')


def cloud_store(provider, bucket, account_url=None, project=None):
    if provider == 'aws':
        import boto3
        return S3Store(boto3.client('s3'), bucket)
    if provider == 'azure':
        from azure.identity import DefaultAzureCredential
        from azure.storage.blob import BlobServiceClient
        if not account_url:
            raise ValueError('--account-url is required for Azure')
        return AzureStore(BlobServiceClient(account_url, credential=DefaultAzureCredential()).get_container_client(bucket))
    if provider == 'gcp':
        from google.cloud import storage
        return GCSStore(storage.Client(project=project).bucket(bucket))
    raise ValueError('Unknown cloud provider')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['publish','verify'])
    parser.add_argument('provider', choices=['aws','azure','gcp'])
    parser.add_argument('--bucket', required=True)
    parser.add_argument('--account-url')
    parser.add_argument('--project')
    parser.add_argument('--root', default='data/lake')
    parser.add_argument('--prefix')
    parser.add_argument('--confirm-cloud', action='store_true', help='Explicit opt-in; cloud storage, network and query charges may apply.')
    args = parser.parse_args()
    if not args.confirm_cloud:
        parser.error('--confirm-cloud is required before cloud requests')
    if args.action == 'verify':
        if not args.prefix or not PREFIX_PATTERN.fullmatch(args.prefix):
            parser.error('Supply a generated snapshot prefix')
        prefix = args.prefix
    else:
        if args.prefix:
            parser.error('Publish always generates a new prefix')
        prefix = 'lakehouse-snapshots/' + uuid.uuid4().hex
    store = cloud_store(args.provider, args.bucket, args.account_url, args.project)
    if args.action == 'publish':
        manifest = publish(args.root, store, prefix)
        result = {'prefix': prefix, 'files_uploaded': len(manifest['files']), 'next': 'Run verify before consuming this snapshot'}
    else:
        result = verify(store, prefix)
    print(json.dumps(result, indent=2))


if __name__ == '__main__':
    main()
