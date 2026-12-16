"""Generate local-only credentials; never overwrite existing configuration."""
from pathlib import Path
import secrets
import os

def configure(path=Path('enterprise/enterprise.env')):
    password, reader, token = (secrets.token_hex(24) for _ in range(3))
    values = dict(POSTGRES_PASSWORD=password, POSTGRES_USER='lakehouse_app', POSTGRES_DB='lakehouse', WAREHOUSE_DSN=f'postgresql://lakehouse_app:{password}@postgres:5432/lakehouse', READER_PASSWORD=reader, COPILOT_DSN=f'postgresql://portfolio_reader:{reader}@postgres:5432/lakehouse', PORTFOLIO_ENGINEER_TOKEN=token)
    path = Path(path)
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as f:
        for k,v in values.items(): f.write(f'{k}={v}\n')
    return path
if __name__=='__main__': print(configure())
