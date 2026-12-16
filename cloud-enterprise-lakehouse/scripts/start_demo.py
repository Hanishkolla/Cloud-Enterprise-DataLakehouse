"""Start the verified local demo on loopback, with an ephemeral access token."""
import os, secrets
from pathlib import Path
from scripts.local_demo import build
from datasets.generator.generate import generate

def main():
    import uvicorn
    source=Path('data/demo/source'); target=Path('data/demo/analytics.sqlite')
    generate(source,10000,2000,100,1000,42); build(source,target)
    os.environ['LOCAL_DEMO_DB']=str(target.resolve())
    token=secrets.token_urlsafe(40); os.environ['PORTFOLIO_ADMIN_TOKEN']=token
    print('Local demo: http://127.0.0.1:8000/demo\nAccess token: '+token,flush=True)
    uvicorn.run('backend.app.main:app',host='127.0.0.1',port=8000)
if __name__=='__main__': main()
