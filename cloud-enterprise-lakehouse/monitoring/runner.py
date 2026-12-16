"""Retry subprocess stages and persist attempt history; resume by rerunning idempotent stages."""
import argparse, json, subprocess, sys, time
from pathlib import Path
from datetime import datetime, timezone

def run_stage(name, command, history, retries=2, delay=2):
    if retries<0 or delay<0: raise ValueError("Retries and delay must be nonnegative")
    path=Path(history); path.parent.mkdir(parents=True,exist_ok=True)
    for attempt in range(1,retries+2):
        start=time.monotonic()
        try:
            subprocess.run(command,check=True,timeout=3600)
            error=None
        except (subprocess.SubprocessError,OSError) as exc:
            error=str(exc)
        with path.open('a') as f:
            f.write(json.dumps(dict(stage=name,attempt=attempt,status='failed' if error else 'success',seconds=time.monotonic()-start,timestamp=datetime.now(timezone.utc).isoformat(),error=error))+'\n')
        if not error: return
        if attempt<=retries: time.sleep(delay*2**(attempt-1))
    raise RuntimeError(f'{name} failed after {retries+1} attempts')

def stages(dataset):
    return [('lakehouse',[sys.executable,'-m','lakehouse.cli','run','--dataset',dataset]),('reconcile',[sys.executable,'-m','lakehouse.cli','reconcile']),('quality',[sys.executable,'-m','data_quality.engine']),('warehouse',[sys.executable,'-m','warehouse.load']),('analytics',[sys.executable,'-m','forecasting.engine'])]

if __name__=='__main__':
    p=argparse.ArgumentParser(); p.add_argument('--dataset',required=True); a=p.parse_args()
    for name,cmd in stages(a.dataset): run_stage(name,cmd,'data/monitoring/jobs.jsonl')
