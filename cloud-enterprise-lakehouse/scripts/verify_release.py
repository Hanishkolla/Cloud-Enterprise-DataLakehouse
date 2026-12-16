"""Run reproducible release checks; missing dependencies are failures, not passes."""
import argparse, json, subprocess, sys, time, platform, shutil
from pathlib import Path

def run(cmd):
    start=time.perf_counter()
    try:
        p=subprocess.run(cmd, capture_output=True, text=True, timeout=1800)
        return dict(command=cmd, exit_code=p.returncode, seconds=round(time.perf_counter()-start,3), output=p.stdout+p.stderr)
    except subprocess.TimeoutExpired as e:
        return dict(command=cmd, exit_code=124, seconds=round(time.perf_counter()-start,3), output=str(e))
    except OSError as e:
        return dict(command=cmd, exit_code=127, seconds=0, output=str(e))

def main():
    p=argparse.ArgumentParser(); p.add_argument('--full',action='store_true'); p.add_argument('--output',default='data/release-checks.json'); a=p.parse_args()
    commands=[[sys.executable,'-m','pytest','-q','portfolio_tests'],[sys.executable,'-m','compileall','-q','backend','spark','lakehouse','scripts']]
    if a.full: commands += [[sys.executable,'-m','pytest','-q','tests','portfolio_tests'],['npm','--prefix','frontend','run','build'],['docker','compose','config','--quiet'],['docker','compose','--env-file','enterprise/enterprise.env','-f','enterprise/compose.yml','config','--quiet']]
    results=[run(c) for c in commands]; out=Path(a.output); out.parent.mkdir(parents=True,exist_ok=True); out.write_text(json.dumps({'platform':platform.platform(),'python':platform.python_version(),'checks':results},indent=2)); print(out)
    return int(any(r['exit_code'] for r in results))
if __name__=='__main__': raise SystemExit(main())
