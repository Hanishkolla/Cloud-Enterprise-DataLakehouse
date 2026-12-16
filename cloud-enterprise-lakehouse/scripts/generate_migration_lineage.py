import argparse,json
from pathlib import Path
from gcp_platform.lineage import event
if __name__=='__main__':
 p=argparse.ArgumentParser()
 for name in ['report','source-namespace','source-name','target-namespace','target-name','output']:
  p.add_argument('--'+name,required=True)
 a=p.parse_args()
 result=event(json.loads(Path(a.report).read_text()),a.source_namespace,a.source_name,a.target_namespace,a.target_name)
 with Path(a.output).open('x',encoding='utf-8') as f:json.dump(result,f,indent=2)
