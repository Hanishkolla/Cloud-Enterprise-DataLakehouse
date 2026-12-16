"""Export compiled GoogleSQL inputs for manual upload to the separate DataLineage AI project."""
import argparse,json
from pathlib import Path
import re
import shutil

def export(compiled,output):
    graph=json.loads(Path(compiled).read_text())
    if graph.get('graphErrors',{}).get('compilationErrors'):raise ValueError('Dataform compilation contains errors')
    out=Path(output)
    if out.exists():raise FileExistsError('Choose a new directory')
    out.mkdir(parents=True)
    manifest=[]
    for kind in ('tables','assertions'):
        for item in graph.get(kind,[]):
            name=item['target']['name']
            if not re.fullmatch(r'[A-Za-z_][A-Za-z0-9_]*',name):raise ValueError('Unsafe SQL name')
            file=f'{kind}_{name}.sql'
            (out/file).write_text(item['query']+'\n',encoding='utf-8')
            manifest.append({'file':file,'dialect':'bigquery','source':'compiled Dataform graph'})
    for path in Path('infrastructure/gcp/sql').glob('*.sql'):
        shutil.copyfile(path,out/path.name)
        manifest.append({'file':path.name,'dialect':'bigquery','source':'cloud SQL template with placeholders'})
    (out/'manifest.json').write_text(json.dumps({'manual_import_only':True,'files':manifest},indent=2))
    return manifest

if __name__=='__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--compiled',default='docs/evidence/gcp/dataform-compiled.json')
    p.add_argument('--output',required=True)
    a=p.parse_args()
    print(json.dumps(export(a.compiled,a.output),indent=2))
