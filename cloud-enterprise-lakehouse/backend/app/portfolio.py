"""Read-only portfolio API. Tokens are provisioned externally, never stored in the browser."""
import os, json, secrets, logging
from pathlib import Path
from fastapi import APIRouter, Depends, HTTPException
from fastapi.security import HTTPBearer, HTTPAuthorizationCredentials
from pydantic import BaseModel, Field
from ai_engine.copilot import ask, intent
from lineage.graph import edges, impact
router = APIRouter(prefix='/api')
bearer = HTTPBearer(auto_error=False)
log = logging.getLogger(__name__)
VIEWS = {'executive':'executive','sales':'sales','customers':'customers','operations':'operations','observability':'observability'}
def authorize(credentials: HTTPAuthorizationCredentials | None = Depends(bearer)):
    if not credentials: raise HTTPException(401, 'Bearer token required')
    matches=[]
    for role in ('admin','engineer','analyst','business'):
        token = os.getenv('PORTFOLIO_'+role.upper()+'_TOKEN','')
        if len(token)>=32 and secrets.compare_digest(token.encode(), credentials.credentials.encode()): matches.append(role)
    if len(matches)==1: return matches[0]
    raise HTTPException(401,'Invalid token')
def engineering(role=Depends(authorize)):
    if role not in ('admin','engineer'): raise HTTPException(403,'Engineering access required')
    return role
@router.get('/reports/{name}')
def report(name: str, role=Depends(authorize)):
    if name not in VIEWS: raise HTTPException(404,'Unknown report')
    if name=='observability' and role not in ('admin','engineer'): raise HTTPException(403,'Engineering access required')
    try:
        if os.getenv('LOCAL_DEMO_DB'):
            from scripts.local_demo import query
            return query(os.environ['LOCAL_DEMO_DB'], name)
        import psycopg
        from psycopg import sql
        with psycopg.connect(os.environ['COPILOT_DSN'],connect_timeout=5) as conn, conn.cursor() as cur:
            cur.execute('SET TRANSACTION READ ONLY'); cur.execute("SET LOCAL statement_timeout = '5s'")
            cur.execute(sql.SQL('SELECT * FROM bi.{} ORDER BY 1, 2 LIMIT 101').format(sql.Identifier(VIEWS[name])))
            rows=cur.fetchall(); return {'columns':[c.name for c in cur.description], 'rows':rows[:100], 'truncated':len(rows)>100}
    except Exception:
        log.exception('Report unavailable: %s',name); raise HTTPException(503,'Reporting database unavailable')
class Question(BaseModel):
    question: str = Field(min_length=1,max_length=300)
@router.post('/copilot')
def copilot(body:Question,role=Depends(authorize)):
    try: intent(body.question)
    except ValueError as exc: raise HTTPException(422,str(exc))
    try:
        if os.getenv('LOCAL_DEMO_DB'):
            from scripts.local_demo import query
            return query(os.environ['LOCAL_DEMO_DB'], intent(body.question), copilot=True)
        return ask(body.question,os.environ['COPILOT_DSN'])
    except Exception: raise HTTPException(503,'Analytics database unavailable')
@router.get('/lineage')
def lineage(source:str='source.orders',role=Depends(engineering)):
    if os.getenv('LOCAL_DEMO_DB'):
        raise HTTPException(409,'Delta lineage is unavailable in SQLite demo mode')
    graph=edges(); return {'edges':graph,'affected':impact(graph,source)}
@router.get('/jobs')
def jobs(role=Depends(engineering)):
    from collections import deque
    path=Path('data/monitoring/jobs.jsonl')
    if not path.exists(): return {'jobs':[], 'message':'No recorded pipeline runs'}
    rows=[]; skipped=0
    try:
        with path.open(encoding='utf-8', errors='replace') as f:
            recent = deque(f,maxlen=100)
    except OSError:
        raise HTTPException(503,'Pipeline history unavailable')
    for line in recent:
        try:
            row=json.loads(line)
            if not isinstance(row,dict): raise ValueError('Expected object')
            rows.append(row)
        except ValueError:
            skipped+=1
    return {'jobs':[{k:v for k,v in row.items() if k!='error'} for row in rows], 'skipped_invalid_records':skipped}
