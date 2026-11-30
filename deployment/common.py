"""Release helpers. No SQL passwords or tokens are written to logs or disk."""
import json, os, re, struct, subprocess, time
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
API = '2018-06-01'

def env(name):
    v = os.environ.get(name, '').strip()
    if not v or '$(' in v:
        raise RuntimeError(f'Missing configuration: {name}')
    return v

def az(*args):
    p = subprocess.run(['az', *args, '--only-show-errors', '-o', 'json'], text=True, capture_output=True)
    if p.returncode:
        # Never include command arguments or raw stderr: they may contain credentials.
        raise RuntimeError(f'Azure CLI failed ({args[0]} {args[1] if len(args)>1 else ""}); exit={p.returncode}. Check Azure deployment/activity diagnostics.')
    return json.loads(p.stdout) if p.stdout.strip() else None

def factory_path():
    return f"/subscriptions/{env('SUBSCRIPTION_ID')}/resourceGroups/{env('RESOURCE_GROUP')}/providers/Microsoft.DataFactory/factories/{env('FACTORY_NAME')}"

def rest(method, path, body=None):
    args=['rest','--method',method,'--url','https://management.azure.com'+path+('?api-version='+API if '?' not in path else '')]
    if body is not None: args += ['--body',json.dumps(body)]
    return az(*args)

def sql(which):
    import pyodbc
    server, database=env(which+'_SERVER'),env(which+'_DATABASE')
    if not re.fullmatch(r'[A-Za-z0-9.-]+',server) or not re.fullmatch(r'[A-Za-z0-9_-]+',database):
        raise RuntimeError('Invalid SQL server/database configuration')
    token=az('account','get-access-token','--resource','https://database.windows.net/')['accessToken'].encode('utf-16-le')
    packed=struct.pack('<I',len(token))+token
    return pyodbc.connect(f'DRIVER={{ODBC Driver 18 for SQL Server}};SERVER=tcp:{server},1433;DATABASE={database};Encrypt=yes;TrustServerCertificate=no;Connection Timeout=30;',attrs_before={1256:packed},autocommit=True)

def execute_file(conn, path):
    text=Path(path).read_text(encoding='utf-8')
    for statement in re.split(r'^\s*GO\s*(?:--[^\n]*)?$',text,flags=re.M|re.I):
        if statement.strip():
            c=conn.cursor(); c.execute(statement)
            while c.nextset(): pass
            c.close()

def run_pipeline(name, params=None, timeout=7200):
    rid=rest('post',factory_path()+f'/pipelines/{name}/createRun',params or {})['runId']
    print(f'{name}: {rid}',flush=True)
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        run=rest('get',factory_path()+f'/pipelineruns/{rid}')
        status=run['status']
        if status=='Succeeded': return rid
        if status in ('Failed','Cancelled'): raise RuntimeError(f'{name} {rid}: {status}; inspect secured ADF Monitor and SQL diagnostics')
        time.sleep(10)
    raise TimeoutError(f'{name} {rid}: timed out; check/cancel in ADF before another deployment')

def list_triggers():
    result=rest('get',factory_path()+'/triggers'); out=result.get('value',[])
    while result.get('nextLink'):
        result=az('rest','--method','get','--url',result['nextLink']); out+=result.get('value',[])
    return out

def drain(timeout=7200):
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        now=datetime.now(timezone.utc)
        body={'lastUpdatedAfter':(now-timedelta(days=7)).isoformat(),'lastUpdatedBefore':now.isoformat(),'filters':[{'operand':'Status','operator':'In','values':['Queued','InProgress','Canceling']}]}
        result=rest('post',factory_path()+'/queryPipelineRuns',body)
        if not result.get('value') and not result.get('continuationToken'): return
        print('Waiting for existing factory runs to drain',flush=True);time.sleep(20)
    raise TimeoutError('Factory still has active runs; deployment aborted with trigger stopped')

def checkpoint():
    with sql('SOURCE') as c:
        return c.cursor().execute('SELECT last_lsn FROM etl.feed_state WHERE id=1').fetchval()

def seal_snapshot():
    import uuid
    sid=str(uuid.uuid4())
    with sql('SOURCE') as c:
        c.cursor().execute('EXEC etl.usp_prepare_bootstrap @snapshot_id=?',sid)
    wait_fence(sid)
    return sid

def wait_fence(sid, timeout=900):
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        with sql('SOURCE') as c:
            if c.cursor().execute('SELECT COUNT(*) FROM cdc.etl_bootstrap_fence_CT WHERE snapshot_id=? AND __$operation=2',sid).fetchval(): return
        time.sleep(10)
    raise TimeoutError('CDC fence not captured within 15 minutes; inspect capture health. Do not advance checkpoint.')

def test_fence():
    import uuid
    sid=str(uuid.uuid4())
    with sql('SOURCE') as c: c.cursor().execute('INSERT etl.bootstrap_fence(snapshot_id) VALUES(?)',sid)
    wait_fence(sid)
