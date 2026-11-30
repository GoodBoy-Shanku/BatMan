"""Promote an immutable release using Azure CLI identity + Databricks Azure CLI auth."""
import json, os, tempfile, sys, subprocess, re
from pathlib import Path
from common import ROOT, env, az, sql, execute_file, factory_path, rest, list_triggers, drain, run_pipeline, checkpoint, seal_snapshot, wait_fence

def flag(name):
    value=env(name).lower()
    if value not in ('true','false'): raise RuntimeError(f'{name} must be true/false')
    return value=='true'

def deploy_arm():
    template=ROOT/'ArmTemplate'/'ARMTemplateForFactory.json'; definition=json.loads(template.read_text())['parameters']
    # Custom ADF parameter definitions retain placeholder defaults. Match by unique literal rather than guessing exporter naming.
    replacements={
      'https://kv-retail-dev-placeholder.vault.azure.net/':env('KEY_VAULT_URL'),
      'sql-retail-source-dev-placeholder.database.windows.net':env('SOURCE_SERVER'),
      'retail_db':env('SOURCE_DATABASE'),
      'https://retailplaceholder.dfs.core.windows.net':env('STORAGE_URL'),
      'https://adb-placeholder.azuredatabricks.net':env('DATABRICKS_HOST'),
      '/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/placeholder/providers/Microsoft.Databricks/workspaces/placeholder':env('DATABRICKS_RESOURCE_ID'),
      'placeholder-cluster':env('DATABRICKS_CLUSTER_ID'),
      'retail_placeholder':env('CATALOG'),
      'abfss://landing@retailplaceholder.dfs.core.windows.net/retail':env('LANDING_ROOT')}
    values={'factoryName':env('FACTORY_NAME')}; seen=set()
    for name,d in definition.items():
        default=d.get('defaultValue')
        if isinstance(default,str) and default in replacements:
            values[name]=replacements[default];seen.add(default)
        if d.get('type','').lower() in ('securestring','secureobject'): raise RuntimeError('Unexpected secure ARM parameter; use Key Vault reference')
    if seen!=set(replacements) or 'factoryName' not in definition: raise RuntimeError(f'ARM export did not parameterize: {sorted(set(replacements)-seen)}')
    unknown=[n for n,d in definition.items() if n not in values and 'defaultValue' not in d]
    if unknown: raise RuntimeError(f'Unmapped required ARM parameters: {unknown}')
    with tempfile.TemporaryDirectory() as tmp:
        f=Path(tmp)/'parameters.json';f.write_text(json.dumps({'$schema':'https://schema.management.azure.com/schemas/2019-01-01/deploymentParameters.json#','contentVersion':'1.0.0.0','parameters':{k:{'value':v} for k,v in values.items()}}))
        for command in ('validate','create'):
            az('deployment','group',command,'--resource-group',env('RESOURCE_GROUP'),'--template-file',str(template),'--parameters','@'+str(f),'--mode','Incremental',*(['--name','retail-'+env('RELEASE_ID')] if command=='create' else []))

def deploy_notebooks():
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.workspace import ImportFormat, Language
    import base64
    w=WorkspaceClient(host=env('DATABRICKS_HOST'),auth_type='azure-cli')
    parent='/Shared/retail-etl';w.workspace.mkdirs(parent)
    for file in sorted((ROOT/'databricks').glob('*.py')):
        w.workspace.import_(path=parent+'/'+file.stem,format=ImportFormat.SOURCE,language=Language.PYTHON,content=base64.b64encode(file.read_bytes()).decode(),overwrite=True)

def bootstrap_if_requested(stage):
    if checkpoint(): return
    if not flag('AUTO_BOOTSTRAP'):
        if stage=='test' or flag('ENABLE_TRIGGER'): raise RuntimeError('First load required. Approve AUTO_BOOTSTRAP or run bootstrap.py before trigger enablement')
        print('Not initialized; trigger remains stopped.');return
    with sql('SOURCE') as c:
        pending=c.cursor().execute('SELECT pending_snapshot FROM etl.feed_state WHERE id=1').fetchval()
    sid=pending or seal_snapshot()
    wait_fence(sid);run_pipeline('PL_RETAIL_MASTER',{'bootstrap_id':sid})
    if not checkpoint(): raise RuntimeError('Bootstrap did not commit')
    run_pipeline('PL_RETAIL_MASTER')

def main():
    stage=env('ENVIRONMENT').lower(); enable=flag('ENABLE_TRIGGER')
    if stage not in ('dev','test','prod'): raise RuntimeError('Invalid environment')
    if az('account','show')['id'].lower()!=env('SUBSCRIPTION_ID').lower(): raise RuntimeError('Wrong Azure subscription')
    if not re.fullmatch(r'[a-z][a-z0-9_]{2,62}',env('CATALOG')): raise RuntimeError('Invalid catalog')
    if env('LANDING_ROOT')!='abfss://landing@'+env('STORAGE_URL').removeprefix('https://')+'/retail': raise RuntimeError('Inconsistent storage config')
    # External callers must be blocked by release policy. This is a dedicated factory.
    for t in list_triggers():
        if t['name']!='TR_RETAIL_15MIN': raise RuntimeError('Unexpected trigger; review ownership')
        if t['properties'].get('runtimeState')=='Started': rest('post',factory_path()+'/triggers/'+t['name']+'/stop')
    drain()
    with sql('SOURCE') as c:
        for path in sorted((ROOT/'sql/source').glob('[0-9][0-9][0-9]_*.sql')): execute_file(c,path)
    deploy_notebooks();deploy_arm();run_pipeline('PL_HEALTH',timeout=1800)
    bootstrap_if_requested(stage)
    if stage=='test':
        subprocess.run([sys.executable,'-m','pytest','-q',str(ROOT/'tests/test_integration.py'),'--junitxml='+str(ROOT/'integration-results.xml')],check=True)
    if enable:
        if not checkpoint(): raise RuntimeError('Cannot enable uninitialized feed')
        rest('post',factory_path()+'/triggers/TR_RETAIL_15MIN/start')
    print('Release verified; trigger enabled:',enable)
if __name__=='__main__': main()
