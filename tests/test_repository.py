import unittest,json,re,ast,subprocess,sys
from pathlib import Path
R=Path(__file__).resolve().parents[1]
def read(path):return json.loads((R/path).read_text())
class RepositoryTests(unittest.TestCase):
 def test_generated_adf_is_deterministic(self):
  paths=sorted((R/'adf').rglob('*.json'));before={p:p.read_bytes() for p in paths}
  subprocess.run([sys.executable,str(R/'deployment/generate_adf.py')],check=True)
  self.assertEqual(before,{p:p.read_bytes() for p in paths})
 def test_five_copies_and_gate(self):
  meta=read('metadata/entities.json')['entities']; p=read('adf/pipeline/PL_RETAIL_WINDOW.json')['properties']['activities']; copies=[a for a in p if a['type']=='Copy']; self.assertEqual(len(copies),5)
  self.assertEqual({a['name'] for a in copies},{'Copy_'+e['source'] for e in meta}); nb=next(a for a in p if a['type']=='DatabricksNotebook'); commit=next(a for a in p if a['name']=='CommitCheckpoint');self.assertEqual({d['activity'] for d in nb['dependsOn']},{a['name'] for a in copies});self.assertEqual(commit['dependsOn'][0]['activity'],nb['name']);self.assertTrue(all(a['policy']['retry']==0 for a in copies))
 def test_source_secret_and_storage_identity(self):
  p=read('adf/linkedService/LS_RETAIL_SOURCE.json')['properties']['typeProperties'];self.assertEqual(p['password']['type'],'AzureKeyVaultSecret');self.assertEqual(p['password']['secretName'],'retail-source-password'); d=read('adf/linkedService/LS_DATABRICKS.json')['properties']['typeProperties'];self.assertEqual(d['authentication'],'MSI');self.assertNotIn('accessToken',d);self.assertNotIn('accountKey',read('adf/linkedService/LS_LANDING.json')['properties']['typeProperties'])
 def test_metadata_matches_notebook(self):
  tree=ast.parse((R/'databricks/process_batch.py').read_text()); d=next(ast.literal_eval(x.value) for x in tree.body if isinstance(x,ast.Assign) and any(isinstance(t,ast.Name) and t.id=='ENTITIES' for t in x.targets));meta=read('metadata/entities.json')['entities'];self.assertEqual(set(d),{e['source'] for e in meta})
  for e in meta:
   self.assertEqual(d[e['source']],(e['key'],e['gold'],', '.join(k+' '+v for k,v in e['fields'].items())))
 def test_three_environments(self):
  configs=[read(f'config/{e}.example.json') for e in ('dev','test','prod')];self.assertEqual(len({c['CATALOG'] for c in configs}),3);self.assertEqual(len({c['FACTORY_NAME'] for c in configs}),3);self.assertEqual(len({c['STORAGE_URL'] for c in configs}),3);self.assertTrue(all(c['ENABLE_TRIGGER']=='false' for c in configs))
 def test_pending_window_and_cas(self):
  s=(R/'sql/source/004_control.sql').read_text();self.assertIn('WITH(UPDLOCK,HOLDLOCK)',s);self.assertIn('last_lsn=@expected_lsn',s);self.assertIn('pending_to=@to_lsn',s);self.assertIn('Checkpoint compare-and-set failed',s)
 def test_all_capture_instances(self):
  s=(R/'sql/source/001_schema_cdc.sql').read_text(); x=(R/'sql/source/002_extract.sql').read_text()
  for e in read('metadata/entities.json')['entities']:
   self.assertIn("@capture_instance=N'dbo_"+e['source']+"'",s); self.assertIn('fn_cdc_get_net_changes_dbo_'+e['source'],x)
 def test_no_missing_adf_refs(self):
  kinds={'LinkedServiceReference':'linkedService','DatasetReference':'dataset','PipelineReference':'pipeline','IntegrationRuntimeReference':'integrationRuntime'}
  def walk(v):
   if isinstance(v,dict):
    if v.get('type') in kinds and 'referenceName' in v:self.assertTrue((R/'adf'/kinds[v['type']]/(v['referenceName']+'.json')).exists(),str(v))
    for x in v.values():walk(x)
   elif isinstance(v,list):
    for x in v:walk(x)
  for p in (R/'adf').rglob('*.json'):walk(json.loads(p.read_text()))
if __name__=='__main__':unittest.main()
