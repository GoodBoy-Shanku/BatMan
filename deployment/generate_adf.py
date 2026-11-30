"""Generate deterministic checked-in ADF Studio definitions from entity metadata."""
import json
from pathlib import Path
R=Path(__file__).resolve().parents[1]
entities=json.loads((R/'metadata/entities.json').read_text())['entities']
def put(kind,name,p):
 (R/'adf'/kind/(name+'.json')).write_text(json.dumps({'name':name,'properties':p},indent=2)+'\n')
def expr(s):return {'value':s,'type':'Expression'}
def ref(name,kind='LinkedService'):return {'referenceName':name,'type':kind+'Reference'}
def param(v):return {'value':v,'type':'String'}
def act(name,typ,props,deps=(),**kw):return {'name':name,'type':typ,'dependsOn':[{'activity':d,'dependencyConditions':['Succeeded']} for d in deps],'typeProperties':props,'policy':{'timeout':'0.02:00:00','retry':0,'retryIntervalInSeconds':30,'secureInput':True,'secureOutput':True},**kw}
def lookup(name,proc,params):return act(name,'Lookup',{'source':{'type':'AzureSqlSource','sqlReaderStoredProcedureName':proc,'storedProcedureParameters':params,'queryTimeout':'02:00:00','partitionOption':'None'},'dataset':ref('DS_SOURCE','Dataset'),'firstRowOnly':True})
def plan(field):return expr("@activity('PlanWindow').output.firstRow."+field)
put('linkedService','LS_LANDING',{'type':'AzureBlobFS','typeProperties':{'url':'https://retailplaceholder.dfs.core.windows.net'},'connectVia':ref('IR_RETAIL','IntegrationRuntime'),'annotations':[]})
put('linkedService','LS_DATABRICKS',{'type':'AzureDatabricks','typeProperties':{'domain':'https://adb-placeholder.azuredatabricks.net','authentication':'MSI','workspaceResourceId':'/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/placeholder/providers/Microsoft.Databricks/workspaces/placeholder','existingClusterId':'placeholder-cluster'},'connectVia':ref('IR_RETAIL','IntegrationRuntime'),'annotations':[]})
put('dataset','DS_BRONZE_PARQUET',{'type':'Parquet','linkedServiceName':ref('LS_LANDING'),'parameters':{'entity':{'type':'String'},'batch_id':{'type':'String'}},'typeProperties':{'location':{'type':'AzureBlobFSLocation','fileSystem':'landing','folderPath':expr("@concat('retail/',dataset().entity,'/batch_id=',dataset().batch_id)")},'compressionCodec':'snappy'},'schema':[],'annotations':[]})
params={'bootstrap_id':{'type':'String','defaultValue':''},'catalog':{'type':'String','defaultValue':'retail_placeholder'},'landing_root':{'type':'String','defaultValue':'abfss://landing@retailplaceholder.dfs.core.windows.net/retail'}}
activities=[]
for e in entities:
 n=e['source']; name='Copy_'+n
 sp={k:param(v) for k,v in {'entity':n,'mode':expr('@pipeline().parameters.mode'),'from_lsn':expr('@pipeline().parameters.from_lsn'),'to_lsn':expr('@pipeline().parameters.to_lsn'),'bootstrap_id':expr('@pipeline().parameters.bootstrap_id'),'batch_id':expr('@pipeline().parameters.batch_id')}.items()}
 activities.append(act(name,'Copy',{'source':{'type':'AzureSqlSource','sqlReaderStoredProcedureName':'etl.usp_extract','storedProcedureParameters':sp,'queryTimeout':'02:00:00','partitionOption':'None'},'sink':{'type':'ParquetSink','storeSettings':{'type':'AzureBlobFSWriteSettings'},'formatSettings':{'type':'ParquetWriteSettings'}},'enableStaging':False,'translator':{'type':'TabularTranslator','mappings':[{'source':{'name':x},'sink':{'name':x}} for x in ['batch_id','entity','business_key','operation','payload']]}},inputs=[ref('DS_SOURCE','Dataset')],outputs=[{**ref('DS_BRONZE_PARQUET','Dataset'),'parameters':{'entity':n,'batch_id':expr('@pipeline().parameters.batch_id')}}]))
notebook_params={k:expr('@pipeline().parameters.'+k) for k in ['batch_id','mode','from_lsn','to_lsn','catalog','landing_root']}
for e in entities:
 n=e['source']; notebook_params['count_'+n]=expr(f"@string(activity('Copy_{n}').output.rowsCopied)");notebook_params['read_'+n]=expr(f"@string(activity('Copy_{n}').output.rowsRead)")
activities.append(act('Databricks_Medallion','DatabricksNotebook',{'notebookPath':'/Shared/retail-etl/process_batch','baseParameters':notebook_params},['Copy_'+e['source'] for e in entities],linkedServiceName=ref('LS_DATABRICKS')))
activities.append(act('CommitCheckpoint','SqlServerStoredProcedure',{'storedProcedureName':'etl.usp_commit_batch','storedProcedureParameters':{k:param(expr('@pipeline().parameters.'+k)) for k in ['batch_id','mode','from_lsn','to_lsn','expected_lsn']}},['Databricks_Medallion'],linkedServiceName=ref('LS_RETAIL_SOURCE')))
child_params={k:{'type':'String'} for k in ['batch_id','mode','from_lsn','to_lsn','expected_lsn','bootstrap_id','catalog','landing_root']}
put('pipeline','PL_RETAIL_WINDOW',{'description':'Five parallel Copy activities, one medallion notebook, then checkpoint commit. Only called by master.','parameters':child_params,'activities':activities,'annotations':['retail','internal']})
execute={'name':'RunWindow','type':'ExecutePipeline','dependsOn':[],'typeProperties':{'pipeline':ref('PL_RETAIL_WINDOW','Pipeline'),'waitOnCompletion':True,'parameters':{'batch_id':expr('@pipeline().RunId'),'mode':plan('mode'),'from_lsn':plan('from_lsn'),'to_lsn':plan('to_lsn'),'expected_lsn':plan('last_lsn'),'bootstrap_id':plan('bootstrap_id'),'catalog':expr('@pipeline().parameters.catalog'),'landing_root':expr('@pipeline().parameters.landing_root')}}}
# ADF nested If activity may access upstream master output. No writes for no-op windows.
condition={'name':'HasChangesWindow','type':'IfCondition','dependsOn':[{'activity':'PlanWindow','dependencyConditions':['Succeeded']}],'typeProperties':{'expression':expr("@not(equals(activity('PlanWindow').output.firstRow.mode,'N'))"),'ifTrueActivities':[execute],'ifFalseActivities':[]}}
put('pipeline','PL_RETAIL_MASTER',{'description':'Single writer. Fixed pending CDC window survives failures; master only entry point.','concurrency':1,'parameters':params,'activities':[lookup('PlanWindow','etl.usp_begin_batch',{'bootstrap_id':param(expr('@pipeline().parameters.bootstrap_id'))}),condition],'annotations':['retail','entrypoint']})
put('pipeline','PL_HEALTH',{'parameters':{k:v for k,v in params.items() if k!='bootstrap_id'},'activities':[lookup('SourceHealth','etl.usp_health',{}),act('DatabricksHealth','DatabricksNotebook',{'notebookPath':'/Shared/retail-etl/health','baseParameters':{k:expr('@pipeline().parameters.'+k) for k in ['catalog','landing_root']}},['SourceHealth'],linkedServiceName=ref('LS_DATABRICKS'))],'annotations':['retail','health']})
