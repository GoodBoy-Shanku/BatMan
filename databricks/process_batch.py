# Databricks notebook source
# COMMAND ----------
# One writer per catalog/feed. Replays use the same persisted source window.
import json, re, uuid
from pyspark.sql import functions as F, types as T
from delta.tables import DeltaTable

ENTITIES = {
 'departments': ('department_id','dim_department','department_id bigint, department_name string'),
 'categories': ('category_id','dim_category','category_id bigint, department_id bigint, category_name string'),
 'customers': ('customer_id','dim_customer','customer_id bigint, customer_name string, email string'),
 'products': ('product_id','dim_product','product_id bigint, category_id bigint, product_name string, list_price decimal(19,4)'),
 'order_items': ('order_item_id','fact_sales','order_item_id bigint, order_id bigint, customer_id bigint, product_id bigint, order_date date, quantity int, unit_price decimal(19,4), discount_pct decimal(5,2)')
}
for k in ['batch_id','mode','from_lsn','to_lsn','catalog','landing_root'] + [p+n for n in ENTITIES for p in ('count_','read_')]:
    dbutils.widgets.text(k,'')
args={k:dbutils.widgets.get(k) for k in ['batch_id','mode','from_lsn','to_lsn','catalog','landing_root']}
cat=args['catalog']; batch=str(uuid.UUID(args['batch_id'])); mode=args['mode']; lo=args['from_lsn']; hi=args['to_lsn']; root=args['landing_root'].rstrip('/')
assert re.fullmatch(r'[a-z][a-z0-9_]{2,62}',cat), 'Invalid catalog'
assert mode in ('F','D') and all(re.fullmatch(r'0x[0-9a-fA-F]{20}',x) for x in (lo,hi)), 'Invalid CDC window'
assert re.fullmatch(r'abfss://landing@[a-z0-9]+\.dfs\.core\.windows\.net/retail',root), 'Invalid landing path'
window=f'{mode}:{lo.lower()}:{hi.lower()}'
raw_schema='batch_id string, entity string, business_key bigint, operation string, payload string'
raws={}; prepared={}; counts={}

def fail_if(df, message):
    if df.limit(1).count(): raise ValueError(message)

def table(layer,name): return f'`{cat}`.`{layer}`.`{name}`'

def ensure(df, name):
    df.limit(0).write.format('delta').mode('ignore').saveAsTable(name)

def upsert(df,name,key,condition=None,updates=None):
    ensure(df,name)
    m=DeltaTable.forName(spark,name).alias('t').merge(df.alias('s'),key)
    m=(m.whenMatchedUpdate(condition=condition,set=updates) if updates is not None else m.whenMatchedUpdateAll(condition=condition))
    m.whenNotMatchedInsertAll().execute()

# COMMAND ----------
# MAGIC %md
# MAGIC ## Bronze — validate raw copy counts and preserve immutable window records
# COMMAND ----------
# Validate all five inputs before changing any table. Empty outputs may have no parquet file.
for entity,(key,gold,schema) in ENTITIES.items():
    copied=int(dbutils.widgets.get('count_'+entity)); read=int(dbutils.widgets.get('read_'+entity))
    if read!=copied or read<0: raise ValueError(f'{entity}: source/copy row mismatch')
    counts[entity]=copied
    path=f'{root}/{entity}/batch_id={batch}'
    # ADF can emit an empty file or no file. For empty copies, ignore files only if ADF says zero.
    raw=spark.read.schema(raw_schema).parquet(path) if copied else spark.createDataFrame([],raw_schema)
    if raw.count()!=copied: raise ValueError(f'{entity}: ADLS row mismatch')
    fail_if(raw.filter(F.col('batch_id').isNull() | (F.col('batch_id')!=batch) | F.col('entity').isNull() | (F.col('entity')!=entity) | F.col('business_key').isNull() | F.col('operation').isNull() | ~F.col('operation').isin('U','D')),f'{entity}: invalid envelope')
    fail_if(raw.groupBy('business_key').count().filter('count > 1'),f'{entity}: duplicate net change')
    typed=raw.withColumn('record',F.from_json('payload',schema))
    fields=[f.name for f in spark.createDataFrame([],schema).schema]
    bad=F.col('record').isNull() | (F.col('record.'+key)!=F.col('business_key'))
    for f in fields: bad=bad | F.col('record.'+f).isNull()
    fail_if(typed.filter((F.col('operation')=='U') & bad),f'{entity}: invalid source payload')
    fail_if(typed.filter((F.col('operation')=='D') & F.col('payload').isNotNull()),f'{entity}: unexpected delete payload')
    data=typed.select(F.col('business_key').alias(key),*[F.col('record.'+f).alias(f) for f in fields if f!=key],(F.col('operation')=='D').alias('is_deleted'),F.lit(hi.lower()).alias('source_lsn'),F.lit(window).alias('source_window'))
    for f in ('department_name','category_name','customer_name','product_name','email'):
        if f in data.columns: data=data.withColumn(f,F.trim(F.col(f)))
    if 'email' in data.columns: data=data.withColumn('email',F.lower('email'))
    active=data.filter('NOT is_deleted')
    for f in ('department_name','category_name','customer_name','product_name','email'):
        if f in data.columns: fail_if(active.filter(F.length(f)==0),f'{entity}: blank {f}')
    if entity=='products': fail_if(active.filter('list_price < 0'),'Invalid list price')
    if entity=='order_items': fail_if(active.filter('quantity <= 0 OR unit_price < 0 OR discount_pct < 0 OR discount_pct > 100'),'Invalid sales values')
    raws[entity]=raw.withColumn('source_window',F.lit(window)).withColumn('from_lsn',F.lit(lo.lower())).withColumn('to_lsn',F.lit(hi.lower())).withColumn('load_mode',F.lit(mode)).withColumn('ingested_utc',F.current_timestamp())
    prepared[entity]=data
bronze=table('bronze','retail_changes')
all_raw=None
for raw in raws.values(): all_raw=raw if all_raw is None else all_raw.unionByName(raw)
ensure(all_raw,bronze)
# Bronze contains one logical record per key per fixed window; retries retain first successful landing batch ID.
DeltaTable.forName(spark,bronze).alias('t').merge(all_raw.alias('s'),'t.source_window=s.source_window AND t.entity=s.entity AND t.business_key=s.business_key').whenNotMatchedInsertAll().execute()
bronze_window=spark.table(bronze).filter(F.col('source_window')==window)
if bronze_window.count()!=sum(counts.values()): raise ValueError('Bronze reconciliation failed')
# Compare payloads as well as counts: a fixed window must be immutable on retry.
for n,raw in raws.items():
    cols=['entity','business_key','operation','payload']; a=raw.select(*cols); b=bronze_window.filter(F.col('entity')==n).select(*cols)
    fail_if(a.exceptAll(b),'Bronze replay mismatch')
    fail_if(b.exceptAll(a),'Bronze replay mismatch')
# COMMAND ----------
# MAGIC %md
# MAGIC ## Silver — current-state CDC merge and data quality
# COMMAND ----------
for entity,(key,gold,schema) in ENTITIES.items():
    data=prepared[entity]; name=table('silver',entity)
    # Preserve descriptive values when a delete arrives for an existing key; retain tombstones.
    updates={c:('s.'+c if c in [key,'is_deleted','source_lsn','source_window'] else f'CASE WHEN s.is_deleted THEN t.{c} ELSE s.{c} END') for c in data.columns}
    upsert(data,name,f't.{key}=s.{key}','s.source_lsn >= t.source_lsn',updates)

def active(n): return spark.table(table('silver',n)).filter('NOT is_deleted')
for child,parent,fk in [('categories','departments','department_id'),('products','categories','category_id'),('order_items','customers','customer_id'),('order_items','products','product_id')]:
    # Full-state referential checks are deliberate in this reference; optimize by changed keys at scale.
    fail_if(active(child).join(active(parent).select(fk),fk,'left_anti'),f'Referential integrity: {child}.{fk}')
# COMMAND ----------
# MAGIC %md
# MAGIC ## Gold — four SCD1 dimensions and one sales fact
# COMMAND ----------
for entity,(key,gold,schema) in ENTITIES.items():
    # Replay-safe: re-read touched keys from Silver, including tombstones already merged before a failure.
    source=spark.table(table('silver',entity)).join(prepared[entity].select(key),key,'inner')
    if entity=='order_items':
        source=source.withColumn('net_amount',F.round(F.col('quantity')*F.col('unit_price')*(F.lit(100)-F.col('discount_pct'))/F.lit(100),2).cast('decimal(24,2)'))
    target=table('gold',gold)
    upsert(source,target,f't.{key}=s.{key}','s.source_lsn >= t.source_lsn')
    cols=source.columns
    actual=spark.table(target).join(source.select(key),key,'inner').select(*cols)
    fail_if(source.select(*cols).exceptAll(actual),f'{gold}: expected rows missing')
    fail_if(actual.exceptAll(source.select(*cols)),f'{gold}: unexpected rows')
# Only return after all five Gold writes and DQ pass. ADF then commits the SQL checkpoint.
# Delta guarantees transactions per table, not across all tables. Consumers need release/batch gating for atomic reads.
audit=table('ops','batch_audit')
a=spark.createDataFrame([(window,batch,mode,lo.lower(),hi.lower(),json.dumps(counts,sort_keys=True),'READY_TO_COMMIT')],'source_window string, batch_id string, load_mode string, from_lsn string, to_lsn string, counts_json string, status string').withColumn('completed_utc',F.current_timestamp())
upsert(a,audit,'t.source_window=s.source_window')
dbutils.notebook.exit(json.dumps({'window':window,'counts':counts,'status':'READY_TO_COMMIT'}))
