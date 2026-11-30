"""Run against isolated TEST only. Mutate source then assert actual Gold data and checkpoint."""
import os, sys, uuid, time
from pathlib import Path
import pytest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'deployment'))
from common import env, sql, checkpoint, test_fence, run_pipeline

def query(q):
    from databricks.sdk import WorkspaceClient
    w=WorkspaceClient(host=env('DATABRICKS_HOST'),auth_type='azure-cli')
    r=w.statement_execution.execute_statement(warehouse_id=env('DATABRICKS_WAREHOUSE_ID'),statement=q,wait_timeout='30s')
    end=time.monotonic()+180
    while r.status.state.value in ('PENDING','RUNNING') and time.monotonic()<end:
        time.sleep(3);r=w.statement_execution.get_statement(r.statement_id)
    if r.status.state.value!='SUCCEEDED': raise AssertionError('Databricks SQL validation failed: '+r.status.state.value)
    return r.result.data_array or []

def sync():
    test_fence() # a CDC marker committed after the fixture mutation; capture is asynchronous
    run_pipeline('PL_RETAIL_MASTER')

def test_insert_update_delete_and_noop():
    if os.getenv('ENVIRONMENT')!='test': pytest.skip('Cloud integration only in TEST')
    assert checkpoint(), 'Bootstrap required'
    cat=env('CATALOG'); k=uuid.uuid4().int % 1_000_000_000 + 8_000_000_000
    old=checkpoint()
    def execute(statements):
        with sql('SOURCE') as c:
            c.autocommit=False;cur=c.cursor()
            try:
                for stmt,args in statements: cur.execute(stmt,*args)
                c.commit()
            except Exception: c.rollback();raise
    execute([('INSERT dbo.departments VALUES (?,?)',(k,' Test department ')),('INSERT dbo.categories VALUES (?,?,?)',(k,k,' Test category ')),('INSERT dbo.customers VALUES (?,?,?)',(k,' Test customer ','TEST@EXAMPLE.INVALID')),('INSERT dbo.products VALUES (?,?,?,?)',(k,k,' Test product ',1500)),('INSERT dbo.order_items VALUES (?,?,?,?,?,?,?,?)',(k,k,k,k,'2026-01-01',2,1500,10))])
    sync();assert checkpoint()!=old
    def scalar(q):return query(q)[0][0]
    for table,key in [('dim_department','department_id'),('dim_category','category_id'),('dim_customer','customer_id'),('dim_product','product_id'),('fact_sales','order_item_id')]:
        assert int(scalar(f'SELECT count(*) FROM {cat}.gold.{table} WHERE {key}={k} AND NOT is_deleted'))==1
    assert scalar(f'SELECT email FROM {cat}.gold.dim_customer WHERE customer_id={k}')=='test@example.invalid'
    from decimal import Decimal
    assert Decimal(scalar(f'SELECT net_amount FROM {cat}.gold.fact_sales WHERE order_item_id={k}'))==Decimal('2700')
    execute([('UPDATE dbo.customers SET customer_name=? WHERE customer_id=?',('Updated customer',k)),('UPDATE dbo.order_items SET quantity=? WHERE order_item_id=?',(3,k))])
    sync();assert scalar(f'SELECT customer_name FROM {cat}.gold.dim_customer WHERE customer_id={k}')=='Updated customer'
    assert Decimal(scalar(f'SELECT net_amount FROM {cat}.gold.fact_sales WHERE order_item_id={k}'))==Decimal('4050')
    execute([(f'DELETE dbo.{t} WHERE {key}=?',(k,)) for t,key in [('order_items','order_item_id'),('products','product_id'),('customers','customer_id'),('categories','category_id'),('departments','department_id')]])
    sync()
    for t,key in [('dim_department','department_id'),('dim_category','category_id'),('dim_customer','customer_id'),('dim_product','product_id'),('fact_sales','order_item_id')]:
        assert int(scalar(f'SELECT count(*) FROM {cat}.gold.{t} WHERE {key}={k} AND is_deleted'))==1
    run_pipeline('PL_RETAIL_MASTER') # may advance an empty CDC window, but may not duplicate rows
    assert int(scalar(f'SELECT count(*) FROM {cat}.gold.fact_sales WHERE order_item_id={k}'))==1
