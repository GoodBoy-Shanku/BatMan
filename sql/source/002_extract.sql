CREATE OR ALTER PROCEDURE etl.usp_prepare_bootstrap @snapshot_id uniqueidentifier
AS
BEGIN
 SET NOCOUNT ON; SET XACT_ABORT ON;
 BEGIN TRAN;
 BEGIN TRY
  DECLARE @lock int;
  EXEC @lock=sys.sp_getapplock @Resource='retail_bootstrap', @LockMode='Exclusive', @LockOwner='Transaction', @LockTimeout=10000;
  IF @lock<0 THROW 51000,'Bootstrap lock unavailable',1;
  IF EXISTS(SELECT 1 FROM etl.bootstrap_fence WHERE snapshot_id=@snapshot_id) THROW 51001,'Snapshot ID already exists',1;
  -- Exclusive locks remain held to commit. Schedule off peak; may block source writers.
  INSERT etl.bootstrap_rows(snapshot_id,entity,business_key,payload)
  SELECT @snapshot_id,N'departments',s.department_id,(SELECT s.department_id, s.department_name FOR JSON PATH, WITHOUT_ARRAY_WRAPPER, INCLUDE_NULL_VALUES)
  FROM dbo.departments s WITH (TABLOCKX,HOLDLOCK);
  INSERT etl.bootstrap_rows(snapshot_id,entity,business_key,payload)
  SELECT @snapshot_id,N'categories',s.category_id,(SELECT s.category_id, s.department_id, s.category_name FOR JSON PATH, WITHOUT_ARRAY_WRAPPER, INCLUDE_NULL_VALUES)
  FROM dbo.categories s WITH (TABLOCKX,HOLDLOCK);
  INSERT etl.bootstrap_rows(snapshot_id,entity,business_key,payload)
  SELECT @snapshot_id,N'customers',s.customer_id,(SELECT s.customer_id, s.customer_name, s.email FOR JSON PATH, WITHOUT_ARRAY_WRAPPER, INCLUDE_NULL_VALUES)
  FROM dbo.customers s WITH (TABLOCKX,HOLDLOCK);
  INSERT etl.bootstrap_rows(snapshot_id,entity,business_key,payload)
  SELECT @snapshot_id,N'products',s.product_id,(SELECT s.product_id, s.category_id, s.product_name, s.list_price FOR JSON PATH, WITHOUT_ARRAY_WRAPPER, INCLUDE_NULL_VALUES)
  FROM dbo.products s WITH (TABLOCKX,HOLDLOCK);
  INSERT etl.bootstrap_rows(snapshot_id,entity,business_key,payload)
  SELECT @snapshot_id,N'order_items',s.order_item_id,(SELECT s.order_item_id, s.order_id, s.customer_id, s.product_id, s.order_date, s.quantity, s.unit_price, s.discount_pct FOR JSON PATH, WITHOUT_ARRAY_WRAPPER, INCLUDE_NULL_VALUES)
  FROM dbo.order_items s WITH (TABLOCKX,HOLDLOCK);
  INSERT etl.bootstrap_fence(snapshot_id) VALUES(@snapshot_id);
  COMMIT;
 END TRY
 BEGIN CATCH
  IF XACT_STATE()<>0 ROLLBACK;
  THROW;
 END CATCH;
END;
GO
CREATE OR ALTER PROCEDURE etl.usp_plan_window @last_lsn varchar(22), @bootstrap_id nvarchar(36)
WITH EXECUTE AS OWNER
AS
BEGIN
 SET NOCOUNT ON;
 DECLARE @mode char(1), @lo binary(10), @hi binary(10), @last binary(10), @max binary(10)=sys.fn_cdc_get_max_lsn();
 IF @max IS NULL OR @max=0x00000000000000000000 THROW 51002,'CDC capture not ready',1;
 IF @last_lsn=''
 BEGIN
  IF TRY_CONVERT(uniqueidentifier,@bootstrap_id) IS NULL THROW 51003,'First run requires sealed bootstrap ID',1;
  SELECT @hi=__$start_lsn FROM cdc.etl_bootstrap_fence_CT WHERE snapshot_id=TRY_CONVERT(uniqueidentifier,@bootstrap_id) AND __$operation=2;
  IF @hi IS NULL THROW 51004,'Bootstrap fence not captured or expired',1;
  SET @mode='F'; SET @lo=sys.fn_cdc_increment_lsn(@hi);
 END
 ELSE
 BEGIN
  IF @bootstrap_id<>'' THROW 51005,'Bootstrap not allowed on initialized warehouse',1;
  SET @last=TRY_CONVERT(binary(10),@last_lsn,1);
  IF @last IS NULL OR @last>@max THROW 51006,'Invalid checkpoint or CDC reset',1;
  SET @hi=@max; SET @lo=sys.fn_cdc_increment_lsn(@last);
  SET @mode=CASE WHEN @lo>@hi THEN 'N' ELSE 'D' END;
 END;
 -- Fail closed if ANY capture instance lost the required range.
 IF sys.fn_cdc_get_min_lsn('dbo_departments')=0x00000000000000000000 OR (@lo<=@max AND @lo<sys.fn_cdc_get_min_lsn('dbo_departments')) THROW 51007,'CDC retention gap: departments',1;
 IF sys.fn_cdc_get_min_lsn('dbo_categories')=0x00000000000000000000 OR (@lo<=@max AND @lo<sys.fn_cdc_get_min_lsn('dbo_categories')) THROW 51007,'CDC retention gap: categories',1;
 IF sys.fn_cdc_get_min_lsn('dbo_customers')=0x00000000000000000000 OR (@lo<=@max AND @lo<sys.fn_cdc_get_min_lsn('dbo_customers')) THROW 51007,'CDC retention gap: customers',1;
 IF sys.fn_cdc_get_min_lsn('dbo_products')=0x00000000000000000000 OR (@lo<=@max AND @lo<sys.fn_cdc_get_min_lsn('dbo_products')) THROW 51007,'CDC retention gap: products',1;
 IF sys.fn_cdc_get_min_lsn('dbo_order_items')=0x00000000000000000000 OR (@lo<=@max AND @lo<sys.fn_cdc_get_min_lsn('dbo_order_items')) THROW 51007,'CDC retention gap: order_items',1;
 SELECT @mode AS mode, CONVERT(varchar(22),@lo,1) AS from_lsn, CONVERT(varchar(22),@hi,1) AS to_lsn;
END;
GO
CREATE OR ALTER PROCEDURE etl.usp_extract @entity nvarchar(32), @mode char(1), @from_lsn varchar(22), @to_lsn varchar(22), @bootstrap_id nvarchar(36), @batch_id nvarchar(36)
WITH EXECUTE AS OWNER
AS
BEGIN
 SET NOCOUNT ON;
 DECLARE @lo binary(10)=TRY_CONVERT(binary(10),@from_lsn,1), @hi binary(10)=TRY_CONVERT(binary(10),@to_lsn,1);
 IF @entity NOT IN ('departments','categories','customers','products','order_items') OR @mode NOT IN ('F','D','N') OR @lo IS NULL OR @hi IS NULL OR TRY_CONVERT(uniqueidentifier,@batch_id) IS NULL THROW 51008,'Invalid extraction arguments',1;
 IF @mode='N'
 BEGIN
  SELECT CAST(@batch_id AS nvarchar(36)) batch_id, CAST(@entity AS nvarchar(32)) entity, CAST(NULL AS bigint) business_key, CAST(NULL AS char(1)) operation, CAST(NULL AS nvarchar(max)) payload WHERE 1=0;
  RETURN;
 END;
 IF @mode='F'
 BEGIN
  IF NOT EXISTS(SELECT 1 FROM cdc.etl_bootstrap_fence_CT WHERE snapshot_id=TRY_CONVERT(uniqueidentifier,@bootstrap_id) AND __$start_lsn=@hi AND __$operation=2) THROW 51009,'Bootstrap fence missing',1;
  SELECT @batch_id batch_id, @entity entity, business_key, CAST('U' AS char(1)) operation, payload FROM etl.bootstrap_rows WHERE snapshot_id=TRY_CONVERT(uniqueidentifier,@bootstrap_id) AND entity=@entity;
  RETURN;
 END;
 IF @lo>@hi OR @hi>sys.fn_cdc_get_max_lsn() OR @lo<sys.fn_cdc_get_min_lsn('dbo_'+@entity) THROW 51010,'CDC range invalid or expired during extract',1;
 IF @entity='departments'
 BEGIN
  SELECT @batch_id batch_id,@entity entity,c.department_id business_key,CAST(CASE WHEN c.__$operation=1 THEN 'D' ELSE 'U' END AS char(1)) operation,
  CASE WHEN c.__$operation=1 THEN NULL ELSE (SELECT c.department_id, c.department_name FOR JSON PATH, WITHOUT_ARRAY_WRAPPER, INCLUDE_NULL_VALUES) END payload
  FROM cdc.fn_cdc_get_net_changes_dbo_departments(@lo,@hi,'all with merge') c;
  RETURN;
 END;
 IF @entity='categories'
 BEGIN
  SELECT @batch_id batch_id,@entity entity,c.category_id business_key,CAST(CASE WHEN c.__$operation=1 THEN 'D' ELSE 'U' END AS char(1)) operation,
  CASE WHEN c.__$operation=1 THEN NULL ELSE (SELECT c.category_id, c.department_id, c.category_name FOR JSON PATH, WITHOUT_ARRAY_WRAPPER, INCLUDE_NULL_VALUES) END payload
  FROM cdc.fn_cdc_get_net_changes_dbo_categories(@lo,@hi,'all with merge') c;
  RETURN;
 END;
 IF @entity='customers'
 BEGIN
  SELECT @batch_id batch_id,@entity entity,c.customer_id business_key,CAST(CASE WHEN c.__$operation=1 THEN 'D' ELSE 'U' END AS char(1)) operation,
  CASE WHEN c.__$operation=1 THEN NULL ELSE (SELECT c.customer_id, c.customer_name, c.email FOR JSON PATH, WITHOUT_ARRAY_WRAPPER, INCLUDE_NULL_VALUES) END payload
  FROM cdc.fn_cdc_get_net_changes_dbo_customers(@lo,@hi,'all with merge') c;
  RETURN;
 END;
 IF @entity='products'
 BEGIN
  SELECT @batch_id batch_id,@entity entity,c.product_id business_key,CAST(CASE WHEN c.__$operation=1 THEN 'D' ELSE 'U' END AS char(1)) operation,
  CASE WHEN c.__$operation=1 THEN NULL ELSE (SELECT c.product_id, c.category_id, c.product_name, c.list_price FOR JSON PATH, WITHOUT_ARRAY_WRAPPER, INCLUDE_NULL_VALUES) END payload
  FROM cdc.fn_cdc_get_net_changes_dbo_products(@lo,@hi,'all with merge') c;
  RETURN;
 END;
 IF @entity='order_items'
 BEGIN
  SELECT @batch_id batch_id,@entity entity,c.order_item_id business_key,CAST(CASE WHEN c.__$operation=1 THEN 'D' ELSE 'U' END AS char(1)) operation,
  CASE WHEN c.__$operation=1 THEN NULL ELSE (SELECT c.order_item_id, c.order_id, c.customer_id, c.product_id, c.order_date, c.quantity, c.unit_price, c.discount_pct FOR JSON PATH, WITHOUT_ARRAY_WRAPPER, INCLUDE_NULL_VALUES) END payload
  FROM cdc.fn_cdc_get_net_changes_dbo_order_items(@lo,@hi,'all with merge') c;
  RETURN;
 END;
END;
GO
