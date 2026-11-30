-- Azure SQL Database: retail_db. Run as authorized schema/CDC administrator.
SET NOCOUNT ON;
IF SCHEMA_ID('etl') IS NULL EXEC('CREATE SCHEMA etl AUTHORIZATION dbo');
GO
IF OBJECT_ID('dbo.departments','U') IS NULL
 CREATE TABLE dbo.departments (
  department_id bigint NOT NULL PRIMARY KEY,
  department_name nvarchar(100) NOT NULL);
GO
IF OBJECT_ID('dbo.categories','U') IS NULL
 CREATE TABLE dbo.categories (
  category_id bigint NOT NULL PRIMARY KEY,
  department_id bigint NOT NULL,
  category_name nvarchar(100) NOT NULL,
  FOREIGN KEY (department_id) REFERENCES dbo.departments(department_id));
GO
IF OBJECT_ID('dbo.customers','U') IS NULL
 CREATE TABLE dbo.customers (
  customer_id bigint NOT NULL PRIMARY KEY,
  customer_name nvarchar(150) NOT NULL,
  email nvarchar(254) NOT NULL);
GO
IF OBJECT_ID('dbo.products','U') IS NULL
 CREATE TABLE dbo.products (
  product_id bigint NOT NULL PRIMARY KEY,
  category_id bigint NOT NULL,
  product_name nvarchar(150) NOT NULL,
  list_price decimal(19,4) NOT NULL CHECK (list_price >= 0),
  FOREIGN KEY (category_id) REFERENCES dbo.categories(category_id));
GO
IF OBJECT_ID('dbo.order_items','U') IS NULL
 CREATE TABLE dbo.order_items (
  order_item_id bigint NOT NULL PRIMARY KEY,
  order_id bigint NOT NULL,
  customer_id bigint NOT NULL,
  product_id bigint NOT NULL,
  order_date date NOT NULL,
  quantity int NOT NULL CHECK (quantity > 0),
  unit_price decimal(19,4) NOT NULL CHECK (unit_price >= 0),
  discount_pct decimal(5,2) NOT NULL CHECK (discount_pct BETWEEN 0 AND 100),
  FOREIGN KEY (customer_id) REFERENCES dbo.customers(customer_id),
  FOREIGN KEY (product_id) REFERENCES dbo.products(product_id));
GO
IF OBJECT_ID('etl.bootstrap_fence','U') IS NULL CREATE TABLE etl.bootstrap_fence(snapshot_id uniqueidentifier NOT NULL PRIMARY KEY, created_utc datetime2(3) NOT NULL DEFAULT SYSUTCDATETIME());
IF OBJECT_ID('etl.bootstrap_rows','U') IS NULL CREATE TABLE etl.bootstrap_rows(snapshot_id uniqueidentifier NOT NULL, entity nvarchar(32) NOT NULL, business_key bigint NOT NULL, payload nvarchar(max) NOT NULL, PRIMARY KEY(snapshot_id,entity,business_key));
GO
IF (SELECT is_cdc_enabled FROM sys.databases WHERE database_id=DB_ID())=0 EXEC sys.sp_cdc_enable_db;
GO
IF NOT EXISTS(SELECT 1 FROM cdc.change_tables WHERE capture_instance='dbo_departments') EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'departments', @capture_instance=N'dbo_departments', @role_name=NULL, @supports_net_changes=1;
GO
IF NOT EXISTS(SELECT 1 FROM cdc.change_tables WHERE capture_instance='dbo_categories') EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'categories', @capture_instance=N'dbo_categories', @role_name=NULL, @supports_net_changes=1;
GO
IF NOT EXISTS(SELECT 1 FROM cdc.change_tables WHERE capture_instance='dbo_customers') EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'customers', @capture_instance=N'dbo_customers', @role_name=NULL, @supports_net_changes=1;
GO
IF NOT EXISTS(SELECT 1 FROM cdc.change_tables WHERE capture_instance='dbo_products') EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'products', @capture_instance=N'dbo_products', @role_name=NULL, @supports_net_changes=1;
GO
IF NOT EXISTS(SELECT 1 FROM cdc.change_tables WHERE capture_instance='dbo_order_items') EXEC sys.sp_cdc_enable_table @source_schema=N'dbo', @source_name=N'order_items', @capture_instance=N'dbo_order_items', @role_name=NULL, @supports_net_changes=1;
GO
IF NOT EXISTS(SELECT 1 FROM cdc.change_tables WHERE capture_instance='etl_bootstrap_fence') EXEC sys.sp_cdc_enable_table @source_schema=N'etl', @source_name=N'bootstrap_fence', @capture_instance=N'etl_bootstrap_fence', @role_name=NULL, @supports_net_changes=0;
GO
-- Keep retention longer than maximum outage + recovery. Seven days is an example, not an SLA.
EXEC sys.sp_cdc_change_job @job_type=N'cleanup', @retention=10080;
GO
