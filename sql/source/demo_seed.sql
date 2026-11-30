-- DEV/TEST only, never run against production. Fixed example rows.
SET XACT_ABORT ON;
BEGIN TRAN;
IF NOT EXISTS(SELECT 1 FROM dbo.departments WHERE department_id=1) INSERT dbo.departments VALUES(1,N' Electronics ');
IF NOT EXISTS(SELECT 1 FROM dbo.categories WHERE category_id=10) INSERT dbo.categories VALUES(10,1,N'Accessories');
IF NOT EXISTS(SELECT 1 FROM dbo.customers WHERE customer_id=100) INSERT dbo.customers VALUES(100,N' Test Customer ',N'TEST@EXAMPLE.INVALID');
IF NOT EXISTS(SELECT 1 FROM dbo.products WHERE product_id=1000) INSERT dbo.products VALUES(1000,10,N' Keyboard ',1500.00);
IF NOT EXISTS(SELECT 1 FROM dbo.order_items WHERE order_item_id=10000) INSERT dbo.order_items VALUES(10000,5000,100,1000,'2026-01-01',2,1500,10);
COMMIT;
