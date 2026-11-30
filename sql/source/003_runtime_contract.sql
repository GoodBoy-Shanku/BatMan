-- Validate deployment prerequisites; do not silently recreate capture instances or reset checkpoints.
IF (SELECT COUNT(*) FROM cdc.change_tables WHERE capture_instance IN ('dbo_departments','dbo_categories','dbo_customers','dbo_products','dbo_order_items') AND supports_net_changes=1)<>5 THROW 51020,'Missing CDC net-change capture instance',1;
GO
