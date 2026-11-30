# Databricks notebook source
import re
for k in ('catalog','landing_root'): dbutils.widgets.text(k,'')
cat=dbutils.widgets.get('catalog'); root=dbutils.widgets.get('landing_root')
assert re.fullmatch(r'[a-z][a-z0-9_]{2,62}',cat)
assert re.fullmatch(r'abfss://landing@[a-z0-9]+\.dfs\.core\.windows\.net/retail',root)
# Landing directory must exist (platform creates it). No sensitive rows returned.
dbutils.fs.ls(root)
for layer in ('bronze','silver','gold','ops'):
    spark.sql(f'SHOW TABLES IN `{cat}`.`{layer}`').count()
# Confirm runtime has table-write permission, not merely catalog visibility.
spark.sql(f'CREATE TABLE IF NOT EXISTS `{cat}`.`ops`.`release_health` (checked_at TIMESTAMP) USING DELTA')
spark.sql(f'INSERT INTO `{cat}`.`ops`.`release_health` VALUES (current_timestamp())')
dbutils.notebook.exit('OK')
