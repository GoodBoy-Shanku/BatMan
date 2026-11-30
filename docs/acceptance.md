# Release acceptance and operational runbook

| Test | Expected | Execution |
|---|---|---|
| Source schema / native CDC enabled | five capture instances and fence | SQL migration + health |
| Initial snapshot | exact source snapshot counts; all five Gold tables | bootstrap and reconcile against etl.bootstrap_rows |
| All five insert/update/delete | correct values and tombstones | automated TEST integration |
| No-op / repeated run | no duplicates; monotonic checkpoint | automated TEST integration |
| Fault after one Copy | SQL pending window unchanged; new landing run path | manual TEST fault injection; stop trigger |
| Fault after partial Silver/Gold | checkpoint unchanged; same LSN window replay converges | manual TEST fault injection with disposable test notebook, restore approved code |
| Commit request fails after notebook success | replay converges without duplicates; SQL ledger authoritative | manual TEST network fault or temporary procedure execute denial |
| CDC retention expired | pipeline fails closed | isolated TEST source with shortened retention; restore after exercise |
| Bad data, invalid source payload / FK | notebook fails and no checkpoint advance | isolated TEST fixture; repair via approved process |
| Rotation | SQL runtime password only in Vault; no leak, health and copy pass | manual TEST |
| Concurrent invocations | master serializes, child direct calls prevented | manual TEST access / concurrency check |
| Production-scale batch | within SLA, no unacceptable backlog, costs within budget | load-test representative data and concurrency |
| Recovery drill | previous artifact and data repair verified | manual TEST |

Operational checks: ADF Monitor pipeline/activity failures, SHIR availability, Azure SQL CDC capture lag/retention, Azure SQL `etl.feed_state` pending range, `etl.batch_history`, Databricks notebook logs/Delta history, `ops.batch_audit` READY_TO_COMMIT. Create Azure Monitor diagnostic settings and alerts in your existing observability platform. Diagnostic log sink and alert rules are platform prerequisites and are not provisioned by this reference. Protect secure activity inputs and outputs and PII in logs. For PROD, document owner, severity, SLA, escalation, data quality thresholds, retention, DR and rollback responsibilities.

Example SQL status queries (source DBA):
```sql
SELECT * FROM etl.feed_state;
SELECT TOP 20 * FROM etl.batch_history ORDER BY committed_utc DESC;
SELECT sys.fn_cdc_get_max_lsn() AS captured_high;
```

Example Databricks queries (substitute catalog):
```sql
SELECT * FROM retail_dev.ops.batch_audit ORDER BY completed_utc DESC;
SELECT count(*) FROM retail_dev.gold.fact_sales WHERE NOT is_deleted;
SELECT sum(net_amount) FROM retail_dev.gold.fact_sales WHERE NOT is_deleted;
```

Never manually advance an LSN, run the internal child pipeline directly, or restart from a failed Copy activity in production. Master replay with a new ADF run ID is the supported retry path. If a fixed pending window becomes invalid, halt and escalate; rebaseline with a fresh feed/catalog using an approved runbook. If the first bootstrap failed, reuse the sealed snapshot ID. If CDC source is unavailable, keep the checkpoint unchanged. Preserve release artifact checksums and the exact source commit used for every release.
