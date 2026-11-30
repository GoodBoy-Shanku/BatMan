# Retail Data Platform — ADF + Azure Databricks

**Enterprise-oriented reference implementation** | DEV → TEST → PROD

Azure SQL `retail_db` → ADF native SQL CDC extraction (Copy Activity × 5) → ADLS Gen2 Parquet landing → Databricks Bronze Delta → Silver Delta → Gold Delta. Azure DevOps validates, builds and promotes one versioned artifact. This repository is not a live deployment; names and platform dependencies require configuration. The included offline checks pass; actual cloud integration must pass before production use.

## 1. Architecture and contracts

```mermaid
flowchart TD
  S[Azure SQL retail_db: 5 source tables] --> C[ADF: five parallel Copy activities]
  V[Azure Key Vault: SQL runtime password] -.-> C
  W[SQL etl.feed_state: persisted CDC window] --> C
  C --> L[ADLS landing/retail/entity/batch_id=runid]
  L --> B[Databricks Bronze: retail_changes Delta]
  B --> SI[Silver: 5 current-state Delta tables]
  SI --> G[Gold: 4 SCD1 dimensions and fact_sales]
  G --> Q[Reconcile and audit]
  Q --> K[ADF: commit SQL checkpoint]
  K --> W
```

| Source | Silver | Gold | Business key | CDC |
|---|---|---|---|---|
| departments | departments | dim_department | department_id | I/U/D |
| categories | categories | dim_category | category_id | I/U/D |
| customers | customers | dim_customer | customer_id | I/U/D |
| products | products | dim_product | product_id | I/U/D |
| order_items | order_items | fact_sales | order_item_id | I/U/D |

Source schema is intentionally adapted from conventional retail_db: order_items includes customer_id and order_date to keep exactly five tables. Immutable business keys; PK/FK constraints at source. Gold uses source keys (not surrogate keys), snowflake relationships, SCD Type 1 and soft deletes. Fact grain = order line. Fact net_amount = round(quantity × unit_price × (100 − discount_pct)/100, 2). Names trimmed; email normalized to lowercase; types and mandatory fields validated. Financial amounts are in a single assumed currency; add currency and rounding policy for real financial systems. Customer PII exists in all layers: restrict access, retention and masking to approved policy.

Landing stores the exact extracted envelope in Parquet: batch_id, entity, business_key, operation (U or D), payload JSON. Bronze retains **net** changes for each closed CDC window, not every individual transaction event. A source update and insert are represented by U (upsert); delete by D. CDC `all with merge` intentionally coalesces multiple changes to one key within a window. For complete event history, use all-changes CDC with LSN/sequence ordering instead; do not claim this is a forensic audit log. Silver preserves tombstones and last applied high LSN. Gold stores tombstones too; reporting queries should use `WHERE NOT is_deleted`. Bronze is raw net-change history; raw landing is per attempted ADF run. No SQL sink database is used.

## 2. Repository map

```
adf/                       ADF Studio Git root; native JSON resources
  pipeline/                MASTER, WINDOW, HEALTH
  dataset/                 Azure SQL and parameterized Parquet
  linkedService/           SQL, Key Vault, ADLS, Databricks
  integrationRuntime/      IR_RETAIL (self-hosted)
  trigger/                 15-minute stopped-by-default schedule
  arm-template-parameters-definition.json
metadata/entities.json     five table contracts and target names
sql/source/                ordered schema, CDC and control migrations; demo seed
  001_schema_cdc.sql
  002_extract.sql
  003_runtime_contract.sql
  004_control.sql
  demo_seed.sql            DEV/TEST only
databricks/               importable Python notebooks
  process_batch.py         Bronze, Silver, Gold cells
  health.py                environment checks
infrastructure/main.bicep  application Azure resources and private endpoints
config/                    non-secret environment examples
deployment/               generator, migrations, secrets, bootstrap and release
  templates/               reusable Azure DevOps deployment stage
tests/                    offline structural tests + cloud integration suite
azure-pipelines.yml        build and three environment stages
```

The `adf/` files are real ADF JSON definitions, not pseudocode. `deployment/generate_adf.py` generates consistent pipeline definitions from entity metadata. Edit the generator and entity contract when changing generated resources; regenerate and review diffs. ADF Studio users can edit other definitions directly. The notebook schema must change with metadata; local checks detect drift. Keep infrastructure and transformations outside the ADF root.

## 3. Platform prerequisites (one set per environment)

- Azure subscription/resource group, approved VNet, private endpoint subnet and linked private DNS zones (SQL, Key Vault, DFS, Blob); private agents with DNS/routing. Use separate resource groups, source databases, vaults, storage and Databricks workspaces/catalogs. No production source is connected to DEV/TEST.
- Existing Azure Databricks Premium workspace attached to Unity Catalog, reachable from the self-hosted IR and private release agent. A dedicated UC-compatible interactive compute cluster per environment is intentionally selected for this reference, with a supported LTS runtime, auto termination, cluster policy and no personal credentials. Use a policy-controlled job cluster or Databricks Job for further production isolation. ADF MSI must be able to attach and run notebooks. Test SQL warehouse is required for automated Gold assertions.
- ADF system identity; add it to the Databricks workspace as a service principal, assign required Azure Databricks workspace Contributor access for the MSI linked service per Microsoft guidance, and grant workspace notebook read/run and compute attach permissions. Lock `/Shared/retail-etl` ACLs to release identity (edit) and runtime identity (run); confirm inherited permissions. Restrict ad hoc pipeline runs, especially internal PL_RETAIL_WINDOW, to controlled operators. Only one ADF master and one writer may target a feed/catalog. No notebook or child-pipeline direct execution in production.
- SHIR current supported release (ADLS managed identity support required), 64-bit Java runtime for Parquet, network routes to SQL/ADLS/Key Vault/Databricks/ADF endpoints. At least two nodes in PROD. Register using ADF Manage > Integration runtimes. Registration keys are sensitive; do not commit or log them. ADF control-plane access is enabled in Bicep for SHIR registration/authoring; platform may disable after configuring ADF private endpoints and private DNS. SQL, storage and vault public access are disabled.
- Azure DevOps private Linux agents: Python 3.11+, ODBC Driver 18, Azure CLI, access to Azure SQL/Databricks/Key Vault, artifact and package feeds. Release service connections use workload identity federation; grant narrow ARM deployment permissions and SQL migration permissions (initial CDC enable requires authorized DB owner). Separate ongoing deployment and DBA privileges in a real production organization. For this reference, the release identity runs approved idempotent SQL migrations; coordinate DBA approval.
- UC admin must create environment catalog and schemas with managed storage and external location for landing using the access connector managed identity. This is platform provisioning, not a per-release application step.

## 4. Initial provisioning (repeat DEV, TEST, PROD)

### 4.1 Provision Azure resources

Review `infrastructure/main.bicep`. It creates ADF with MSI, SHIR definition, source SQL server/database, Key Vault, ADLS Gen2 storage (`landing`, `lake`), Databricks access connector, private endpoints and RBAC. It assumes the network and Databricks workspace already exist. Use Azure Portal deployment or Azure CLI from a trusted operator context. Supply actual resource names and resource IDs, Entra SQL administrator and a secure administrator password parameter sourced from your platform vault; never commit a plaintext parameter file. Example non-secret argument shape:

```bash
az deployment group create --resource-group rg-retail-dev \
  --template-file infrastructure/main.bicep \
  --parameters @/secure/operator-managed/dev.parameters.json
```

The parameter file must be maintained outside Git; prefer an ARM Key Vault reference for sourceAdminPassword. Select an approved production SQL tier, replication redundancy and disaster recovery policy rather than the reference defaults. Provision existing workspace/compute/network per enterprise platform standards. Storage account uses LRS by default; production needs availability/DR review. The Bicep template does not create private agents, SHIR VMs, workspace or Unity Catalog objects. See `infrastructure/parameters.example.json` for required fields, without credentials. Deploy with an identity authorized to assign RBAC.

### 4.2 Unity Catalog setup

In Catalog Explorer, create a storage credential backed by the access connector output (Azure managed identity). Create two external locations: landing root at `abfss://landing@<account>.dfs.core.windows.net/` and managed root at `abfss://lake@<account>.dfs.core.windows.net/`. Grant required external location privileges to runtime/platform principals. Create `retail_dev` (or `retail_test`/`retail_prod`) with managed location in `lake`. Create schemas `bronze`, `silver`, `gold`, `ops`. Give runtime service principal USE CATALOG, USE SCHEMA, CREATE TABLE, SELECT and MODIFY as required; allow READ FILES on landing. On a fresh catalog the runtime owns tables it creates. Restrict direct landing access and grant report users only approved Gold access. Give TEST release identity read access to Gold plus CAN USE on TEST SQL warehouse. Verify private network access from Databricks compute to ADLS. Create `landing/retail` directory (for example through an authorized storage operator from private network).

### 4.3 Source setup and password provisioning

From the repository on a private agent/operator machine authenticated with Azure CLI:

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
export SOURCE_SERVER='<actual-server>.database.windows.net'
export SOURCE_DATABASE='retail_db'
export KEY_VAULT_NAME='<actual-vault>'
python deployment/migrate.py
python deployment/setup_users.py --confirm
```

`setup_users.py` generates a strong SQL contained-user password in memory and saves it to Key Vault secret `retail-source-password`. The runtime SQL user has EXECUTE rights on four stored procedures only; it is not db_owner. The Azure SQL admin password is a separate platform secret. The ADF SQL linked service reads the runtime secret from the environment's own vault; ADLS and Databricks use managed identity (no PAT/account key). Keep triggers stopped during secret rotation (`--rotate --confirm`), rerun health before resuming, and reconcile if SQL/vault update is interrupted. Operator identity must have appropriate SQL user creation and vault secret write permissions. Test SQL source from SHIR; verify storage and notebook access before a release. ADF health tests actual SQL and Databricks connectivity but first successful copy is the end-to-end write test.

Optional DEV/TEST only: run `sql/source/demo_seed.sql` using your approved SQL client before bootstrap. Never seed PROD with synthetic rows. In real production source, obtain authorization before enabling CDC/creating the source-side control tables. Bootstrap briefly locks all five source tables while creating an immutable snapshot; assess load and coordinate maintenance window.

## 5. CI/CD setup in Azure DevOps

1. Push repository to a new Azure Repos Git repository. Configure ADF **DEV only** Git integration with collaboration branch `main` and root `/adf`. Disable manual publish for the team or restrict it. TEST and PROD run from deployed artifacts, not Git integration.
2. Configure protected main, PR review and build validation branch policy (Azure Repos PR validation is configured via policy, not YAML `pr`). Require successful Build. Feature branches and PRs for all pipeline, notebook, SQL and metadata changes.
3. Create `retail-dev-build` variable group with `DEV_FACTORY_RESOURCE_ID` (full ARM resource ID). Create `retail-dev`, `retail-test`, `retail-prod` groups from `config/*.example.json`, with actual values; variable names match YAML. `KEY_VAULT_NAME` is only needed for initial manual user setup. No runtime password variables needed.
4. Create workload identity service connections `sc-retail-dev`, `sc-retail-test`, `sc-retail-prod` and private agent pools `Retail-Private-Agents-DEV`, `Retail-Private-Agents-TEST`, `Retail-Private-Agents-PROD`. Authorize only required pipelines.
5. Create Azure DevOps environments `retail-dev`, `retail-test`, `retail-prod`. Add exclusive lock checks to all; set TEST and PROD approvals/checks, branch restrictions, and PROD separation of duties. Approvals/checks are configured outside YAML, not enabled automatically by this repository. Enable retention for release artifacts. Configure a build pipeline using `azure-pipelines.yml`.
6. Build runs eight static checks, Python syntax checks, Microsoft ADF utilities validate/export and packages one SHA256-manifested release. On first approved dependency install, generate and commit `package-lock.json` (`npm install --package-lock-only`), then make npm ci mandatory in your organization. DEV → TEST → PROD deployment stages consume the same artifact, substitute environment settings, stop triggers, drain runs, migrate SQL, import notebooks, deploy ADF ARM, execute health, optionally bootstrap and test. Databricks notebook source is deployed via SDK (not Databricks bundles, because ADF owns orchestration). The stable notebook path is only overwritten during a drained release; prior artifacts are retained for rollback. Deployment identity must be a workspace principal with notebook import rights and Azure CLI auth supported. No separate Databricks scheduler.
7. Keep `ENABLE_TRIGGER=false` initially for all stages. `AUTO_BOOTSTRAP=true` authorizes first-load locks; TEST defaults to true. DEV and PROD default false. For first DEV/PROD bootstrap, either approve auto-bootstrap in the variable group and release or run `bootstrap.py --confirm` as described below. Production stage should not start schedules until baseline reconciliation and explicit approval. Once initialized, set `ENABLE_TRIGGER=true` in the appropriate environment and rerun an approved release.

### Manual first run (if not auto-bootstrapped)

Set SOURCE_SERVER, SOURCE_DATABASE, SUBSCRIPTION_ID, RESOURCE_GROUP, FACTORY_NAME from environment group and authenticate Azure CLI. After successful deploy and health:

```bash
python deployment/bootstrap.py --confirm
```

If first run fails, use the snapshot ID printed by the script:

```bash
python deployment/bootstrap.py --confirm --snapshot-id <same-snapshot-id>
```

A pending F window requires that exact bootstrap ID. Do not create another snapshot while a pending window exists. Run master once without bootstrap_id to catch up. A new source fence marker becomes visible asynchronously; bootstrap waits up to 15 minutes. If capture is stalled, investigate CDC before retrying. For normal D window replay, simply run PL_RETAIL_MASTER again (not child, not partial ADF rerun from failed activity). ADF master concurrency is 1. Run from Trigger Now or Azure CLI after deployment. All five Copy activities use run-specific landing paths, no copy retry within a run (partial files cannot contaminate another run). ADF trigger is 15 minutes, UTC. Tune interval to actual runtime and manage queue backlog.

## 6. CDC correctness and recovery

- Initial source snapshot is transactionally sealed with a CDC-enabled fence row. Table locks stay to commit; the fence's commit LSN is the starting checkpoint. First load does not mix live source reads and a potentially earlier CDC watermark.
- Normal batch uses `sys.fn_cdc_increment_lsn(last_lsn)` through `sys.fn_cdc_get_max_lsn()` inclusive. `etl.usp_begin_batch` persists the mode/range and reuses it on retry. SQL source validates min/max LSNs, prevents retention-gap skipping and refuses invalid state. N mode = no new valid LSN window, no copy.
- Bronze stores a logical fixed-window history; replay validates equality and deduplicates by window/entity/key. Silver and Gold MERGE with per-row high LSN guard and tombstones. All five copy counts are reconciled against Parquet (zero reported rows may produce no file). Gold changed keys are compared to expected transformed records. SQL checkpoint advances only after notebook success via compare-and-set transaction; SQL `etl.batch_history` is the authoritative committed ledger. `ops.batch_audit` means Databricks READY_TO_COMMIT, not necessarily SQL commit. No automatic data loss skip.
- Delta is transactional **per table only**. Silver/Gold may be partially visible during processing or after a failed run. There is no multi-table atomic publish in this design. For consumers requiring consistent snapshots, gate consumption while the feed is pending or implement version-pinned published snapshots driven by the committed ledger. Do not expose unfiltered live tables as transactionally consistent warehouse snapshots. This is a documented production acceptance item.
- CDC cleanup retention is seven days (example). Monitor capture lag, last committed LSN age and source log/storage growth. If retention gap occurs, stop trigger, preserve evidence and use approved rebaseline into a new catalog/feed; never blindly set checkpoint to current max. A full rebuild into existing tables does not automatically remove absent keys; rebuild in a fresh catalog with fresh feed state under a controlled cutover. Protect landing and Bronze with retention, access and backup policies; snapshot rows/fences also contain PII and require approved purge after successful bootstrap and recovery window.
- Rollback: stop trigger, drain ADF and Databricks runs, redeploy previously approved artifact to same environment, verify backward compatibility and health, resume only after approval. Do not reset CDC state or Delta versions independently; if incorrect data was committed, repair with an audited compensating operation or rebuild/replay from preserved data. SQL migrations are additive; destructive migrations require separate plan. ARM incremental deployment does not automatically delete removed resources; review and explicitly remove retired resources in a controlled release. Trigger and child pipeline names are fixed for this reference.

## 7. Testing and acceptance

Local:
```bash
python -m unittest discover -s tests -p test_repository.py -v
python -m compileall -q deployment tests databricks
```
CI additionally runs actual Microsoft ADF utilities validation/export and ARM validation in release. TEST stage requires a real isolated SQL source, Databricks workspace and SQL warehouse. `tests/test_integration.py` uses unique synthetic business keys, writes all five entities, waits for CDC capture using a marker, runs ADF, checks inserted Gold rows, trims/lowercases, validates net sales amount, updates customer and fact, deletes all five records and validates soft deletes and absence of duplicates. Test evidence is published to Azure DevOps. Failed tests block PROD. No synthetic mutation tests run in PROD. Failed TEST may leave fixture data; clean up under TEST operator control, never reset shared state.

Before production approval, also execute documented failure and performance scenarios in `docs/acceptance.md` (not automated in this reference). Apply cost, latency, availability and privacy policies for your actual workload. The repository has not been executed against a live Azure environment; no deployment success is claimed.

## 8. Official documentation

- Azure SQL CDC: https://learn.microsoft.com/en-us/azure/azure-sql/database/change-data-capture-overview
- ADLS Gen2 ADF connector: https://learn.microsoft.com/en-us/azure/data-factory/connector-azure-data-lake-storage
- ADF Parquet: https://learn.microsoft.com/en-us/azure/data-factory/format-parquet
- Databricks notebook activity: https://learn.microsoft.com/en-us/azure/data-factory/transform-data-databricks-notebook
- ADF CI/CD: https://learn.microsoft.com/en-us/azure/data-factory/continuous-integration-delivery
- Automated ADF export: https://learn.microsoft.com/en-us/azure/data-factory/continuous-integration-delivery-improvements
- Unity Catalog external locations: https://learn.microsoft.com/en-us/azure/databricks/connect/unity-catalog/cloud-storage/manage-external-locations
