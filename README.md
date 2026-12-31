# Databricks Medallion Framework

Config-driven ingestion and medallion lakehouse on Azure.

```text
Azure SQL -> ADF (metadata-driven full load) -> ADLS Gen2 raw Parquet
Azure SQL -> Lakehouse Federation -> Databricks bronze -> silver -> gold -> platinum
ADF successful retail copies -> audited Parquet paths -> Databricks bronze -> silver -> gold -> platinum
```

## How it works

- `dbo.ETL_Config` lists the tables to ingest. `PL_Master_Full_Load` reads active FULL rows and runs `PL_Copy_SqlTable_To_ADLS` per table, writing snappy Parquet to `raw/<system>/<schema>/<table>/load_date=.../run_id=.../`. Every copy is logged to `dbo.ETL_Audit`.
- Onboarding a new table for full-load ingestion requires one `ETL_Config` row
  and the necessary source and storage permissions. The retail transformations
  and refresh job do not automatically process newly registered tables.
- All secrets live in Azure Key Vault and are referenced by the linked services. No credentials in Git.
- The retail refresh notebook reads the source SQL tables through Lakehouse
  Federation, not from landed Parquet. It creates Bronze, Silver and Gold
  tables and Platinum views in Unity Catalog (`dbcyclotroninsights`). The
  existing workspace job is `job_medallion_contosoretail_refresh`.
- A separate, opt-in Parquet implementation passes four successful paths and
  row counts from one ADF master run to a new Databricks job. It is local
  deployment code, not a change to the existing workspace job, and requires
  environment validation before use. The SQL Platinum refresh still reads SQL.
- A platinum star schema (`platinum.DimDate/DimCustomer/DimProduct/FactSales`) is served from SQL for BI.

## Repository structure

```text
ADF/adf_onprem_sql_ingestion/
  linkedService/  dataset/  pipeline/   ADF resources (Git mode)
  sql/                                  control tables, refresh and path lookup procedures
  tools/validate_adf.py                 offline validator
  docs/                                 flow docs and test runbook
Notebooks/                              reference notebooks (upsert, SQL R/W, DQ engine)
src/bronze|silver|gold/                 PySpark medallion transformations
src/databricks_unit_test_framework/     bundle job code
tests/                                  pytest suites (ADF definitions + unit tests)
databricks.yml, resources/jobs.yml      Databricks Asset Bundle
```

## SQL setup order

For a new, approved environment, review `01_create_control_tables.sql`,
`04_full_load_framework.sql`, and `06_sample_sales_schema.sql` in that order.
The sample script creates and seeds retail data and configuration rows.
`07_platinum_star_schema.sql` is optional and deletes and reloads the SQL
Platinum tables; it is separate from the Databricks Platinum views. Do not run
these scripts against an existing database without approval and a backup.

## Local validation

Requires Python 3.10+ and a JDK (PySpark tests).

```bash
uv sync
python ADF/adf_onprem_sql_ingestion/tools/validate_adf.py
uv run pytest -q tests/test_adf_definitions.py
uv run pytest -q tests/unit
```

## Databricks

The checked-in [retail notebook](Notebooks/nb_medallion_contosoretail.sql)
captures the existing Federation-based refresh, including its fixed source and
target catalog names. `resources/jobs.yml` also defines a bundle-managed retail
job. It is a separate job from the existing workspace job; deploying it does not
update the existing job automatically. Review the notebook and target
environment before deploying or running it: it replaces tables and views.

To validate and deploy the bundle, configure Databricks CLI authentication,
set `BUNDLE_VAR_databricks_host` to the workspace URL and
`BUNDLE_VAR_warehouse_id` to a usable SQL warehouse ID, then run:

```powershell
databricks bundle validate --target dev
databricks bundle deploy --target dev
```

For stage or prod, also set `BUNDLE_VAR_service_principal_name` and review the
target permissions. A `.env` file is not required and is not automatically
loaded by this project. Never commit credentials.

Existing workspace objects include SQL warehouse `wh-insights-xs`, UC
connection `sql_db_framework`, foreign catalog `contosoretail_src`, notebook
`/Shared/databricks-framework/nb_medallion_contosoretail`, and job
`job_medallion_contosoretail_refresh`.

## Running and checking the retail process

These are two currently separate flows, not a fully connected Parquet-to-Delta
pipeline. Run only in an approved environment; ADF copies create files and audit
rows, and the Databricks notebook replaces tables and views.

1. Confirm Azure SQL `sql-db-framework` is online, the four `sales` source
   tables and metadata procedures exist, and the active FULL configuration rows
   are correct. If the database is paused, an authorized owner must resume it;
   resuming may incur charges. Check SQL, Key Vault and network permissions.
2. In ADF Studio, test `LS_AzureSQL_Source`, `LS_AzureSQL_Metadata`,
   `LS_AzureADLS_FullLoad`, and the Key Vault connection. Validate the factory.
   The SQL connections use Key Vault-backed SQL authentication; storage uses a
   Key Vault-backed account key.
3. Use a confirmed retail `ConfigID` to run `PL_Master_Full_Load` and record its
   master run ID. Repeat for other approved retail IDs. Do not use `ConfigID=0`
   in a shared factory unless all active FULL rows are approved for execution.
4. In SQL, check `dbo.ETL_Audit` for a `SUCCEEDED` record for each child run,
   matching `MasterRunID`, row counts and `TargetPath`. In ADLS, independently
   inspect those exact Parquet files and compare their contents with the source.
   Do not consume a failed or partial copy.
5. In Databricks, confirm the Federation connection, source catalog, target
   catalog and schemas, warehouse and permissions. Run the existing
   `job_medallion_contosoretail_refresh` only after approval. It reads SQL via
   Federation; it does not consume the files from step 4. The separate
   `PL_Retail_End_To_End` pipeline can trigger this SQL-fed job.
6. Check the Databricks job run result and query
   `dbcyclotroninsights.platinum.v_executive_kpis` and
   `dbcyclotroninsights.platinum.v_top_customers`. Reconcile counts and totals
   with the SQL source and review Bronze, Silver and Gold outputs. A successful
   job status alone does not establish data correctness.

An opt-in implementation of the connected path is now provided separately:
`PL_Retail_Parquet_End_To_End`, `dbo.usp_ETL_GetRetailParquetPaths` and the
bundle-managed `retail_medallion_parquet_refresh` job. It requires exactly one
successful audit entry for each retail table from the same child master run.
The notebook checks all four files' row counts before replacing Bronze tables.
See the [Parquet setup and safety instructions](ADF/adf_onprem_sql_ingestion/docs/README.md#optional-parquet-fed-retail-orchestration).
Verify deployment and end-to-end testing in the target environment before use.
Four copies in one ADF run are not necessarily a transactionally consistent SQL snapshot.
The example `src/bronze/ingestion.py` selects the largest run ID within the
latest date rather than consulting the audit; it is not used by the new flow.

An optional, separate ADF orchestration pipeline and a key-preserving SQL
Platinum refresh procedure are also included; verify each target deployment.
See the [ADF setup and safety instructions](ADF/adf_onprem_sql_ingestion/docs/README.md#optional-retail-orchestration)
before deploying or running them.

## Required permissions

| Principal | Role | Scope |
|---|---|---|
| ADF managed identity | Key Vault Secrets User | key vault |
| ADF (via Key Vault) | account key / SQL login | storage, database |
| AzureDatabricks service principal | Key Vault Secrets User | key vault |
| Databricks access connector | approved Azure storage data access | `raw` container and required account scope |
| Parquet job Run as | READ FILES and target-object privileges | external location and target catalog/schemas |

## Design principle

Keep business logic in `src/` as testable functions. Notebooks stay thin entry points. Configuration drives behavior.
