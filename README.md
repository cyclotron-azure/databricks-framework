# Databricks Medallion Framework

Config-driven ingestion and medallion lakehouse on Azure.

```text
Azure SQL -> ADF (metadata-driven full load) -> ADLS Gen2 raw Parquet
Azure SQL -> Lakehouse Federation -> Databricks bronze -> silver -> gold -> platinum
```

## How it works

- `dbo.ETL_Config` lists the tables to ingest. `PL_Master_Full_Load` reads active FULL rows and runs `PL_Copy_SqlTable_To_ADLS` per table, writing snappy Parquet to `raw/<system>/<schema>/<table>/load_date=.../run_id=.../`. Every copy is logged to `dbo.ETL_Audit`.
- Onboarding a new table is one `ETL_Config` row. No pipeline changes.
- All secrets live in Azure Key Vault and are referenced by the linked services. No credentials in Git.
- Databricks builds Delta tables in Unity Catalog (`dbcyclotroninsights`): bronze (raw + lineage columns), silver (cleaned, conformed), gold (aggregates), platinum (KPI views). Refresh runs as job `job_medallion_contosoretail_refresh` on a serverless SQL warehouse.
- A platinum star schema (`platinum.DimDate/DimCustomer/DimProduct/FactSales`) is served from SQL for BI.

## Repository structure

```text
ADF/adf_onprem_sql_ingestion/
  linkedService/  dataset/  pipeline/   ADF resources (Git mode)
  sql/01..07                            control tables, procs, sample schema, star schema
  tools/validate_adf.py                 offline validator
  docs/                                 flow docs and test runbook
Notebooks/                              reference notebooks (upsert, SQL R/W, DQ engine)
src/bronze|silver|gold/                 PySpark medallion transformations
src/databricks_unit_test_framework/     bundle job code
tests/                                  pytest suites (ADF definitions + unit tests)
databricks.yml, resources/jobs.yml      Databricks Asset Bundle
```

## SQL setup order

Run in `sql-db-framework`: `01_create_control_tables.sql`, `04_full_load_framework.sql`, `06_sample_sales_schema.sql`, `07_platinum_star_schema.sql` (all idempotent).

## Local validation

Requires Python 3.10+ and a JDK (PySpark tests).

```bash
uv sync
python ADF/adf_onprem_sql_ingestion/tools/validate_adf.py
uv run pytest -q tests/test_adf_definitions.py
uv run pytest -q tests/unit
```

## Databricks

```bash
databricks bundle validate --target dev
databricks bundle deploy --target dev
```

Workspace objects: SQL warehouse `wh-insights-xs`, UC connection `sql_db_framework`, foreign catalog `contosoretail_src`, notebook `/Shared/databricks-framework/nb_medallion_contosoretail`, job `job_medallion_contosoretail_refresh`.

## Required permissions

| Principal | Role | Scope |
|---|---|---|
| ADF managed identity | Key Vault Secrets User | key vault |
| ADF (via Key Vault) | account key / SQL login | storage, database |
| AzureDatabricks service principal | Key Vault Secrets User | key vault |
| Pending: ADF managed identity | Storage Blob Data Contributor | storage account |
| Pending: Databricks access connector | Storage Blob Data Contributor | storage account |

## Design principle

Keep business logic in `src/` as testable functions. Notebooks stay thin entry points. Configuration drives behavior.
