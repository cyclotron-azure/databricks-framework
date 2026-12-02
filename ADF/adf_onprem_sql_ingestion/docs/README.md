# ADF: Azure SQL Database to ADLS Gen2 full load

`PL_Master_Full_Load` reads active FULL configurations using
`dbo.usp_ETL_GetActiveTables`. It calls `PL_Copy_SqlTable_To_ADLS` for each
table. The child writes Parquet and logs success or failure using
`dbo.usp_ETL_LogCopyResult`.

## Full-load resources

| Resource | Purpose |
|---|---|
| `LS_AzureSQL_Source` | Azure SQL source connection |
| `LS_AzureSQL_Metadata` | Azure SQL metadata and audit connection |
| `LS_AzureADLS_FullLoad` | ADLS Gen2 destination connection |
| `DS_AzureSQL_Source` | Parameterized Azure SQL source table |
| `DS_AzureSQL_Metadata` | Azure SQL metadata dataset |
| `DS_AzureADLS_FullLoad` | Parameterized Parquet destination |
| `PL_Master_Full_Load` | Metadata lookup and per-table orchestration |
| `PL_Copy_SqlTable_To_ADLS` | Table copy and audit |

The legacy on-prem resources and draft incremental pipeline remain separate and
are not used by the full-load flow.

## Connection assumptions to confirm

Both SQL linked services target `sql-server-db-framework.database.windows.net`,
database `sql-db-framework`. The destination is
`adlscyclotroninsights.dfs.core.windows.net`. The templates assume the
`dfcyclotroninsights` system-assigned managed identity for both SQL and ADLS.
They omit `connectVia`, selecting the default Azure integration runtime. They do
not include passwords, storage keys or Key Vault references.

Confirm the existing factory's linked-service names, authentication methods,
identity, integration runtime, and network route before using these templates.
The default Azure IR works only when it can reach both services. Private
endpoints may require the existing managed virtual network IR and managed private
endpoints, or an appropriately connected self-hosted IR. Do not change firewall
settings without the network owner's approval.

The chosen identity needs SELECT on the configured source table and EXECUTE on
both metadata procedures; ownership chaining or appropriate underlying table
permissions must permit those procedures to read `ETL_Config` and write
`ETL_Audit`. It also needs ADLS write access through RBAC and, where applicable,
ACLs. Confirm that the metadata tables and procedures already exist. Do not run
SQL setup or grant scripts against the live database as part of this test.

## Output and audit

Each child pipeline run uses its own run ID in the output path:

```text
raw/azuresql_test/pipelinetest/load_date=<UTC date>/run_id=<child run id>/PipelineTest.parquet
```

The audit `RunID` is the child run ID and `MasterRunID` is passed from the master
pipeline. Standalone runs default `MasterRunID` to `manual`; their output is still
isolated by the child run ID. Retries within the same child run use the same path.
Do not consume failed or partial output. Select a successful audit record and
its `TargetPath` rather than reading all snapshot folders together.

The master defaults to `ConfigID = 0`, which processes all active FULL rows.
Use `ConfigID = 1` for the targeted test in `docs/TEST_RUNBOOK.md`.

## Local checks

From the repository root:

```text
python ADF/adf_onprem_sql_ingestion/tools/validate_adf.py
python -m pytest -q tests/test_adf_definitions.py
```

The validator also checks legacy draft resources and may report their
placeholders or warnings. These offline checks do not validate Azure schema,
permissions, network access, actual database objects or copy results.