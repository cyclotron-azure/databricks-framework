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
`adlscyclotroninsights.dfs.core.windows.net`. The SQL linked services use SQL
authentication, and the ADLS linked service uses an account key. Both retrieve
their secrets through `LS_AzureKeyVault`; secret values are not in the templates.
The factory identity needs permission to read those Key Vault secrets. The linked
services omit `connectVia`, selecting the default Azure integration runtime.

Confirm the existing factory's linked-service names, authentication methods,
identity, integration runtime, and network route before using these templates.
The default Azure IR works only when it can reach both services. Private
endpoints may require the existing managed virtual network IR and managed private
endpoints, or an appropriately connected self-hosted IR. Do not change firewall
settings without the network owner's approval.

The SQL login needs SELECT on the configured source table and EXECUTE on
both metadata procedures; ownership chaining or appropriate underlying table
permissions must permit those procedures to read `ETL_Config` and write
`ETL_Audit`. The storage account key provides the configured ADLS access; if
authentication is changed to managed identity, grant the identity appropriate
RBAC and, where applicable, ACLs. Confirm that the metadata tables and
procedures already exist. Do not run SQL setup or grant scripts against the live
database as part of this test.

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

## Optional retail orchestration

The existing SQL-fed `PL_Retail_End_To_End` is a separate, manually invoked pipeline. It waits for
`PL_Master_Full_Load`, then runs a Databricks job, then calls
`dbo.usp_ETL_RefreshSqlPlatinum`. Each activity requires its predecessor to
succeed. It has no trigger and does not change the existing pipelines or job.

Its Databricks notebook still reads SQL via Lakehouse Federation; the SQL
Platinum procedure also reads SQL `sales` tables directly. Neither reads the
Parquet copied by the first step, so sequencing does not guarantee that the
three outputs contain the same snapshot. The separate opt-in Parquet-fed
alternative is described below.

### Setup and safety

1. In a disposable SQL test database with the existing `sales` and `platinum`
   schemas, have the database owner review and execute
   `sql/08_refresh_sql_platinum.sql` to create the procedure. Creating the
   procedure does not execute it. The procedure assumes the tables already
   exist; do not run `07_platinum_star_schema.sql` against an existing
   environment merely to create them, because it deletes and reloads data.
2. Test the procedure in the disposable database, including a successful
   update and insert, preservation of existing `CustomerKey`, `ProductKey` and
   `SalesKey` values, duplicate order/product pairs, and rollback on failure.
   The existing fact table has no `SalesOrderDetailID`: the procedure matches
   existing facts by `(SalesOrderID, ProductID)` and refuses duplicate pairs.
   Confirm this business key is appropriate for the actual data. It refuses to
   delete existing dimensions or facts and fails if existing rows no longer
   match eligible source data; source deletions, product substitutions and
   duplicate lines require a separately designed migration. It also fails if
   a source table is empty or another invocation holds the refresh lock.
   `DimDate` adds missing order dates only; it does not fill a continuous
   calendar. Existing BI consumers and external dependencies must be reviewed.
3. Only after successful isolated testing and approval, deploy the procedure
   to `sql-db-framework`. The SQL login used by `LS_AzureSQL_Metadata` needs
   `EXECUTE` on the procedure and appropriate permissions on its underlying
   objects, including any needed for its application lock. Have the database
   owner grant the least required privileges; do not put credentials in Git.
4. `LS_Databricks_Retail` uses the Data Factory system-assigned managed
   identity. In the current workspace, that identity was added and granted
   `CAN_MANAGE_RUN` on the existing retail job. Verify the identity and job
   permission separately in other environments. Test the linked service and
   validate the pipeline in ADF Studio; the offline validator does not check
   Databricks activity schemas or cloud permissions.
5. After review, publish the new ADF linked service and pipeline. Do not start
   the pipeline while any of these prerequisites remain unverified.

### Run and verify

1. In ADF Studio, run `PL_Retail_End_To_End` with a confirmed active FULL
   `ConfigID` and the selected job ID. The existing retail job ID is
   `496663913057565`; verify it in the target workspace before use. `ConfigID=0`
   copies **every** active FULL configuration, including unrelated tables.
   A specific ID copies only that table, but the Databricks job and SQL
   procedure still refresh the entire retail dataset.
2. In Monitor, verify the copy, Databricks job, and SQL procedure activities
   all succeeded. Check the child master run's audit rows and inspect the exact
   successful Parquet paths. If a stage fails, later stages do not run; a
   failure can still leave earlier stages completed.
3. Verify Databricks outputs separately, then compare SQL source and Platinum:

   ```sql
   SELECT s.ProductID, s.ProductName AS SourceName,
          p.ProductName AS PlatinumName, p.ProductKey, p.LoadDate
   FROM sales.Product s
   LEFT JOIN platinum.DimProduct p ON p.ProductID = s.ProductID
   WHERE s.ProductID = 1;
   ```

The procedure transaction protects the SQL refresh itself, not the preceding
ADF and Databricks operations. Existing standalone refresh jobs and the legacy
reload script do not acquire its application lock and must not run concurrently.

## Optional Parquet-fed retail orchestration

The separate `PL_Retail_Parquet_End_To_End` is an opt-in alternative; the
existing SQL-fed pipeline, notebook and job remain unchanged. It copies active
FULL rows using `PL_Master_Full_Load` with `ConfigID=0`, obtains the child master
run ID from the Execute Pipeline activity output, calls
`dbo.usp_ETL_GetRetailParquetPaths`, starts the new Parquet job with the
returned paths and row counts, then runs `dbo.usp_ETL_RefreshSqlPlatinum`.
The lookup fails unless there is exactly one successful audit record with a
valid distinct exact `raw` Parquet path and row count for each of the four retail
tables in that master run. Failed, missing, duplicate and glob paths are rejected.

`Notebooks/nb_medallion_contosoretail_parquet.sql` checks that all four
individual Parquet files are readable and their counts match the audit before
replacing any Bronze table. It then uses the existing Silver, Gold and
Databricks Platinum transformations. Failures after writes begin can still
leave partially refreshed objects; there is no cross-table transaction. The
new and existing Databricks jobs replace the same objects. Their separate
pipeline concurrency settings do not prevent overlap: coordinate or disable
other refreshes during a run. The
separate SQL Platinum procedure continues to read the SQL sales tables. Even
when all copies share a master run, concurrent source updates can produce
different point-in-time contents across the four files and SQL Platinum.

### Setup and test before deployment

1. Review the pipeline, the SQL procedure in
   `sql/09_get_retail_parquet_paths.sql`, the new notebook and the bundle job
   `retail_medallion_parquet_refresh`. No Azure resources are changed by
   checking out these files. Creating the procedure does not run a refresh.
2. In a **disposable** database, deploy the reviewed SQL objects and run
   `tests/integration/test_retail_parquet_paths.sql`. It tests successful,
   missing, failed, duplicate and glob-path audit records and rolls back its
   test data. It requires SQL Server/Azure SQL and has not been run by the
   offline ADF validator. The ADF metadata account needs approved `EXECUTE` on
   the new procedure and access to its dependencies as determined by the DBA.
3. Validate the new SQL notebook and bundle job against a test workspace and a
   test catalog. The notebook currently targets the fixed catalog
   `dbcyclotroninsights` and replaces existing tables and views; change the
   target for an isolated test. Confirm SQL warehouse availability, the
   notebook job parameter markers, `read_files` behavior, target privileges,
   ownership/replacement permissions, and `READ FILES` for the job Run as
   identity. Review the `ext_adls_raw` permissions; do not leave a broad
   all-account-users grant unless explicitly approved.
4. Deploy the new bundle job and record **its** job ID. It is different from
   the existing Federation job. Give the ADF identity the approved permission
   to run this new job. Do not pass the existing Federation job ID: that job
   does not use these Parquet paths.
5. After reviewing every active FULL configuration, validate and deploy the
   new ADF pipeline. `ConfigID=0` includes unrelated active configurations,
   and any copy failure prevents the later stages. Supply the new Parquet job
ID. The lookup's storage account is fixed to match `LS_AzureADLS_FullLoad`;
update both definitions together when deploying to another environment.
Verify in ADF Monitor that
   the Execute Pipeline output property `pipelineRunId` equals the
   `MasterRunID` recorded by the child copies in this factory.
6. In an isolated environment, test a successful run, each missing or failed
   copy, duplicate audit records, an inaccessible file and a mismatched count.
   Verify that the Databricks job does not start on lookup failure and that
   no Bronze table changes when preflight fails. Compare all Bronze row counts
   with the audit, check downstream results and verify SQL Platinum keys remain
   unchanged. Test error handling and role permissions before production.

The standalone local validator and static tests do not establish ADF runtime
schema, Databricks SQL parameter support, Azure permissions or end-to-end
correctness. Do not deploy, publish, schedule or run against shared data
without explicit approval.