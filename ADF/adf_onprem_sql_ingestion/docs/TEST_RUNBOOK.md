# Azure SQL to ADLS full-load test

Do not run setup scripts, change metadata, permissions, firewall settings, or
publish as part of these steps. Obtain the necessary approvals for a debug run,
which writes to ADLS and adds audit records. Do not use `ConfigID = 0` in a
shared environment: it processes every active FULL configuration.

## 1. Confirm connections and prerequisites

In `dfcyclotroninsights`, compare the working Azure SQL and ADLS linked-service
settings with the three full-load templates. Confirm their authentication,
identity, IR, network route, SQL permissions and ADLS permissions as described in
`README.md`. Run ADF Studio **Validate all** and test the connections. A
connection test does not prove that the copy and audit have the required access.

Using an authorized read-only SQL connection to
`sql-server-db-framework.database.windows.net / sql-db-framework`, check:

```sql
SELECT ConfigID, SourceSchema, SourceTable, TargetContainer, TargetFolder,
       LoadType, IsActive
FROM dbo.ETL_Config
WHERE ConfigID = 1;

SELECT COUNT_BIG(*) AS SourceRows FROM dbo.PipelineTest;
```

The row must be active, FULL, and map `dbo.PipelineTest` to container `raw` and
folder `azuresql_test/pipelinetest`. The expected source count is 3. If any
value differs, stop and ask the database owner; do not change it during this
test. Confirm the lookup and audit procedures already exist and are executable.

## 2. Run one full load

Select the branch containing these definitions in ADF Studio. Debug
`PL_Master_Full_Load` with `ConfigID = 1`. Expect one lookup row, one child
pipeline, and 3 rows read and copied. Record the master and child run IDs.

Check for a successful audit row without modifying the database:

```sql
SELECT TOP (20) ConfigID, Status, RowsRead, RowsCopied, TargetPath,
       MasterRunID, RunID, StartTime, EndTime, ErrorMessage
FROM dbo.ETL_Audit
WHERE ConfigID = 1
ORDER BY AuditID DESC;
```

Match both run IDs and expect `SUCCEEDED`, 3 rows read and 3 copied. Confirm
that `TargetPath` matches:

```text
raw/azuresql_test/pipelinetest/load_date=<UTC date>/run_id=<child run ID>/PipelineTest.parquet
```

Inspect the Parquet file with an authorized reader and independently verify
the 3 rows. Do not treat ADF's row counts alone as an independent file check.

## 3. Verify repeat and standalone runs

Debug the master again with `ConfigID = 1`. Confirm the second child run ID,
audit row and output folder differ and the first file remains unchanged.

For standalone testing, obtain approval and debug `PL_Copy_SqlTable_To_ADLS`
twice with ConfigID 1, schema `dbo`, table `PipelineTest`, container `raw` and
folder `azuresql_test/pipelinetest`. The default `MasterRunId` is `manual`.
Confirm distinct child run IDs and output paths; audit `RunID` matches each
child run and `MasterRunID` is `manual`. Do not reuse the output of a failed run.

## 4. Failure behavior

Use an isolated test environment or a separately approved test configuration to
exercise a missing source table. Verify `Log_Failure` writes a FAILED audit row,
then `Fail_Copy` fails the child and master. Do not alter ConfigID 1 or any
unrelated configuration to induce failure. For a no-match test, use a confirmed
unused ConfigID and expect `NO_ACTIVE_TABLES` without a copy.

Mixed-table testing with `ConfigID = 0` requires an isolated metadata database
containing only approved test rows. Never disable unrelated configurations.