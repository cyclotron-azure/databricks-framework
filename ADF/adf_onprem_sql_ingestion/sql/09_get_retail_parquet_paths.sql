-- Deploy to the metadata database after 01 and 04. Creating this procedure
-- does not start a copy or refresh any data.
CREATE OR ALTER PROCEDURE dbo.usp_ETL_GetRetailParquetPaths
(
    @MasterRunID VARCHAR(100),
    @StorageAccount VARCHAR(24)
)
AS
BEGIN
    SET NOCOUNT ON;

    IF @MasterRunID IS NULL OR LEN(TRIM(@MasterRunID)) = 0 OR @MasterRunID = 'manual'
        THROW 51000, 'A master pipeline run ID is required.', 1;

    IF @StorageAccount IS NULL OR LEN(@StorageAccount) NOT BETWEEN 3 AND 24
       OR @StorageAccount COLLATE Latin1_General_100_BIN2 LIKE '%[^a-z0-9]%'
        THROW 51001, 'A valid lowercase Azure storage account name is required.', 1;

    DECLARE @Copies TABLE
    (
        SourceTable VARCHAR(300) NOT NULL,
        Status VARCHAR(30) NULL,
        TargetPath VARCHAR(1000) NULL,
        RowsCopied BIGINT NULL
    );

    INSERT INTO @Copies (SourceTable, Status, TargetPath, RowsCopied)
    SELECT LOWER(SourceTable), Status, TargetPath, RowsCopied
    FROM dbo.ETL_Audit
    WHERE MasterRunID = @MasterRunID
      AND LOWER(SourceTable) IN
          ('sales.customer', 'sales.product', 'sales.salesorderheader', 'sales.salesorderdetail');

    IF (SELECT COUNT(*) FROM @Copies) <> 4
       OR (SELECT COUNT(DISTINCT SourceTable) FROM @Copies) <> 4
        THROW 51002, 'Exactly one audit record per retail table is required for the master run.', 1;

    IF EXISTS
    (
        SELECT 1
        FROM @Copies
        WHERE Status IS NULL OR Status <> 'SUCCEEDED'
           OR RowsCopied IS NULL OR RowsCopied < 0
           OR TargetPath IS NULL OR TargetPath NOT LIKE 'raw/%.parquet'
           OR TargetPath LIKE '%..%' OR TargetPath LIKE '%\%'
           OR TargetPath LIKE '%[*?{}]%' OR TargetPath LIKE '%[[]%'
           OR TargetPath LIKE '%]%' OR TargetPath LIKE '%[%]%'
    )
       OR (SELECT COUNT(DISTINCT TargetPath) FROM @Copies) <> 4
        THROW 51003, 'Each retail copy must succeed with a row count and a distinct exact raw Parquet path.', 1;

    SELECT
        CONCAT('abfss://raw@', @StorageAccount, '.dfs.core.windows.net/',
               SUBSTRING(c.TargetPath, 5, 1000)) AS CustomerPath,
        c.RowsCopied AS CustomerRows,
        CONCAT('abfss://raw@', @StorageAccount, '.dfs.core.windows.net/',
               SUBSTRING(p.TargetPath, 5, 1000)) AS ProductPath,
        p.RowsCopied AS ProductRows,
        CONCAT('abfss://raw@', @StorageAccount, '.dfs.core.windows.net/',
               SUBSTRING(h.TargetPath, 5, 1000)) AS SalesOrderHeaderPath,
        h.RowsCopied AS SalesOrderHeaderRows,
        CONCAT('abfss://raw@', @StorageAccount, '.dfs.core.windows.net/',
               SUBSTRING(d.TargetPath, 5, 1000)) AS SalesOrderDetailPath,
        d.RowsCopied AS SalesOrderDetailRows
    FROM @Copies c
    CROSS JOIN @Copies p
    CROSS JOIN @Copies h
    CROSS JOIN @Copies d
    WHERE c.SourceTable = 'sales.customer'
      AND p.SourceTable = 'sales.product'
      AND h.SourceTable = 'sales.salesorderheader'
      AND d.SourceTable = 'sales.salesorderdetail';
END;
GO
