-- Run only in a disposable SQL test database after 01, 04, and 09.
-- The transaction rolls back its audit records, including after a test failure.
SET NOCOUNT ON;
SET XACT_ABORT OFF;

BEGIN TRY
    BEGIN TRANSACTION;

    DECLARE @RunID VARCHAR(100) = CONVERT(VARCHAR(36), NEWID());
    DECLARE @Paths TABLE
    (
        CustomerPath VARCHAR(1200), CustomerRows BIGINT,
        ProductPath VARCHAR(1200), ProductRows BIGINT,
        SalesOrderHeaderPath VARCHAR(1200), SalesOrderHeaderRows BIGINT,
        SalesOrderDetailPath VARCHAR(1200), SalesOrderDetailRows BIGINT
    );

    INSERT INTO dbo.ETL_Audit (MasterRunID, SourceTable, Status, RowsCopied, TargetPath)
    VALUES
        (@RunID, 'sales.Customer', 'SUCCEEDED', 10, 'raw/test/customer.parquet'),
        (@RunID, 'sales.Product', 'SUCCEEDED', 12, 'raw/test/product.parquet'),
        (@RunID, 'sales.SalesOrderHeader', 'SUCCEEDED', 15, 'raw/test/header.parquet'),
        (@RunID, 'sales.SalesOrderDetail', 'SUCCEEDED', 20, 'raw/test/detail.parquet');

    INSERT INTO @Paths
    EXEC dbo.usp_ETL_GetRetailParquetPaths @MasterRunID = @RunID, @StorageAccount = 'testaccount';

    IF NOT EXISTS
    (
        SELECT 1 FROM @Paths
        WHERE CustomerPath = 'abfss://raw@testaccount.dfs.core.windows.net/test/customer.parquet'
          AND CustomerRows = 10
          AND ProductPath = 'abfss://raw@testaccount.dfs.core.windows.net/test/product.parquet'
          AND ProductRows = 12
          AND SalesOrderHeaderPath = 'abfss://raw@testaccount.dfs.core.windows.net/test/header.parquet'
          AND SalesOrderHeaderRows = 15
          AND SalesOrderDetailPath = 'abfss://raw@testaccount.dfs.core.windows.net/test/detail.parquet'
          AND SalesOrderDetailRows = 20
    )
        THROW 52000, 'The successful retail paths or counts were incorrect.', 1;

    DECLARE @Error INT = 0;
    DELETE FROM dbo.ETL_Audit WHERE MasterRunID = @RunID AND SourceTable = 'sales.Product';
    BEGIN TRY
        EXEC dbo.usp_ETL_GetRetailParquetPaths @MasterRunID = @RunID, @StorageAccount = 'testaccount';
    END TRY
    BEGIN CATCH
        SET @Error = ERROR_NUMBER();
    END CATCH;
    IF @Error <> 51002 THROW 52001, 'A missing retail table was not rejected.', 1;

    INSERT INTO dbo.ETL_Audit (MasterRunID, SourceTable, Status, RowsCopied, TargetPath)
    VALUES (@RunID, 'sales.Product', 'FAILED', 12, 'raw/test/product.parquet');
    SET @Error = 0;
    BEGIN TRY
        EXEC dbo.usp_ETL_GetRetailParquetPaths @MasterRunID = @RunID, @StorageAccount = 'testaccount';
    END TRY
    BEGIN CATCH
        SET @Error = ERROR_NUMBER();
    END CATCH;
    IF @Error <> 51003 THROW 52002, 'A failed copy was not rejected.', 1;

    UPDATE dbo.ETL_Audit SET Status = 'SUCCEEDED', TargetPath = 'raw/test/*.parquet'
    WHERE MasterRunID = @RunID AND SourceTable = 'sales.Product';
    SET @Error = 0;
    BEGIN TRY
        EXEC dbo.usp_ETL_GetRetailParquetPaths @MasterRunID = @RunID, @StorageAccount = 'testaccount';
    END TRY
    BEGIN CATCH
        SET @Error = ERROR_NUMBER();
    END CATCH;
    IF @Error <> 51003 THROW 52003, 'A glob path was not rejected.', 1;

    UPDATE dbo.ETL_Audit SET TargetPath = 'raw/test/product.parquet', RowsCopied = NULL
    WHERE MasterRunID = @RunID AND SourceTable = 'sales.Product';
    SET @Error = 0;
    BEGIN TRY
        EXEC dbo.usp_ETL_GetRetailParquetPaths @MasterRunID = @RunID, @StorageAccount = 'testaccount';
    END TRY
    BEGIN CATCH
        SET @Error = ERROR_NUMBER();
    END CATCH;
    IF @Error <> 51003 THROW 52004, 'A missing row count was not rejected.', 1;

    UPDATE dbo.ETL_Audit SET RowsCopied = 12, TargetPath = 'raw/test/customer.parquet'
    WHERE MasterRunID = @RunID AND SourceTable = 'sales.Product';
    SET @Error = 0;
    BEGIN TRY
        EXEC dbo.usp_ETL_GetRetailParquetPaths @MasterRunID = @RunID, @StorageAccount = 'testaccount';
    END TRY
    BEGIN CATCH
        SET @Error = ERROR_NUMBER();
    END CATCH;
    IF @Error <> 51003 THROW 52005, 'A reused Parquet path was not rejected.', 1;

    UPDATE dbo.ETL_Audit SET TargetPath = 'raw/test/product.parquet'
    WHERE MasterRunID = @RunID AND SourceTable = 'sales.Product';
    INSERT INTO dbo.ETL_Audit (MasterRunID, SourceTable, Status, RowsCopied, TargetPath)
    VALUES (@RunID, 'sales.Product', 'SUCCEEDED', 12, 'raw/test/product2.parquet');
    SET @Error = 0;
    BEGIN TRY
        EXEC dbo.usp_ETL_GetRetailParquetPaths @MasterRunID = @RunID, @StorageAccount = 'testaccount';
    END TRY
    BEGIN CATCH
        SET @Error = ERROR_NUMBER();
    END CATCH;
    IF @Error <> 51002 THROW 52006, 'A duplicate retail table was not rejected.', 1;

    ROLLBACK TRANSACTION;
    PRINT 'Retail Parquet path tests passed.';
END TRY
BEGIN CATCH
    IF XACT_STATE() <> 0 ROLLBACK TRANSACTION;
    THROW;
END CATCH;
