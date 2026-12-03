-- Run in the METADATA database AFTER 01_create_control_tables.sql.
-- Objects used by PL_Master_Full_Load and PL_Copy_SqlTable_To_ADLS.
-- Safe to re-run.

------------------------------------------------------------------------------
-- 1. Metadata guard rails
------------------------------------------------------------------------------
IF NOT EXISTS (SELECT 1 FROM sys.check_constraints
               WHERE name = N'CK_ETL_Config_LoadType' AND parent_object_id = OBJECT_ID(N'dbo.ETL_Config'))
    ALTER TABLE dbo.ETL_Config WITH CHECK
        ADD CONSTRAINT CK_ETL_Config_LoadType CHECK (LoadType IN ('FULL', 'INCREMENTAL'));
GO

-- Two metadata rows must never write to the same ADLS folder.
-- (Fails if duplicates already exist: fix the data, then re-run.)
IF NOT EXISTS (SELECT 1 FROM sys.indexes
               WHERE name = N'UX_ETL_Config_Target' AND object_id = OBJECT_ID(N'dbo.ETL_Config'))
    CREATE UNIQUE INDEX UX_ETL_Config_Target ON dbo.ETL_Config (TargetContainer, TargetFolder);
GO

------------------------------------------------------------------------------
-- 2. Audit columns needed by the full-load flow
------------------------------------------------------------------------------
IF COL_LENGTH(N'dbo.ETL_Audit', N'MasterRunID') IS NULL
    ALTER TABLE dbo.ETL_Audit ADD MasterRunID VARCHAR(100) NULL;
GO
IF COL_LENGTH(N'dbo.ETL_Audit', N'RowsRead') IS NULL
    ALTER TABLE dbo.ETL_Audit ADD RowsRead BIGINT NULL;
GO
IF COL_LENGTH(N'dbo.ETL_Audit', N'TargetPath') IS NULL
    ALTER TABLE dbo.ETL_Audit ADD TargetPath VARCHAR(1000) NULL;
GO

------------------------------------------------------------------------------
-- 3. Lookup procedure (called by PL_Master_Full_Load / Lookup_Config)
--    @ConfigID = 0 -> all active rows of @LoadType; otherwise only that row.
------------------------------------------------------------------------------
CREATE OR ALTER PROCEDURE dbo.usp_ETL_GetActiveTables
(
    @LoadType VARCHAR(20) = 'FULL',
    @ConfigID INT = 0
)
AS
BEGIN
    SET NOCOUNT ON;

    SELECT
        ConfigID,
        SourceSchema,
        SourceTable,
        TargetContainer,
        TargetFolder
    FROM dbo.ETL_Config
    WHERE IsActive = 1
      AND LoadType = @LoadType
      AND (@ConfigID = 0 OR ConfigID = @ConfigID)
    ORDER BY ConfigID;
END;
GO

------------------------------------------------------------------------------
-- 4. Audit procedure (called by PL_Copy_SqlTable_To_ADLS / Log_Success, Log_Failure)
------------------------------------------------------------------------------
CREATE OR ALTER PROCEDURE dbo.usp_ETL_LogCopyResult
(
    @ConfigID      INT,
    @PipelineName  VARCHAR(200),
    @RunID         VARCHAR(100),
    @MasterRunID   VARCHAR(100),
    @SourceTable   VARCHAR(300),
    @TargetPath    VARCHAR(1000),
    @Status        VARCHAR(30),
    @StartTime     DATETIME2(7),
    @RowsRead      BIGINT        = NULL,
    @RowsCopied    BIGINT        = NULL,
    @ErrorMessage  NVARCHAR(MAX) = NULL
)
AS
BEGIN
    SET NOCOUNT ON;

    INSERT INTO dbo.ETL_Audit
    (
        ConfigID, PipelineName, SourceTable, RunID, MasterRunID,
        StartTime, EndTime, RowsRead, RowsCopied, TargetPath,
        Status, ErrorMessage
    )
    VALUES
    (
        @ConfigID, @PipelineName, @SourceTable, @RunID, @MasterRunID,
        @StartTime, SYSUTCDATETIME(), @RowsRead, @RowsCopied, @TargetPath,
        @Status, LEFT(@ErrorMessage, 4000)
    );
END;
GO
