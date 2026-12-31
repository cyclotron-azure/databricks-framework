-- Deploy after the sales and platinum tables exist. Creating the procedure
-- does not refresh data. Grant EXECUTE separately to the ADF SQL login.
CREATE OR ALTER PROCEDURE dbo.usp_ETL_RefreshSqlPlatinum
(
    @LockTimeoutMs INT = 0
)
AS
BEGIN
    SET NOCOUNT ON;
    IF @@TRANCOUNT <> 0
        THROW 51007, 'Run the SQL Platinum refresh without an existing transaction.', 1;
    SET XACT_ABORT ON;
    SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;

    BEGIN TRY
        BEGIN TRANSACTION;

        DECLARE @LockResult INT;
        EXEC @LockResult = sys.sp_getapplock
            @Resource = N'platinum.usp_ETL_RefreshSqlPlatinum',
            @LockMode = N'Exclusive',
            @LockOwner = N'Transaction',
            @LockTimeout = @LockTimeoutMs;

        IF @LockResult < 0
            THROW 51000, 'Could not acquire the SQL Platinum refresh lock.', 1;

        IF NOT EXISTS (SELECT 1 FROM sales.Customer)
           OR NOT EXISTS (SELECT 1 FROM sales.Product)
           OR NOT EXISTS (SELECT 1 FROM sales.SalesOrderHeader)
           OR NOT EXISTS (SELECT 1 FROM sales.SalesOrderDetail)
            THROW 51001, 'A retail source table is empty; refusing the refresh.', 1;

        -- The existing fact table has no SalesOrderDetailID. Only reconcile
        -- order/product pairs when they uniquely identify a source line.
        IF EXISTS (
            SELECT 1 FROM sales.SalesOrderDetail
            GROUP BY SalesOrderID, ProductID HAVING COUNT_BIG(*) > 1
        )
            THROW 51002, 'Duplicate source order/product pairs cannot be reconciled safely.', 1;

        IF EXISTS (
            SELECT 1 FROM platinum.FactSales
            GROUP BY SalesOrderID, ProductKey HAVING COUNT_BIG(*) > 1
        )
            THROW 51003, 'Duplicate Platinum order/product pairs cannot be reconciled safely.', 1;

        IF EXISTS (
            SELECT 1
            FROM sales.SalesOrderHeader h
            LEFT JOIN sales.Customer c ON c.CustomerID = h.CustomerID
            WHERE c.CustomerID IS NULL
        ) OR EXISTS (
            SELECT 1
            FROM sales.SalesOrderDetail d
            LEFT JOIN sales.SalesOrderHeader h ON h.SalesOrderID = d.SalesOrderID
            LEFT JOIN sales.Product p ON p.ProductID = d.ProductID
            WHERE h.SalesOrderID IS NULL OR p.ProductID IS NULL
        )
            THROW 51008, 'Retail source relationships are incomplete; refusing the refresh.', 1;

        IF EXISTS (
            SELECT 1 FROM platinum.DimCustomer c
            WHERE NOT EXISTS (SELECT 1 FROM sales.Customer s WHERE s.CustomerID = c.CustomerID)
        )
            THROW 51004, 'A Platinum customer is missing from the source; deletion requires review.', 1;

        IF EXISTS (
            SELECT 1 FROM platinum.DimProduct p
            WHERE NOT EXISTS (
                SELECT 1 FROM sales.Product s
                WHERE s.ProductID = p.ProductID AND s.ListPrice > 0
            )
        )
            THROW 51005, 'A Platinum product is missing or ineligible; deletion requires review.', 1;

        IF EXISTS (
            SELECT 1
            FROM platinum.FactSales f
            LEFT JOIN platinum.DimProduct p ON p.ProductKey = f.ProductKey
            WHERE p.ProductKey IS NULL OR NOT EXISTS (
                SELECT 1
                FROM sales.SalesOrderDetail d
                JOIN sales.Product s ON s.ProductID = d.ProductID AND s.ListPrice > 0
                WHERE d.SalesOrderID = f.SalesOrderID AND d.ProductID = p.ProductID
            )
        )
            THROW 51006, 'A Platinum sale is missing from the source; deletion requires review.', 1;

        UPDATE c
        SET FullName = LTRIM(RTRIM(s.FirstName)) + N' ' + LTRIM(RTRIM(s.LastName)),
            Email = LOWER(LTRIM(RTRIM(s.Email))),
            City = s.City,
            StateProvince = s.StateProvince,
            CountryRegion = s.CountryRegion,
            LoadDate = SYSUTCDATETIME()
        FROM platinum.DimCustomer c
        JOIN sales.Customer s ON s.CustomerID = c.CustomerID;

        INSERT INTO platinum.DimCustomer
            (CustomerID, FullName, Email, City, StateProvince, CountryRegion)
        SELECT s.CustomerID, LTRIM(RTRIM(s.FirstName)) + N' ' + LTRIM(RTRIM(s.LastName)),
               LOWER(LTRIM(RTRIM(s.Email))), s.City, s.StateProvince, s.CountryRegion
        FROM sales.Customer s
        WHERE NOT EXISTS (
            SELECT 1 FROM platinum.DimCustomer c WHERE c.CustomerID = s.CustomerID
        );

        UPDATE p
        SET ProductNumber = s.ProductNumber,
            ProductName = s.ProductName,
            Category = s.Category,
            ListPrice = s.ListPrice,
            StandardCost = s.StandardCost,
            GrossMarginPct = ROUND((s.ListPrice - s.StandardCost) / NULLIF(s.ListPrice, 0) * 100, 2),
            IsDiscontinued = s.IsDiscontinued,
            LoadDate = SYSUTCDATETIME()
        FROM platinum.DimProduct p
        JOIN sales.Product s ON s.ProductID = p.ProductID
        WHERE s.ListPrice > 0;

        INSERT INTO platinum.DimProduct
            (ProductID, ProductNumber, ProductName, Category, ListPrice, StandardCost,
             GrossMarginPct, IsDiscontinued)
        SELECT s.ProductID, s.ProductNumber, s.ProductName, s.Category, s.ListPrice,
               s.StandardCost, ROUND((s.ListPrice - s.StandardCost) / NULLIF(s.ListPrice, 0) * 100, 2),
               s.IsDiscontinued
        FROM sales.Product s
        WHERE s.ListPrice > 0
          AND NOT EXISTS (
              SELECT 1 FROM platinum.DimProduct p WHERE p.ProductID = s.ProductID
          );

        INSERT INTO platinum.DimDate
            (DateKey, FullDate, [Year], [Quarter], [Month], MonthName, [Day],
             DayOfWeek, WeekdayName, IsWeekend)
        SELECT DISTINCT
               YEAR(h.OrderDate) * 10000 + MONTH(h.OrderDate) * 100 + DAY(h.OrderDate),
               h.OrderDate, DATEPART(YEAR, h.OrderDate), DATEPART(QUARTER, h.OrderDate),
               DATEPART(MONTH, h.OrderDate), DATENAME(MONTH, h.OrderDate),
               DATEPART(DAY, h.OrderDate), DATEPART(WEEKDAY, h.OrderDate),
               DATENAME(WEEKDAY, h.OrderDate),
               IIF(DATENAME(WEEKDAY, h.OrderDate) IN ('Saturday', 'Sunday'), 1, 0)
        FROM sales.SalesOrderHeader h
        WHERE NOT EXISTS (
            SELECT 1 FROM platinum.DimDate d WHERE d.FullDate = h.OrderDate
        );

        UPDATE f
        SET OrderDateKey = YEAR(h.OrderDate) * 10000 + MONTH(h.OrderDate) * 100 + DAY(h.OrderDate),
            CustomerKey = c.CustomerKey,
            OrderNumber = h.OrderNumber,
            OrderStatus = UPPER(LTRIM(RTRIM(h.OrderStatus))),
            IsCancelled = IIF(UPPER(LTRIM(RTRIM(h.OrderStatus))) = 'CANCELLED', 1, 0),
            OrderQty = d.OrderQty,
            UnitPrice = d.UnitPrice,
            LineTotal = d.LineTotal,
            LoadDate = SYSUTCDATETIME()
        FROM platinum.FactSales f
        JOIN platinum.DimProduct p ON p.ProductKey = f.ProductKey
        JOIN sales.SalesOrderDetail d
          ON d.SalesOrderID = f.SalesOrderID AND d.ProductID = p.ProductID
        JOIN sales.SalesOrderHeader h ON h.SalesOrderID = d.SalesOrderID
        JOIN platinum.DimCustomer c ON c.CustomerID = h.CustomerID;

        INSERT INTO platinum.FactSales
            (OrderDateKey, CustomerKey, ProductKey, SalesOrderID, OrderNumber,
             OrderStatus, IsCancelled, OrderQty, UnitPrice, LineTotal)
        SELECT YEAR(h.OrderDate) * 10000 + MONTH(h.OrderDate) * 100 + DAY(h.OrderDate),
               c.CustomerKey, p.ProductKey, h.SalesOrderID, h.OrderNumber,
               UPPER(LTRIM(RTRIM(h.OrderStatus))),
               IIF(UPPER(LTRIM(RTRIM(h.OrderStatus))) = 'CANCELLED', 1, 0),
               d.OrderQty, d.UnitPrice, d.LineTotal
        FROM sales.SalesOrderDetail d
        JOIN sales.SalesOrderHeader h ON h.SalesOrderID = d.SalesOrderID
        JOIN platinum.DimCustomer c ON c.CustomerID = h.CustomerID
        JOIN platinum.DimProduct p ON p.ProductID = d.ProductID
        WHERE NOT EXISTS (
            SELECT 1 FROM platinum.FactSales f
            WHERE f.SalesOrderID = d.SalesOrderID AND f.ProductKey = p.ProductKey
        );

        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF XACT_STATE() <> 0 ROLLBACK TRANSACTION;
        THROW;
    END CATCH;
END;
GO
