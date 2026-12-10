
IF SCHEMA_ID(N'platinum') IS NULL
    EXEC (N'CREATE SCHEMA platinum AUTHORIZATION dbo');
GO

IF OBJECT_ID(N'platinum.DimDate', N'U') IS NULL
CREATE TABLE platinum.DimDate
(
    DateKey         INT          NOT NULL PRIMARY KEY,
    FullDate        DATE         NOT NULL UNIQUE,
    [Year]          SMALLINT     NOT NULL,
    [Quarter]       TINYINT      NOT NULL,
    [Month]         TINYINT      NOT NULL,
    MonthName       VARCHAR(12)  NOT NULL,
    [Day]           TINYINT      NOT NULL,
    DayOfWeek       TINYINT      NOT NULL,
    WeekdayName     VARCHAR(12)  NOT NULL,
    IsWeekend       BIT          NOT NULL
);
GO

IF OBJECT_ID(N'platinum.DimCustomer', N'U') IS NULL
CREATE TABLE platinum.DimCustomer
(
    CustomerKey     INT IDENTITY(1,1) PRIMARY KEY,
    CustomerID      INT           NOT NULL UNIQUE,
    FullName        NVARCHAR(101) NOT NULL,
    Email           NVARCHAR(254) NOT NULL,
    City            NVARCHAR(100) NOT NULL,
    StateProvince   NVARCHAR(50)  NOT NULL,
    CountryRegion   NVARCHAR(50)  NOT NULL,
    LoadDate        DATETIME2(7)  NOT NULL DEFAULT SYSUTCDATETIME()
);
GO

IF OBJECT_ID(N'platinum.DimProduct', N'U') IS NULL
CREATE TABLE platinum.DimProduct
(
    ProductKey      INT IDENTITY(1,1) PRIMARY KEY,
    ProductID       INT           NOT NULL UNIQUE,
    ProductNumber   VARCHAR(25)   NOT NULL,
    ProductName     NVARCHAR(100) NOT NULL,
    Category        NVARCHAR(50)  NOT NULL,
    ListPrice       DECIMAL(10,2) NOT NULL,
    StandardCost    DECIMAL(10,2) NOT NULL,
    GrossMarginPct  DECIMAL(5,2)  NOT NULL,
    IsDiscontinued  BIT           NOT NULL,
    LoadDate        DATETIME2(7)  NOT NULL DEFAULT SYSUTCDATETIME()
);
GO

IF OBJECT_ID(N'platinum.FactSales', N'U') IS NULL
CREATE TABLE platinum.FactSales
(
    SalesKey           BIGINT IDENTITY(1,1) PRIMARY KEY,
    OrderDateKey       INT           NOT NULL REFERENCES platinum.DimDate (DateKey),
    CustomerKey        INT           NOT NULL REFERENCES platinum.DimCustomer (CustomerKey),
    ProductKey         INT           NOT NULL REFERENCES platinum.DimProduct (ProductKey),
    SalesOrderID       INT           NOT NULL,
    OrderNumber        NVARCHAR(16)  NOT NULL,
    OrderStatus        VARCHAR(20)   NOT NULL,
    IsCancelled        BIT           NOT NULL,
    OrderQty           SMALLINT      NOT NULL,
    UnitPrice          DECIMAL(10,2) NOT NULL,
    LineTotal          DECIMAL(12,2) NOT NULL,
    LoadDate           DATETIME2(7)  NOT NULL DEFAULT SYSUTCDATETIME()
);
GO

DELETE FROM platinum.FactSales;
DELETE FROM platinum.DimCustomer;
DELETE FROM platinum.DimProduct;
DELETE FROM platinum.DimDate;
GO

;WITH dates AS
(
    SELECT CAST('2026-01-01' AS DATE) AS d
    UNION ALL
    SELECT DATEADD(DAY, 1, d) FROM dates WHERE d < '2027-12-31'
)
INSERT INTO platinum.DimDate
    (DateKey, FullDate, [Year], [Quarter], [Month], MonthName, [Day], DayOfWeek, WeekdayName, IsWeekend)
SELECT
    CONVERT(INT, FORMAT(d, 'yyyyMMdd')),
    d,
    DATEPART(YEAR, d),
    DATEPART(QUARTER, d),
    DATEPART(MONTH, d),
    DATENAME(MONTH, d),
    DATEPART(DAY, d),
    DATEPART(WEEKDAY, d),
    DATENAME(WEEKDAY, d),
    IIF(DATENAME(WEEKDAY, d) IN ('Saturday', 'Sunday'), 1, 0)
FROM dates
OPTION (MAXRECURSION 1000);
GO

INSERT INTO platinum.DimCustomer (CustomerID, FullName, Email, City, StateProvince, CountryRegion)
SELECT CustomerID,
       LTRIM(RTRIM(FirstName)) + N' ' + LTRIM(RTRIM(LastName)),
       LOWER(LTRIM(RTRIM(Email))),
       City, StateProvince, CountryRegion
FROM sales.Customer;
GO

INSERT INTO platinum.DimProduct
    (ProductID, ProductNumber, ProductName, Category, ListPrice, StandardCost, GrossMarginPct, IsDiscontinued)
SELECT ProductID, ProductNumber, ProductName, Category, ListPrice, StandardCost,
       ROUND((ListPrice - StandardCost) / ListPrice * 100, 2),
       IsDiscontinued
FROM sales.Product
WHERE ListPrice > 0;
GO

INSERT INTO platinum.FactSales
    (OrderDateKey, CustomerKey, ProductKey, SalesOrderID, OrderNumber,
     OrderStatus, IsCancelled, OrderQty, UnitPrice, LineTotal)
SELECT
    CONVERT(INT, FORMAT(h.OrderDate, 'yyyyMMdd')),
    dc.CustomerKey,
    dp.ProductKey,
    h.SalesOrderID,
    h.OrderNumber,
    UPPER(LTRIM(RTRIM(h.OrderStatus))),
    IIF(UPPER(LTRIM(RTRIM(h.OrderStatus))) = 'CANCELLED', 1, 0),
    d.OrderQty,
    d.UnitPrice,
    d.LineTotal
FROM sales.SalesOrderDetail d
JOIN sales.SalesOrderHeader h ON h.SalesOrderID = d.SalesOrderID
JOIN platinum.DimCustomer dc  ON dc.CustomerID  = h.CustomerID
JOIN platinum.DimProduct  dp  ON dp.ProductID   = d.ProductID;
GO

