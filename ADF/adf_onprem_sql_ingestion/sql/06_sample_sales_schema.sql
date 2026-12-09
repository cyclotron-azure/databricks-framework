-- Realistic retail sales sample: schema, tables, seed data and ETL_Config registration.
-- Run in the source/metadata database (sql-db-framework) AFTER 01 and 04.
-- Safe to re-run: objects are created only if missing; seed and config inserts are guarded.

------------------------------------------------------------------------------
-- 1. Schema
------------------------------------------------------------------------------
IF SCHEMA_ID(N'sales') IS NULL
    EXEC (N'CREATE SCHEMA sales AUTHORIZATION dbo');
GO

------------------------------------------------------------------------------
-- 2. Tables
------------------------------------------------------------------------------
IF OBJECT_ID(N'sales.Customer', N'U') IS NULL
CREATE TABLE sales.Customer
(
    CustomerID      INT IDENTITY(1,1) PRIMARY KEY,
    FirstName       NVARCHAR(50)  NOT NULL,
    LastName        NVARCHAR(50)  NOT NULL,
    Email           NVARCHAR(254) NOT NULL UNIQUE,
    Phone           VARCHAR(25)   NULL,
    City            NVARCHAR(100) NOT NULL,
    StateProvince   NVARCHAR(50)  NOT NULL,
    CountryRegion   NVARCHAR(50)  NOT NULL DEFAULT N'United States',
    CreatedDate     DATETIME2(7)  NOT NULL DEFAULT SYSUTCDATETIME(),
    ModifiedDate    DATETIME2(7)  NULL
);
GO

IF OBJECT_ID(N'sales.Product', N'U') IS NULL
CREATE TABLE sales.Product
(
    ProductID       INT IDENTITY(1,1) PRIMARY KEY,
    ProductNumber   VARCHAR(25)   NOT NULL UNIQUE,
    ProductName     NVARCHAR(100) NOT NULL,
    Category        NVARCHAR(50)  NOT NULL,
    ListPrice       DECIMAL(10,2) NOT NULL,
    StandardCost    DECIMAL(10,2) NOT NULL,
    IsDiscontinued  BIT           NOT NULL DEFAULT 0,
    CreatedDate     DATETIME2(7)  NOT NULL DEFAULT SYSUTCDATETIME(),
    ModifiedDate    DATETIME2(7)  NULL
);
GO

IF OBJECT_ID(N'sales.SalesOrderHeader', N'U') IS NULL
CREATE TABLE sales.SalesOrderHeader
(
    SalesOrderID    INT IDENTITY(1000,1) PRIMARY KEY,
    OrderNumber     AS (N'SO-' + RIGHT(N'000000' + CAST(SalesOrderID AS NVARCHAR(10)), 6)) PERSISTED,
    CustomerID      INT           NOT NULL REFERENCES sales.Customer (CustomerID),
    OrderDate       DATE          NOT NULL,
    ShipDate        DATE          NULL,
    OrderStatus     VARCHAR(20)   NOT NULL DEFAULT 'Open',  -- Open | Shipped | Cancelled
    SubTotal        DECIMAL(12,2) NOT NULL DEFAULT 0,
    TaxAmount       DECIMAL(12,2) NOT NULL DEFAULT 0,
    TotalDue        DECIMAL(12,2) NOT NULL DEFAULT 0,
    CreatedDate     DATETIME2(7)  NOT NULL DEFAULT SYSUTCDATETIME(),
    ModifiedDate    DATETIME2(7)  NULL
);
GO

IF OBJECT_ID(N'sales.SalesOrderDetail', N'U') IS NULL
CREATE TABLE sales.SalesOrderDetail
(
    SalesOrderDetailID INT IDENTITY(1,1) PRIMARY KEY,
    SalesOrderID    INT           NOT NULL REFERENCES sales.SalesOrderHeader (SalesOrderID),
    ProductID       INT           NOT NULL REFERENCES sales.Product (ProductID),
    OrderQty        SMALLINT      NOT NULL,
    UnitPrice       DECIMAL(10,2) NOT NULL,
    LineTotal       AS (CAST(OrderQty AS DECIMAL(12,2)) * UnitPrice) PERSISTED,
    CreatedDate     DATETIME2(7)  NOT NULL DEFAULT SYSUTCDATETIME()
);
GO

------------------------------------------------------------------------------
-- 3. Seed data (only when tables are empty)
------------------------------------------------------------------------------
IF NOT EXISTS (SELECT 1 FROM sales.Customer)
INSERT INTO sales.Customer (FirstName, LastName, Email, Phone, City, StateProvince)
VALUES
    (N'Emma',    N'Johnson',   N'emma.johnson@contoso.com',    '425-555-0132', N'Seattle',       N'WA'),
    (N'Liam',    N'Martinez',  N'liam.martinez@fabrikam.com',  '206-555-0178', N'Bellevue',      N'WA'),
    (N'Olivia',  N'Chen',      N'olivia.chen@adatum.com',      '415-555-0199', N'San Francisco', N'CA'),
    (N'Noah',    N'Patel',     N'noah.patel@northwind.com',    '650-555-0147', N'San Jose',      N'CA'),
    (N'Ava',     N'Thompson',  N'ava.thompson@litware.com',    '312-555-0168', N'Chicago',       N'IL'),
    (N'Ethan',   N'Garcia',    N'ethan.garcia@proseware.com',  '713-555-0115', N'Houston',       N'TX'),
    (N'Sophia',  N'Kim',       N'sophia.kim@tailspin.com',     '212-555-0183', N'New York',      N'NY'),
    (N'Mason',   N'Nguyen',    N'mason.nguyen@wingtip.com',    '617-555-0124', N'Boston',        N'MA'),
    (N'Isabella',N'Brown',     N'isabella.brown@contoso.com',  '303-555-0157', N'Denver',        N'CO'),
    (N'James',   N'Wilson',    N'james.wilson@fabrikam.com',   '602-555-0171', N'Phoenix',       N'AZ');
GO

IF NOT EXISTS (SELECT 1 FROM sales.Product)
INSERT INTO sales.Product (ProductNumber, ProductName, Category, ListPrice, StandardCost)
VALUES
    ('BK-M68B-38', N'Mountain-200 Black, 38',  N'Bikes',       2294.99, 1251.98),
    ('BK-R93R-48', N'Road-150 Red, 48',        N'Bikes',       3578.27, 2171.29),
    ('HL-U509',    N'Sport-100 Helmet, Blue',  N'Accessories',   34.99,   13.09),
    ('LT-H902',    N'Headlights - Dual-Beam',  N'Accessories',   34.99,   15.72),
    ('CL-9009',    N'Mountain Bike Socks, M',  N'Clothing',       9.50,    3.40),
    ('SJ-0194-L',  N'Long-Sleeve Jersey, L',   N'Clothing',      49.99,   22.33),
    ('FR-M94S-42', N'HL Mountain Frame, 42',   N'Components',  1364.50,  739.04),
    ('PD-M562',    N'ML Mountain Pedal',       N'Components',    62.09,   27.57),
    ('WB-H098',    N'Water Bottle - 30 oz.',   N'Accessories',    4.99,    1.87),
    ('TI-M267',    N'ML Mountain Tire',        N'Components',    29.99,   13.50),
    ('GL-F110-S',  N'Full-Finger Gloves, S',   N'Clothing',      37.99,   15.67),
    ('RA-H123',    N'Hitch Rack - 4-Bike',     N'Accessories',  120.00,   44.88);
GO

IF NOT EXISTS (SELECT 1 FROM sales.SalesOrderHeader)
BEGIN
    INSERT INTO sales.SalesOrderHeader (CustomerID, OrderDate, ShipDate, OrderStatus)
    VALUES
        ( 1, '2026-11-02', '2026-11-05', 'Shipped'),
        ( 2, '2026-11-03', '2026-11-06', 'Shipped'),
        ( 3, '2026-11-05', '2026-11-08', 'Shipped'),
        ( 4, '2026-11-08', NULL,         'Cancelled'),
        ( 5, '2026-11-10', '2026-11-13', 'Shipped'),
        ( 6, '2026-11-14', '2026-11-18', 'Shipped'),
        ( 7, '2026-11-17', '2026-11-20', 'Shipped'),
        ( 8, '2026-11-21', '2026-11-25', 'Shipped'),
        ( 9, '2026-11-24', NULL,         'Open'),
        ( 1, '2026-11-26', '2026-11-29', 'Shipped'),
        ( 3, '2026-11-28', NULL,         'Open'),
        (10, '2026-12-01', '2026-12-04', 'Shipped'),
        ( 5, '2026-12-02', NULL,         'Open'),
        ( 7, '2026-12-04', NULL,         'Open'),
        ( 2, '2026-12-05', NULL,         'Open');

    INSERT INTO sales.SalesOrderDetail (SalesOrderID, ProductID, OrderQty, UnitPrice)
    VALUES
        (1000,  1, 1, 2294.99), (1000,  3, 1,   34.99), (1000,  9, 2,    4.99),
        (1001,  2, 1, 3578.27), (1001,  6, 1,   49.99),
        (1002,  5, 3,    9.50), (1002, 11, 1,   37.99), (1002,  9, 1,    4.99),
        (1003,  7, 1, 1364.50),
        (1004, 12, 1,  120.00), (1004,  4, 2,   34.99),
        (1005,  8, 2,   62.09), (1005, 10, 2,   29.99),
        (1006,  1, 1, 2294.99), (1006,  3, 1,   34.99), (1006,  5, 2,    9.50),
        (1007,  6, 2,   49.99), (1007, 11, 1,   37.99),
        (1008,  9, 6,    4.99), (1008, 10, 1,   29.99),
        (1009,  2, 1, 3578.27), (1009,  4, 1,   34.99), (1009,  3, 1,   34.99),
        (1010,  5, 4,    9.50), (1010,  9, 2,    4.99),
        (1011, 12, 2,  120.00),
        (1012,  7, 1, 1364.50), (1012,  8, 1,   62.09), (1012, 10, 2,   29.99),
        (1013,  1, 1, 2294.99), (1013,  6, 1,   49.99),
        (1014,  3, 2,   34.99), (1014, 11, 2,   37.99), (1014,  9, 1,    4.99);

    -- Roll detail lines up into header money columns (8.25% sales tax).
    UPDATE h
    SET SubTotal  = d.SubTotal,
        TaxAmount = ROUND(d.SubTotal * 0.0825, 2),
        TotalDue  = d.SubTotal + ROUND(d.SubTotal * 0.0825, 2),
        ModifiedDate = SYSUTCDATETIME()
    FROM sales.SalesOrderHeader h
    JOIN (SELECT SalesOrderID, SUM(LineTotal) AS SubTotal
          FROM sales.SalesOrderDetail GROUP BY SalesOrderID) d
      ON d.SalesOrderID = h.SalesOrderID;
END;
GO

------------------------------------------------------------------------------
-- 4. Register the tables for the FULL load (idempotent)
------------------------------------------------------------------------------
INSERT INTO dbo.ETL_Config
    (SourceSystem, SourceSchema, SourceTable, TargetContainer, TargetFolder, LoadType, WatermarkColumn)
SELECT v.SourceSystem, v.SourceSchema, v.SourceTable, v.TargetContainer, v.TargetFolder, v.LoadType, NULL
FROM (VALUES
    ('ContosoRetail', 'sales', 'Customer',         'raw', 'contosoretail/sales/customer',         'FULL'),
    ('ContosoRetail', 'sales', 'Product',          'raw', 'contosoretail/sales/product',          'FULL'),
    ('ContosoRetail', 'sales', 'SalesOrderHeader', 'raw', 'contosoretail/sales/salesorderheader', 'FULL'),
    ('ContosoRetail', 'sales', 'SalesOrderDetail', 'raw', 'contosoretail/sales/salesorderdetail', 'FULL')
) AS v (SourceSystem, SourceSchema, SourceTable, TargetContainer, TargetFolder, LoadType)
WHERE NOT EXISTS (SELECT 1 FROM dbo.ETL_Config c
                  WHERE c.TargetContainer = v.TargetContainer
                    AND c.TargetFolder    = v.TargetFolder);
GO
