-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Medallion refresh from audited retail Parquet files
-- MAGIC Run through the separate Parquet job with all eight path and row-count
-- MAGIC parameters supplied by ADF. This notebook replaces the target tables and views.

-- COMMAND ----------
-- MAGIC %md ## Validate all four files before changing target tables

-- COMMAND ----------
SELECT assert_true(
  count(*) = try_cast(:customer_rows AS BIGINT) AND try_cast(:customer_rows AS BIGINT) >= 0,
  'Customer Parquet row count differs from the successful copy audit.'
)
FROM read_files(:customer_path, format => 'parquet', partitionColumns => '', schemaEvolutionMode => 'none');

-- COMMAND ----------
SELECT assert_true(
  count(*) = try_cast(:product_rows AS BIGINT) AND try_cast(:product_rows AS BIGINT) >= 0,
  'Product Parquet row count differs from the successful copy audit.'
)
FROM read_files(:product_path, format => 'parquet', partitionColumns => '', schemaEvolutionMode => 'none');

-- COMMAND ----------
SELECT assert_true(
  count(*) = try_cast(:sales_order_header_rows AS BIGINT) AND try_cast(:sales_order_header_rows AS BIGINT) >= 0,
  'SalesOrderHeader Parquet row count differs from the successful copy audit.'
)
FROM read_files(:sales_order_header_path, format => 'parquet', partitionColumns => '', schemaEvolutionMode => 'none');

-- COMMAND ----------
SELECT assert_true(
  count(*) = try_cast(:sales_order_detail_rows AS BIGINT) AND try_cast(:sales_order_detail_rows AS BIGINT) >= 0,
  'SalesOrderDetail Parquet row count differs from the successful copy audit.'
)
FROM read_files(:sales_order_detail_path, format => 'parquet', partitionColumns => '', schemaEvolutionMode => 'none');

-- COMMAND ----------
-- MAGIC %md ## Bronze: load the exact successful copies

-- COMMAND ----------
CREATE OR REPLACE TABLE dbcyclotroninsights.bronze.customer AS
SELECT *, 'ContosoRetail' AS _source_system, 'sales.Customer' AS _source_table,
       current_timestamp() AS _ingested_at
FROM read_files(:customer_path, format => 'parquet', partitionColumns => '', schemaEvolutionMode => 'none');

-- COMMAND ----------
CREATE OR REPLACE TABLE dbcyclotroninsights.bronze.product AS
SELECT *, 'ContosoRetail' AS _source_system, 'sales.Product' AS _source_table,
       current_timestamp() AS _ingested_at
FROM read_files(:product_path, format => 'parquet', partitionColumns => '', schemaEvolutionMode => 'none');

-- COMMAND ----------
CREATE OR REPLACE TABLE dbcyclotroninsights.bronze.salesorderheader AS
SELECT *, 'ContosoRetail' AS _source_system, 'sales.SalesOrderHeader' AS _source_table,
       current_timestamp() AS _ingested_at
FROM read_files(:sales_order_header_path, format => 'parquet', partitionColumns => '', schemaEvolutionMode => 'none');

-- COMMAND ----------
CREATE OR REPLACE TABLE dbcyclotroninsights.bronze.salesorderdetail AS
SELECT *, 'ContosoRetail' AS _source_system, 'sales.SalesOrderDetail' AS _source_table,
       current_timestamp() AS _ingested_at
FROM read_files(:sales_order_detail_path, format => 'parquet', partitionColumns => '', schemaEvolutionMode => 'none');

-- COMMAND ----------
-- MAGIC %md ## Silver: cleaned, conformed entities

-- COMMAND ----------
CREATE OR REPLACE TABLE dbcyclotroninsights.silver.customer AS
WITH ranked AS (
  SELECT CustomerID, trim(FirstName) AS FirstName, trim(LastName) AS LastName,
         lower(trim(Email)) AS Email, Phone, City, StateProvince, CountryRegion,
         CreatedDate, ModifiedDate,
         ROW_NUMBER() OVER (PARTITION BY CustomerID
                            ORDER BY coalesce(ModifiedDate, CreatedDate) DESC) AS rn
  FROM dbcyclotroninsights.bronze.customer
  WHERE CustomerID IS NOT NULL AND Email IS NOT NULL)
SELECT CustomerID, FirstName, LastName, Email, Phone, City, StateProvince,
       CountryRegion, CreatedDate, ModifiedDate
FROM ranked WHERE rn = 1;

-- COMMAND ----------
CREATE OR REPLACE TABLE dbcyclotroninsights.silver.product AS
SELECT DISTINCT ProductID, ProductNumber, ProductName, Category, ListPrice,
       StandardCost,
       round((ListPrice - StandardCost) / ListPrice * 100, 2) AS GrossMarginPct,
       IsDiscontinued
FROM dbcyclotroninsights.bronze.product
WHERE ListPrice > 0;

-- COMMAND ----------
CREATE OR REPLACE TABLE dbcyclotroninsights.silver.sales_order AS
SELECT SalesOrderID, OrderNumber, CustomerID,
       to_date(OrderDate) AS OrderDate, to_date(ShipDate) AS ShipDate,
       upper(trim(OrderStatus)) AS OrderStatus,
       upper(trim(OrderStatus)) = 'CANCELLED' AS IsCancelled,
       datediff(ShipDate, OrderDate) AS DaysToShip,
       SubTotal, TaxAmount, TotalDue
FROM dbcyclotroninsights.bronze.salesorderheader;

-- COMMAND ----------
CREATE OR REPLACE TABLE dbcyclotroninsights.silver.sales_order_line AS
SELECT d.SalesOrderDetailID, d.SalesOrderID, o.OrderNumber, o.CustomerID,
       o.OrderDate, o.OrderStatus, o.IsCancelled,
       d.ProductID, p.ProductName, p.Category,
       d.OrderQty, d.UnitPrice, d.LineTotal
FROM dbcyclotroninsights.bronze.salesorderdetail d
JOIN dbcyclotroninsights.silver.sales_order o USING (SalesOrderID)
JOIN dbcyclotroninsights.silver.product p USING (ProductID);

-- COMMAND ----------
-- MAGIC %md ## Gold: business aggregates

-- COMMAND ----------
CREATE OR REPLACE TABLE dbcyclotroninsights.gold.daily_sales AS
SELECT OrderDate, count(DISTINCT SalesOrderID) AS OrderCount,
       sum(OrderQty) AS UnitsSold, round(sum(LineTotal), 2) AS Revenue
FROM dbcyclotroninsights.silver.sales_order_line
WHERE NOT IsCancelled
GROUP BY OrderDate;

-- COMMAND ----------
CREATE OR REPLACE TABLE dbcyclotroninsights.gold.sales_by_category AS
SELECT Category, sum(OrderQty) AS UnitsSold, round(sum(LineTotal), 2) AS Revenue
FROM dbcyclotroninsights.silver.sales_order_line
WHERE NOT IsCancelled
GROUP BY Category;

-- COMMAND ----------
CREATE OR REPLACE TABLE dbcyclotroninsights.gold.customer_lifetime_value AS
SELECT CustomerID, count(SalesOrderID) AS OrderCount,
       round(sum(TotalDue), 2) AS LifetimeRevenue,
       round(avg(TotalDue), 2) AS AvgOrderValue,
       min(OrderDate) AS FirstOrderDate, max(OrderDate) AS LastOrderDate
FROM dbcyclotroninsights.silver.sales_order
WHERE NOT IsCancelled
GROUP BY CustomerID;

-- COMMAND ----------
-- MAGIC %md ## Platinum: consumption views

-- COMMAND ----------
CREATE OR REPLACE VIEW dbcyclotroninsights.platinum.v_executive_kpis AS
SELECT (SELECT round(sum(Revenue), 2) FROM dbcyclotroninsights.gold.daily_sales)   AS TotalRevenue,
       (SELECT sum(OrderCount)        FROM dbcyclotroninsights.gold.daily_sales)   AS TotalOrders,
       (SELECT round(avg(AvgOrderValue), 2)
          FROM dbcyclotroninsights.gold.customer_lifetime_value)                   AS AvgOrderValue,
       (SELECT count(*) FROM dbcyclotroninsights.gold.customer_lifetime_value)     AS ActiveCustomers,
       (SELECT max(LastOrderDate)
          FROM dbcyclotroninsights.gold.customer_lifetime_value)                   AS LastSaleDate;

-- COMMAND ----------
CREATE OR REPLACE VIEW dbcyclotroninsights.platinum.v_top_customers AS
SELECT c.CustomerID, c.FirstName, c.LastName, c.Email, c.City, c.StateProvince,
       v.OrderCount, v.LifetimeRevenue, v.AvgOrderValue,
       v.FirstOrderDate, v.LastOrderDate,
       RANK() OVER (ORDER BY v.LifetimeRevenue DESC) AS RevenueRank
FROM dbcyclotroninsights.gold.customer_lifetime_value v
JOIN dbcyclotroninsights.silver.customer c USING (CustomerID);

-- COMMAND ----------
SELECT * FROM dbcyclotroninsights.platinum.v_executive_kpis;
