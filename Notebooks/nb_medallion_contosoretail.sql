-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Medallion refresh: ContosoRetail (bronze -> silver -> gold -> platinum)
-- MAGIC Source: Lakehouse Federation catalog `contosoretail_src` (Azure SQL `sql-db-framework`).
-- MAGIC Target: catalog `dbcyclotroninsights`. Runs on a SQL warehouse.

-- COMMAND ----------
-- MAGIC %md ## Bronze: land source tables with lineage metadata

-- COMMAND ----------
CREATE OR REPLACE TABLE dbcyclotroninsights.bronze.customer AS
SELECT *, 'ContosoRetail' AS _source_system, 'sales.Customer' AS _source_table,
       current_timestamp() AS _ingested_at
FROM contosoretail_src.sales.customer;

-- COMMAND ----------
CREATE OR REPLACE TABLE dbcyclotroninsights.bronze.product AS
SELECT *, 'ContosoRetail' AS _source_system, 'sales.Product' AS _source_table,
       current_timestamp() AS _ingested_at
FROM contosoretail_src.sales.product;

-- COMMAND ----------
CREATE OR REPLACE TABLE dbcyclotroninsights.bronze.salesorderheader AS
SELECT *, 'ContosoRetail' AS _source_system, 'sales.SalesOrderHeader' AS _source_table,
       current_timestamp() AS _ingested_at
FROM contosoretail_src.sales.salesorderheader;

-- COMMAND ----------
CREATE OR REPLACE TABLE dbcyclotroninsights.bronze.salesorderdetail AS
SELECT *, 'ContosoRetail' AS _source_system, 'sales.SalesOrderDetail' AS _source_table,
       current_timestamp() AS _ingested_at
FROM contosoretail_src.sales.salesorderdetail;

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
-- MAGIC %md ## Verify

-- COMMAND ----------
SELECT * FROM dbcyclotroninsights.platinum.v_executive_kpis;
