from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def daily_sales(order_lines: DataFrame) -> DataFrame:
    return (
        order_lines.filter(~F.col("IsCancelled"))
        .groupBy("OrderDate")
        .agg(
            F.countDistinct("SalesOrderID").alias("OrderCount"),
            F.sum("OrderQty").alias("UnitsSold"),
            F.round(F.sum("LineTotal"), 2).alias("Revenue"),
        )
        .orderBy("OrderDate")
    )


def sales_by_category(order_lines: DataFrame) -> DataFrame:
    return (
        order_lines.filter(~F.col("IsCancelled"))
        .groupBy("Category")
        .agg(
            F.sum("OrderQty").alias("UnitsSold"),
            F.round(F.sum("LineTotal"), 2).alias("Revenue"),
        )
        .orderBy(F.col("Revenue").desc())
    )


def customer_lifetime_value(orders: DataFrame) -> DataFrame:
    return (
        orders.filter(~F.col("IsCancelled"))
        .groupBy("CustomerID")
        .agg(
            F.count("SalesOrderID").alias("OrderCount"),
            F.round(F.sum("TotalDue"), 2).alias("LifetimeRevenue"),
            F.round(F.avg("TotalDue"), 2).alias("AvgOrderValue"),
            F.min("OrderDate").alias("FirstOrderDate"),
            F.max("OrderDate").alias("LastOrderDate"),
        )
    )
