from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def clean_customers(df: DataFrame) -> DataFrame:
    cleaned = (
        df.filter(F.col("CustomerID").isNotNull() & F.col("Email").isNotNull())
        .withColumn("FirstName", F.trim("FirstName"))
        .withColumn("LastName", F.trim("LastName"))
        .withColumn("Email", F.lower(F.trim("Email")))
    )
    latest_first = Window.partitionBy("CustomerID").orderBy(
        F.coalesce(F.col("ModifiedDate"), F.col("CreatedDate")).desc()
    )
    return (
        cleaned.withColumn("_rn", F.row_number().over(latest_first))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def clean_products(df: DataFrame) -> DataFrame:
    deduped = df.dropDuplicates(["ProductID"]).filter(F.col("ListPrice") > 0)
    return deduped.withColumn(
        "GrossMarginPct",
        F.round((F.col("ListPrice") - F.col("StandardCost")) / F.col("ListPrice") * 100, 2),
    )


def clean_orders(df: DataFrame) -> DataFrame:
    return (
        df.withColumn("OrderStatus", F.upper(F.trim("OrderStatus")))
        .withColumn("OrderDate", F.to_date("OrderDate"))
        .withColumn("ShipDate", F.to_date("ShipDate"))
        .withColumn("IsCancelled", F.col("OrderStatus") == F.lit("CANCELLED"))
        .withColumn("DaysToShip", F.datediff("ShipDate", "OrderDate"))
    )


def build_order_lines(
    orders: DataFrame, order_details: DataFrame, products: DataFrame
) -> DataFrame:
    return (
        order_details.alias("d")
        .join(orders.alias("o"), "SalesOrderID", "inner")
        .join(products.alias("p"), "ProductID", "inner")
        .select(
            "d.SalesOrderDetailID",
            "d.SalesOrderID",
            "o.OrderNumber",
            "o.CustomerID",
            "o.OrderDate",
            "o.OrderStatus",
            "o.IsCancelled",
            "d.ProductID",
            "p.ProductName",
            "p.Category",
            "d.OrderQty",
            "d.UnitPrice",
            "d.LineTotal",
        )
    )
