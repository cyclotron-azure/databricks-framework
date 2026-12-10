import datetime

from silver.transformation import (
    build_order_lines,
    clean_customers,
    clean_orders,
    clean_products,
)


def test_clean_customers_trims_lowercases_and_dedupes(spark):
    t0 = datetime.datetime(2026, 1, 1)
    t1 = datetime.datetime(2026, 6, 1)
    rows = [
        (1, " Emma ", " Johnson ", " Emma.J@Contoso.COM ", t0, t1),
        (1, "Emma", "Johnson", "old@contoso.com", t0, None),
        (2, "Liam", "Martinez", None, t0, None),
        (None, "Ghost", "Row", "ghost@contoso.com", t0, None),
    ]
    df = spark.createDataFrame(
        rows, ["CustomerID", "FirstName", "LastName", "Email", "CreatedDate", "ModifiedDate"]
    )

    out = clean_customers(df).collect()

    assert len(out) == 1
    assert out[0].FirstName == "Emma"
    assert out[0].Email == "emma.j@contoso.com"


def test_clean_products_filters_and_computes_margin(spark):
    rows = [
        (1, "Helmet", 100.0, 40.0),
        (1, "Helmet dup", 100.0, 40.0),
        (2, "Freebie", 0.0, 0.0),
    ]
    df = spark.createDataFrame(rows, ["ProductID", "ProductName", "ListPrice", "StandardCost"])

    out = clean_products(df).collect()

    assert len(out) == 1
    assert out[0].GrossMarginPct == 60.0


def test_clean_orders_flags_cancelled_and_ship_lag(spark):
    rows = [
        (1000, "2026-11-02", "2026-11-05", " Shipped "),
        (1001, "2026-11-08", None, "Cancelled"),
    ]
    df = spark.createDataFrame(rows, ["SalesOrderID", "OrderDate", "ShipDate", "OrderStatus"])

    out = {r.SalesOrderID: r for r in clean_orders(df).collect()}

    assert out[1000].IsCancelled is False
    assert out[1000].DaysToShip == 3
    assert out[1001].IsCancelled is True
    assert out[1001].DaysToShip is None


def test_build_order_lines_joins_order_and_product(spark):
    orders = spark.createDataFrame(
        [(1000, "SO-001000", 1, datetime.date(2026, 11, 2), "SHIPPED", False)],
        ["SalesOrderID", "OrderNumber", "CustomerID", "OrderDate", "OrderStatus", "IsCancelled"],
    )
    details = spark.createDataFrame(
        [(1, 1000, 10, 2, 34.99, 69.98)],
        ["SalesOrderDetailID", "SalesOrderID", "ProductID", "OrderQty", "UnitPrice", "LineTotal"],
    )
    products = spark.createDataFrame(
        [(10, "Sport-100 Helmet", "Accessories")], ["ProductID", "ProductName", "Category"]
    )

    out = build_order_lines(orders, details, products).collect()

    assert len(out) == 1
    assert out[0].OrderNumber == "SO-001000"
    assert out[0].Category == "Accessories"
    assert out[0].LineTotal == 69.98
