import datetime

from gold.aggregation import customer_lifetime_value, daily_sales, sales_by_category

D1 = datetime.date(2026, 11, 2)
D2 = datetime.date(2026, 11, 3)

LINE_COLS = [
    "SalesOrderID", "OrderDate", "IsCancelled", "Category",
    "OrderQty", "LineTotal",
]
LINES = [
    (1000, D1, False, "Bikes", 1, 2294.99),
    (1000, D1, False, "Accessories", 2, 9.98),
    (1001, D1, True, "Bikes", 1, 3578.27),
    (1002, D2, False, "Accessories", 3, 104.97),
]


def test_daily_sales_excludes_cancelled_and_aggregates(spark):
    out = {r.OrderDate: r for r in daily_sales(spark.createDataFrame(LINES, LINE_COLS)).collect()}

    assert set(out) == {D1, D2}
    assert out[D1].OrderCount == 1
    assert out[D1].UnitsSold == 3
    assert out[D1].Revenue == 2304.97
    assert out[D2].Revenue == 104.97


def test_sales_by_category_orders_by_revenue(spark):
    out = sales_by_category(spark.createDataFrame(LINES, LINE_COLS)).collect()

    assert [r.Category for r in out] == ["Bikes", "Accessories"]
    assert out[0].Revenue == 2294.99
    assert out[1].UnitsSold == 5


def test_customer_lifetime_value(spark):
    orders = spark.createDataFrame(
        [
            (1000, 1, D1, False, 2533.01),
            (1010, 1, D2, False, 100.99),
            (1004, 1, D2, True, 999.99),
        ],
        ["SalesOrderID", "CustomerID", "OrderDate", "IsCancelled", "TotalDue"],
    )

    out = customer_lifetime_value(orders).collect()

    assert len(out) == 1
    row = out[0]
    assert row.OrderCount == 2
    assert row.LifetimeRevenue == 2634.0
    assert row.FirstOrderDate == D1
    assert row.LastOrderDate == D2
