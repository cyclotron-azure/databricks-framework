from bronze.ingestion import add_ingestion_metadata, latest_snapshot, raw_table_path


def test_raw_table_path_lowercases_parts():
    assert (
        raw_table_path("abfss://raw@acct.dfs.core.windows.net", "ContosoRetail", "sales", "Customer")
        == "abfss://raw@acct.dfs.core.windows.net/contosoretail/sales/customer"
    )


def test_latest_snapshot_keeps_only_newest_load_date_and_run(spark):
    rows = [
        (1, "2026-12-08", "run-a"),
        (2, "2026-12-09", "run-b"),
        (3, "2026-12-09", "run-b"),
        (4, "2026-12-09", "run-a"),
    ]
    df = spark.createDataFrame(rows, ["Id", "load_date", "run_id"])

    out = latest_snapshot(df)

    assert sorted(r.Id for r in out.collect()) == [2, 3]


def test_add_ingestion_metadata_adds_lineage_columns(spark):
    df = spark.createDataFrame([(1,)], ["Id"])

    out = add_ingestion_metadata(df, "ContosoRetail", "sales.Customer")

    row = out.collect()[0]
    assert row._source_system == "ContosoRetail"
    assert row._source_table == "sales.Customer"
    assert row._ingested_at is not None
