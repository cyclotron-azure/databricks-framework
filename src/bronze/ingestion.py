from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def raw_table_path(raw_base: str, source_system: str, source_schema: str, source_table: str) -> str:
    return f"{raw_base}/{source_system.lower()}/{source_schema.lower()}/{source_table.lower()}"


def latest_snapshot(df: DataFrame) -> DataFrame:
    latest_date = df.agg(F.max("load_date")).collect()[0][0]
    df = df.filter(F.col("load_date") == latest_date)
    latest_run = df.agg(F.max("run_id")).collect()[0][0]
    return df.filter(F.col("run_id") == latest_run)


def add_ingestion_metadata(df: DataFrame, source_system: str, source_table: str) -> DataFrame:
    return (
        df.withColumn("_source_system", F.lit(source_system))
        .withColumn("_source_table", F.lit(source_table))
        .withColumn("_ingested_at", F.current_timestamp())
    )


def ingest_to_bronze(
    spark: SparkSession,
    raw_base: str,
    source_system: str,
    source_schema: str,
    source_table: str,
) -> DataFrame:
    path = raw_table_path(raw_base, source_system, source_schema, source_table)
    df = spark.read.option("basePath", path).parquet(path)
    df = latest_snapshot(df)
    return add_ingestion_metadata(df, source_system, f"{source_schema}.{source_table}")
