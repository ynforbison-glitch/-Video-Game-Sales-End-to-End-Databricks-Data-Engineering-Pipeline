"""Functional PySpark tests for Silver transformations and Quarantine routing on remote Spark."""

from __future__ import annotations

from datetime import UTC, datetime

from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

from vgsales.transformations import build_silver_and_quarantine

BRONZE_TEST_SCHEMA = StructType(
    [
        StructField("Rank", StringType(), True),
        StructField("Name", StringType(), True),
        StructField("Platform", StringType(), True),
        StructField("Year", StringType(), True),
        StructField("Genre", StringType(), True),
        StructField("Publisher", StringType(), True),
        StructField("NA_Sales", StringType(), True),
        StructField("EU_Sales", StringType(), True),
        StructField("JP_Sales", StringType(), True),
        StructField("Other_Sales", StringType(), True),
        StructField("Global_Sales", StringType(), True),
        StructField("_ingestion_timestamp", TimestampType(), True),
        StructField("_source_file", StringType(), True),
        StructField("_pipeline_run_id", StringType(), True),
        StructField("_bronze_row_id", LongType(), True),
    ]
)


def test_silver_cleans_preserves_missing_year_and_quarantines_invalid_rows(spark, pipeline_config):
    now = datetime.now(UTC)
    sample_rows = [
        # Valid clean record
        (
            "1",
            "  Wii Sports  ",
            "Wii",
            "2006",
            "Sports",
            "Nintendo",
            "41.49",
            "29.02",
            "3.77",
            "8.46",
            "82.74",
            now,
            "test.csv",
            "test-run",
            1,
        ),
        # Valid record with N/A Year and N/A Publisher (must be preserved in Silver with flags)
        (
            "2",
            "Mystery Game",
            "PS2",
            "N/A",
            "Action",
            "N/A",
            "0.50",
            "0.30",
            "0.10",
            "0.10",
            "1.00",
            now,
            "test.csv",
            "test-run",
            2,
        ),
        # Invalid: negative sales (must go to Quarantine)
        (
            "3",
            "Bad Sales Game",
            "PC",
            "2010",
            "Puzzle",
            "Indie",
            "-1.00",
            "0.20",
            "0.00",
            "0.00",
            "0.20",
            now,
            "test.csv",
            "test-run",
            3,
        ),
        # Invalid: missing game name (must go to Quarantine)
        (
            "4",
            "",
            "NES",
            "1988",
            "Platform",
            "Nintendo",
            "1.00",
            "0.50",
            "0.50",
            "0.10",
            "2.10",
            now,
            "test.csv",
            "test-run",
            4,
        ),
        # Invalid: exact duplicate of row 1 (must go to Quarantine)
        (
            "5",
            "Wii Sports",
            "Wii",
            "2006",
            "Sports",
            "Nintendo",
            "41.49",
            "29.02",
            "3.77",
            "8.46",
            "82.74",
            now,
            "test.csv",
            "test-run",
            5,
        ),
        # Invalid: out-of-range year (must go to Quarantine)
        (
            "6",
            "Future Game",
            "PS5",
            "2099",
            "Action",
            "Sony",
            "1.00",
            "1.00",
            "0.50",
            "0.20",
            "2.70",
            now,
            "test.csv",
            "test-run",
            6,
        ),
    ]

    bronze_df = spark.createDataFrame(sample_rows, schema=BRONZE_TEST_SCHEMA)
    silver_df, quarantine_df = build_silver_and_quarantine(bronze_df, pipeline_config, "test-run")

    silver_rows = {r["name"]: r for r in silver_df.collect()}
    quarantine_rows = quarantine_df.collect()

    assert len(silver_rows) == 2
    assert "Wii Sports" in silver_rows
    assert silver_rows["Wii Sports"]["year"] == 2006
    assert silver_rows["Wii Sports"]["release_decade"] == "2000s"
    assert silver_rows["Wii Sports"]["has_sales_discrepancy"] is False

    assert "Mystery Game" in silver_rows
    assert silver_rows["Mystery Game"]["year"] is None
    assert silver_rows["Mystery Game"]["is_year_missing"] is True
    assert silver_rows["Mystery Game"]["publisher"] is None
    assert silver_rows["Mystery Game"]["is_publisher_missing"] is True

    assert len(quarantine_rows) == 4
    reasons = {r["rejection_reason"] for r in quarantine_rows}
    assert "NEGATIVE_SALES_VALUE" in reasons
    assert "MISSING_GAME_NAME" in reasons
    assert "DUPLICATE_RECORD" in reasons
    assert "INVALID_YEAR" in reasons
