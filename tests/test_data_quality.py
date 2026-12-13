"""Data quality reconciliation and integrity tests on deployed Unity Catalog tables."""

from __future__ import annotations

from pyspark.sql import functions as F


def test_bronze_equals_silver_plus_quarantine(spark, pipeline_config):
    bronze_count = spark.table(pipeline_config.bronze_table()).count()
    silver_count = spark.table(pipeline_config.silver_table()).count()
    quarantine_count = spark.table(pipeline_config.quarantine_table()).count()
    assert bronze_count > 0
    assert bronze_count == silver_count + quarantine_count


def test_data_quality_results_recorded_without_critical_failures(spark, pipeline_config):
    dq_df = spark.table(pipeline_config.data_quality_table())
    assert dq_df.count() > 0

    latest_run = dq_df.orderBy(F.col("execution_timestamp").desc()).select("pipeline_run_id").first()[0]
    latest_df = dq_df.filter(F.col("pipeline_run_id") == latest_run)
    critical_fails = latest_df.filter((F.col("severity") == "CRITICAL") & (F.col("records_failed") > 0)).count()
    assert critical_fails == 0


def test_gold_overview_matches_silver_totals(spark, pipeline_config):
    silver_agg = (
        spark.table(pipeline_config.silver_table())
        .agg(
            F.round(F.sum("global_sales"), 2).alias("total_sales"),
            F.count("*").alias("total_rows"),
        )
        .collect()[0]
    )

    overview = spark.table(pipeline_config.gold_table("sales_overview")).collect()[0]
    assert overview["total_game_releases"] == silver_agg["total_rows"]
    assert abs(overview["total_global_sales"] - silver_agg["total_sales"]) < 0.01
