"""Silver-layer PySpark transformations, standardization, and quarantine routing."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from vgsales.config import PipelineConfig
from vgsales.logging_config import get_logger

logger = get_logger("transformations")

NULL_SENTINELS = ("", "N/A", "NA", "NULL", "NONE")


def _clean_string(col_name: str):
    """Trim whitespace and convert empty or N/A sentinel tokens to NULL."""
    trimmed = F.trim(F.col(col_name))
    return F.when(
        trimmed.isNull() | F.upper(trimmed).isin(*NULL_SENTINELS),
        F.lit(None).cast("string"),
    ).otherwise(trimmed)


def build_silver_and_quarantine(
    bronze_df: DataFrame, config: PipelineConfig, run_id: str
) -> tuple[DataFrame, DataFrame]:
    """Transform Bronze records into cleaned Silver and Quarantine DataFrames.

    Transformations performed:
    1. Trim whitespace and standardize sentinel strings ('N/A', 'NA', 'NULL', '') to NULL.
    2. Cast Rank and Year to INT and sales metrics to DOUBLE safely using ANSI-safe try_cast.
    3. Preserve records with missing Year or Publisher in Silver (flagged via boolean indicators)
       without fabricating values.
    4. Compute regional sales sum, discrepancy against Global_Sales, and release decade.
    5. Detect exact duplicate game records and route severe integrity failures to Quarantine
       with explicit, human-readable rejection reasons.
    """
    min_year = config.data_quality.min_valid_year
    max_year = config.data_quality.max_valid_year
    tolerance = config.data_quality.sales_reconciliation_tolerance
    processed_ts = datetime.now(UTC).isoformat()

    cleaned = (
        bronze_df.select(
            _clean_string("Rank").alias("raw_rank"),
            _clean_string("Name").alias("name"),
            _clean_string("Platform").alias("platform"),
            _clean_string("Year").alias("raw_year"),
            _clean_string("Genre").alias("genre"),
            _clean_string("Publisher").alias("publisher"),
            _clean_string("NA_Sales").alias("raw_na_sales"),
            _clean_string("EU_Sales").alias("raw_eu_sales"),
            _clean_string("JP_Sales").alias("raw_jp_sales"),
            _clean_string("Other_Sales").alias("raw_other_sales"),
            _clean_string("Global_Sales").alias("raw_global_sales"),
            F.col("_ingestion_timestamp"),
            F.col("_source_file"),
            F.col("_pipeline_run_id"),
            F.col("_bronze_row_id"),
        )
        .withColumn("rank", F.expr("try_cast(raw_rank as int)"))
        .withColumn("year", F.expr("try_cast(raw_year as int)"))
        .withColumn("na_sales", F.expr("try_cast(raw_na_sales as double)"))
        .withColumn("eu_sales", F.expr("try_cast(raw_eu_sales as double)"))
        .withColumn("jp_sales", F.expr("try_cast(raw_jp_sales as double)"))
        .withColumn("other_sales", F.expr("try_cast(raw_other_sales as double)"))
        .withColumn("global_sales", F.expr("try_cast(raw_global_sales as double)"))
    )

    # Detect exact duplicate business records (same title, platform, year, genre, publisher, global sales)
    dedup_window = Window.partitionBy(
        F.coalesce(F.lower(F.col("name")), F.lit("__NULL__")),
        F.coalesce(F.upper(F.col("platform")), F.lit("__NULL__")),
        F.coalesce(F.col("year").cast("string"), F.lit("__NULL__")),
        F.coalesce(F.lower(F.col("genre")), F.lit("__NULL__")),
        F.coalesce(F.lower(F.col("publisher")), F.lit("__NULL__")),
        F.coalesce(F.col("global_sales").cast("string"), F.lit("__NULL__")),
    ).orderBy(F.col("rank").asc_nulls_last(), F.col("_bronze_row_id").asc())

    with_flags = cleaned.withColumn("_dup_row_num", F.row_number().over(dedup_window))

    # Build explicit array of rejection reasons for severe integrity issues
    invalid_year_cond = (F.col("raw_year").isNotNull() & F.col("year").isNull()) | (
        F.col("year").isNotNull() & ((F.col("year") < min_year) | (F.col("year") > max_year))
    )
    invalid_sales_cond = (
        F.col("na_sales").isNull()
        | F.col("eu_sales").isNull()
        | F.col("jp_sales").isNull()
        | F.col("other_sales").isNull()
        | F.col("global_sales").isNull()
    )
    negative_sales_cond = (
        (F.col("na_sales") < 0)
        | (F.col("eu_sales") < 0)
        | (F.col("jp_sales") < 0)
        | (F.col("other_sales") < 0)
        | (F.col("global_sales") < 0)
    )

    reasons_array = F.array_compact(
        F.array(
            F.when(F.col("rank").isNull() | (F.col("rank") <= 0), F.lit("INVALID_RANK")),
            F.when(F.col("name").isNull(), F.lit("MISSING_GAME_NAME")),
            F.when(F.col("platform").isNull(), F.lit("MISSING_PLATFORM")),
            F.when(F.col("genre").isNull(), F.lit("MISSING_GENRE")),
            F.when(invalid_year_cond, F.lit("INVALID_YEAR")),
            F.when(invalid_sales_cond, F.lit("INVALID_SALES_VALUE")),
            F.when(negative_sales_cond, F.lit("NEGATIVE_SALES_VALUE")),
            F.when(F.col("_dup_row_num") > 1, F.lit("DUPLICATE_RECORD")),
        )
    )

    evaluated = (
        with_flags.withColumn("_rejection_reasons", reasons_array)
        .withColumn("_is_quarantined", F.size(F.col("_rejection_reasons")) > 0)
        .withColumn(
            "regional_sales_sum",
            F.round(
                F.coalesce(F.col("na_sales"), F.lit(0.0))
                + F.coalesce(F.col("eu_sales"), F.lit(0.0))
                + F.coalesce(F.col("jp_sales"), F.lit(0.0))
                + F.coalesce(F.col("other_sales"), F.lit(0.0)),
                2,
            ),
        )
        .withColumn(
            "sales_discrepancy",
            F.round(F.abs(F.col("global_sales") - F.col("regional_sales_sum")), 4),
        )
        .withColumn(
            "has_sales_discrepancy",
            F.col("sales_discrepancy") > F.lit(tolerance),
        )
        .withColumn("is_year_missing", F.col("year").isNull())
        .withColumn("is_publisher_missing", F.col("publisher").isNull())
        .withColumn(
            "release_decade",
            F.when(
                F.col("year").isNotNull(),
                F.concat((F.floor(F.col("year") / 10) * 10).cast("int").cast("string"), F.lit("s")),
            ).otherwise(F.lit("Unknown")),
        )
        .withColumn("_silver_processed_at", F.lit(processed_ts).cast("timestamp"))
        .withColumn("_silver_run_id", F.lit(run_id))
    )

    silver_df = evaluated.filter(~F.col("_is_quarantined")).select(
        "rank",
        "name",
        "platform",
        "year",
        "release_decade",
        "genre",
        "publisher",
        "na_sales",
        "eu_sales",
        "jp_sales",
        "other_sales",
        "global_sales",
        "regional_sales_sum",
        "sales_discrepancy",
        "has_sales_discrepancy",
        "is_year_missing",
        "is_publisher_missing",
        "_ingestion_timestamp",
        "_source_file",
        "_pipeline_run_id",
        "_bronze_row_id",
        "_silver_processed_at",
        "_silver_run_id",
    )

    quarantine_df = evaluated.filter(F.col("_is_quarantined")).select(
        "raw_rank",
        "name",
        "platform",
        "raw_year",
        "genre",
        "publisher",
        "raw_na_sales",
        "raw_eu_sales",
        "raw_jp_sales",
        "raw_other_sales",
        "raw_global_sales",
        F.concat_ws("; ", F.col("_rejection_reasons")).alias("rejection_reason"),
        F.col("_rejection_reasons").alias("rejection_reasons"),
        "_ingestion_timestamp",
        "_source_file",
        "_pipeline_run_id",
        "_bronze_row_id",
        "_silver_processed_at",
        "_silver_run_id",
    )

    return silver_df, quarantine_df


def run_silver_layer(spark: SparkSession, config: PipelineConfig, run_id: str) -> dict[str, Any]:
    """Read Bronze table, build Silver and Quarantine tables, and persist as Delta."""
    bronze_table = config.bronze_table()
    silver_table = config.silver_table()
    quarantine_table = config.quarantine_table()

    logger.info("Reading Bronze table '%s' on remote Spark...", bronze_table)
    bronze_df = spark.table(bronze_table)
    bronze_count = bronze_df.count()

    silver_df, quarantine_df = build_silver_and_quarantine(bronze_df, config, run_id)

    logger.info("Writing Silver Delta table '%s'...", silver_table)
    (silver_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(silver_table))

    logger.info("Writing Quarantine Delta table '%s'...", quarantine_table)
    (
        quarantine_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(quarantine_table)
    )

    silver_count = spark.table(silver_table).count()
    quarantine_count = spark.table(quarantine_table).count()

    logger.info(
        "Silver layer complete | bronze=%d | silver=%d | quarantine=%d | accounted=%s",
        bronze_count,
        silver_count,
        quarantine_count,
        bronze_count == (silver_count + quarantine_count),
    )

    return {
        "bronze_count": bronze_count,
        "silver_table": silver_table,
        "silver_count": silver_count,
        "quarantine_table": quarantine_table,
        "quarantine_count": quarantine_count,
        "row_reconciliation_ok": bronze_count == (silver_count + quarantine_count),
    }
