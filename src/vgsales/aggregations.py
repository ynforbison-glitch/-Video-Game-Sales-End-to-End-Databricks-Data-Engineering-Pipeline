"""Gold-layer analytical Delta tables built on remote Databricks Spark."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from vgsales.config import PipelineConfig
from vgsales.logging_config import get_logger

logger = get_logger("aggregations")


def _write_gold_table(spark: SparkSession, df: DataFrame, table_name: str) -> int:
    """Persist a Gold DataFrame as an optimized Delta table and return its row count."""
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table_name))
    spark.sql(f"OPTIMIZE {table_name}")
    count = spark.table(table_name).count()
    logger.info("Gold table '%s' created & optimized (%d rows).", table_name, count)
    return count


def build_gold_tables(spark: SparkSession, config: PipelineConfig) -> dict[str, int]:
    """Generate all 8 Gold analytical tables from the validated Silver Delta table."""
    silver = spark.table(config.silver_table())
    counts: dict[str, int] = {}

    total_global_sales_val = silver.agg(F.sum("global_sales").alias("total")).collect()[0]["total"] or 0.0

    # 1. gold_sales_overview — Executive KPI summary (single-row aggregate)
    overview_df = silver.agg(
        F.round(F.sum("global_sales"), 2).alias("total_global_sales"),
        F.round(F.sum("na_sales"), 2).alias("total_na_sales"),
        F.round(F.sum("eu_sales"), 2).alias("total_eu_sales"),
        F.round(F.sum("jp_sales"), 2).alias("total_jp_sales"),
        F.round(F.sum("other_sales"), 2).alias("total_other_sales"),
        F.count("*").alias("total_game_releases"),
        F.countDistinct("name").alias("unique_game_titles"),
        F.countDistinct("platform").alias("total_platforms"),
        F.countDistinct("publisher").alias("total_publishers"),
        F.countDistinct("genre").alias("total_genres"),
        F.min("year").alias("earliest_release_year"),
        F.max("year").alias("latest_release_year"),
        F.round(F.avg("global_sales"), 4).alias("avg_global_sales_per_release"),
    )
    counts["gold_sales_overview"] = _write_gold_table(spark, overview_df, config.gold_table("sales_overview"))

    # 2. gold_sales_by_year — Annual sales & release trends (excluding null years)
    by_year_df = (
        silver.filter(F.col("year").isNotNull())
        .groupBy("year", "release_decade")
        .agg(
            F.count("*").alias("game_releases"),
            F.countDistinct("name").alias("unique_titles"),
            F.countDistinct("platform").alias("active_platforms"),
            F.countDistinct("publisher").alias("active_publishers"),
            F.round(F.sum("na_sales"), 2).alias("na_sales"),
            F.round(F.sum("eu_sales"), 2).alias("eu_sales"),
            F.round(F.sum("jp_sales"), 2).alias("jp_sales"),
            F.round(F.sum("other_sales"), 2).alias("other_sales"),
            F.round(F.sum("global_sales"), 2).alias("global_sales"),
            F.round(F.avg("global_sales"), 4).alias("avg_sales_per_game"),
        )
        .orderBy("year")
    )
    counts["gold_sales_by_year"] = _write_gold_table(spark, by_year_df, config.gold_table("sales_by_year"))

    # 3. gold_sales_by_genre — Genre performance & market share
    by_genre_df = (
        silver.groupBy("genre")
        .agg(
            F.count("*").alias("game_releases"),
            F.countDistinct("name").alias("unique_titles"),
            F.round(F.sum("na_sales"), 2).alias("na_sales"),
            F.round(F.sum("eu_sales"), 2).alias("eu_sales"),
            F.round(F.sum("jp_sales"), 2).alias("jp_sales"),
            F.round(F.sum("other_sales"), 2).alias("other_sales"),
            F.round(F.sum("global_sales"), 2).alias("global_sales"),
            F.round(F.avg("global_sales"), 4).alias("avg_sales_per_game"),
        )
        .withColumn(
            "market_share_pct",
            F.round((F.col("global_sales") / F.lit(total_global_sales_val)) * 100.0, 2),
        )
        .orderBy(F.col("global_sales").desc())
    )
    counts["gold_sales_by_genre"] = _write_gold_table(spark, by_genre_df, config.gold_table("sales_by_genre"))

    # 4. gold_sales_by_platform — Platform sales, lifespan, and regional mix
    by_platform_df = (
        silver.groupBy("platform")
        .agg(
            F.count("*").alias("game_releases"),
            F.countDistinct("name").alias("unique_titles"),
            F.min("year").alias("first_release_year"),
            F.max("year").alias("last_release_year"),
            F.round(F.sum("na_sales"), 2).alias("na_sales"),
            F.round(F.sum("eu_sales"), 2).alias("eu_sales"),
            F.round(F.sum("jp_sales"), 2).alias("jp_sales"),
            F.round(F.sum("other_sales"), 2).alias("other_sales"),
            F.round(F.sum("global_sales"), 2).alias("global_sales"),
            F.round(F.avg("global_sales"), 4).alias("avg_sales_per_game"),
        )
        .withColumn(
            "market_share_pct",
            F.round((F.col("global_sales") / F.lit(total_global_sales_val)) * 100.0, 2),
        )
        .orderBy(F.col("global_sales").desc())
    )
    counts["gold_sales_by_platform"] = _write_gold_table(spark, by_platform_df, config.gold_table("sales_by_platform"))

    # 5. gold_sales_by_publisher — Publisher dominance & portfolio metrics
    by_publisher_df = (
        silver.withColumn("publisher_label", F.coalesce(F.col("publisher"), F.lit("Unspecified")))
        .groupBy(F.col("publisher_label").alias("publisher"))
        .agg(
            F.count("*").alias("game_releases"),
            F.countDistinct("name").alias("unique_titles"),
            F.countDistinct("platform").alias("platforms_supported"),
            F.countDistinct("genre").alias("genres_covered"),
            F.round(F.sum("na_sales"), 2).alias("na_sales"),
            F.round(F.sum("eu_sales"), 2).alias("eu_sales"),
            F.round(F.sum("jp_sales"), 2).alias("jp_sales"),
            F.round(F.sum("other_sales"), 2).alias("other_sales"),
            F.round(F.sum("global_sales"), 2).alias("global_sales"),
            F.round(F.avg("global_sales"), 4).alias("avg_sales_per_game"),
        )
        .withColumn(
            "market_share_pct",
            F.round((F.col("global_sales") / F.lit(total_global_sales_val)) * 100.0, 2),
        )
        .orderBy(F.col("global_sales").desc())
    )
    counts["gold_sales_by_publisher"] = _write_gold_table(
        spark, by_publisher_df, config.gold_table("sales_by_publisher")
    )

    # 6. gold_sales_by_region — Unpivoted regional market contribution
    regional_totals = silver.agg(
        F.round(F.sum("na_sales"), 2).alias("North America"),
        F.round(F.sum("eu_sales"), 2).alias("Europe"),
        F.round(F.sum("jp_sales"), 2).alias("Japan"),
        F.round(F.sum("other_sales"), 2).alias("Other Regions"),
    )
    by_region_df = (
        regional_totals.select(
            F.expr(
                "stack(4, "
                "'North America', `North America`, "
                "'Europe', `Europe`, "
                "'Japan', `Japan`, "
                "'Other Regions', `Other Regions`) as (region, total_sales)"
            )
        )
        .withColumn(
            "share_of_regional_total_pct",
            F.round(
                (F.col("total_sales") / F.sum("total_sales").over(Window.partitionBy())) * 100.0,
                2,
            ),
        )
        .orderBy(F.col("total_sales").desc())
    )
    counts["gold_sales_by_region"] = _write_gold_table(spark, by_region_df, config.gold_table("sales_by_region"))

    # 7. gold_top_games — Ranked top-performing games with regional shares
    rank_window = Window.orderBy(F.col("global_sales").desc(), F.col("rank").asc())
    top_games_df = (
        silver.withColumn("sales_rank", F.row_number().over(rank_window))
        .select(
            "sales_rank",
            "rank",
            "name",
            "platform",
            "year",
            "genre",
            F.coalesce(F.col("publisher"), F.lit("Unspecified")).alias("publisher"),
            "na_sales",
            "eu_sales",
            "jp_sales",
            "other_sales",
            "global_sales",
            F.round(
                F.when(F.col("global_sales") > 0, (F.col("na_sales") / F.col("global_sales")) * 100).otherwise(0.0),
                2,
            ).alias("na_share_pct"),
            F.round(
                F.when(F.col("global_sales") > 0, (F.col("eu_sales") / F.col("global_sales")) * 100).otherwise(0.0),
                2,
            ).alias("eu_share_pct"),
            F.round(
                F.when(F.col("global_sales") > 0, (F.col("jp_sales") / F.col("global_sales")) * 100).otherwise(0.0),
                2,
            ).alias("jp_share_pct"),
        )
        .orderBy("sales_rank")
    )
    counts["gold_top_games"] = _write_gold_table(spark, top_games_df, config.gold_table("top_games"))

    # 8. gold_genre_platform_analysis — Multi-dimensional analytical cube for heatmaps & filters
    genre_platform_df = (
        silver.withColumn("publisher_label", F.coalesce(F.col("publisher"), F.lit("Unspecified")))
        .groupBy("year", "platform", "genre", F.col("publisher_label").alias("publisher"))
        .agg(
            F.count("*").alias("game_releases"),
            F.round(F.sum("na_sales"), 2).alias("na_sales"),
            F.round(F.sum("eu_sales"), 2).alias("eu_sales"),
            F.round(F.sum("jp_sales"), 2).alias("jp_sales"),
            F.round(F.sum("other_sales"), 2).alias("other_sales"),
            F.round(F.sum("global_sales"), 2).alias("global_sales"),
            F.round(F.avg("global_sales"), 4).alias("avg_sales_per_game"),
        )
        .orderBy(F.col("global_sales").desc())
    )
    counts["gold_genre_platform_analysis"] = _write_gold_table(
        spark, genre_platform_df, config.gold_table("genre_platform_analysis")
    )

    return counts
