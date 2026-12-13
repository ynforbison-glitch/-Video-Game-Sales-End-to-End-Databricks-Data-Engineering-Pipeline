"""Schema and Unity Catalog table contract tests on remote Databricks Spark."""

from __future__ import annotations


def test_bronze_schema_has_required_and_lineage_columns(spark, pipeline_config):
    bronze_df = spark.table(pipeline_config.bronze_table())
    cols = set(bronze_df.columns)
    for required in pipeline_config.data_quality.required_columns:
        assert required in cols, f"Missing required Bronze column: {required}"
    for lineage_col in (
        "_ingestion_timestamp",
        "_source_file",
        "_pipeline_run_id",
        "_bronze_row_id",
    ):
        assert lineage_col in cols, f"Missing Bronze lineage column: {lineage_col}"


def test_silver_schema_types_are_standardized(spark, pipeline_config):
    silver_df = spark.table(pipeline_config.silver_table())
    dtypes = dict(silver_df.dtypes)
    assert dtypes["rank"] == "int"
    assert dtypes["year"] == "int"
    for sales_col in ("na_sales", "eu_sales", "jp_sales", "other_sales", "global_sales"):
        assert dtypes[sales_col] == "double", f"{sales_col} should be double, got {dtypes[sales_col]}"
    assert dtypes["has_sales_discrepancy"] == "boolean"
    assert dtypes["is_year_missing"] == "boolean"


def test_all_gold_tables_exist_and_non_empty(spark, pipeline_config):
    for key in pipeline_config.tables["gold"]:
        table_name = pipeline_config.gold_table(key)
        assert spark.catalog.tableExists(table_name), f"Missing Gold table: {table_name}"
        assert spark.table(table_name).count() > 0, f"Gold table is empty: {table_name}"
