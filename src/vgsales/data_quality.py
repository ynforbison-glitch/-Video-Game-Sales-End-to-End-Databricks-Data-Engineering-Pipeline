"""Reusable PySpark Data Quality validation framework and quality gate."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from vgsales.config import PipelineConfig
from vgsales.logging_config import get_logger

logger = get_logger("data_quality")


@dataclass(frozen=True)
class QualityCheckResult:
    """Single data quality check measurement."""

    check_name: str
    table_name: str
    records_checked: int
    records_passed: int
    records_failed: int
    pass_percentage: float
    severity: str  # CRITICAL | HIGH | WARNING | INFO
    status: str  # PASS | WARN | FAIL
    details: str
    execution_timestamp: datetime
    pipeline_run_id: str


DQ_RESULT_SCHEMA = StructType(
    [
        StructField("check_name", StringType(), False),
        StructField("table_name", StringType(), False),
        StructField("records_checked", LongType(), False),
        StructField("records_passed", LongType(), False),
        StructField("records_failed", LongType(), False),
        StructField("pass_percentage", DoubleType(), False),
        StructField("severity", StringType(), False),
        StructField("status", StringType(), False),
        StructField("details", StringType(), True),
        StructField("execution_timestamp", TimestampType(), False),
        StructField("pipeline_run_id", StringType(), False),
    ]
)


def _make_result(
    *,
    check_name: str,
    table_name: str,
    total: int,
    failed: int,
    severity: str,
    details: str,
    run_id: str,
    now: datetime,
) -> QualityCheckResult:
    passed = max(total - failed, 0)
    pct = round((passed / total) * 100.0, 2) if total > 0 else 100.0
    if failed == 0:
        status = "PASS"
    elif severity in ("CRITICAL", "HIGH"):
        status = "FAIL"
    else:
        status = "WARN"
    return QualityCheckResult(
        check_name=check_name,
        table_name=table_name,
        records_checked=total,
        records_passed=passed,
        records_failed=failed,
        pass_percentage=pct,
        severity=severity,
        status=status,
        details=details,
        execution_timestamp=now,
        pipeline_run_id=run_id,
    )


def check_required_columns(
    df: DataFrame,
    required_columns: tuple[str, ...],
    table_name: str,
    run_id: str,
    now: datetime,
) -> QualityCheckResult:
    """Verify all required columns exist in the dataset schema."""
    actual = set(df.columns)
    missing = [c for c in required_columns if c not in actual]
    total = len(required_columns)
    failed = len(missing)
    details = "All required columns present" if not missing else f"Missing columns: {missing}"
    return _make_result(
        check_name="schema_required_columns",
        table_name=table_name,
        total=total,
        failed=failed,
        severity="CRITICAL",
        details=details,
        run_id=run_id,
        now=now,
    )


def check_non_empty(
    df: DataFrame,
    table_name: str,
    run_id: str,
    now: datetime,
) -> QualityCheckResult:
    """Verify the dataset contains at least one record."""
    count = df.count()
    failed = 0 if count > 0 else 1
    return _make_result(
        check_name="table_non_empty",
        table_name=table_name,
        total=max(count, 1),
        failed=failed,
        severity="CRITICAL",
        details=f"Row count = {count}",
        run_id=run_id,
        now=now,
    )


def check_condition(
    df: DataFrame,
    *,
    check_name: str,
    table_name: str,
    fail_condition,
    severity: str,
    description: str,
    run_id: str,
    now: datetime,
    total_count: int | None = None,
) -> QualityCheckResult:
    """Evaluate a PySpark boolean failure condition across a DataFrame."""
    total = total_count if total_count is not None else df.count()
    failed = df.filter(fail_condition).count()
    details = f"{description}: {failed} of {total} records flagged" if failed > 0 else f"{description}: 0 issues"
    return _make_result(
        check_name=check_name,
        table_name=table_name,
        total=total,
        failed=failed,
        severity=severity,
        details=details,
        run_id=run_id,
        now=now,
    )


def run_data_quality_suite(spark: SparkSession, config: PipelineConfig, run_id: str) -> dict[str, Any]:
    """Execute all Bronze, Silver, Quarantine, and reconciliation data quality checks."""
    now = datetime.now(UTC)
    bronze_table = config.bronze_table()
    silver_table = config.silver_table()
    quarantine_table = config.quarantine_table()
    dq_table = config.data_quality_table()

    bronze_df = spark.table(bronze_table)
    silver_df = spark.table(silver_table)
    quarantine_df = spark.table(quarantine_table)

    bronze_count = bronze_df.count()
    silver_count = silver_df.count()
    quarantine_count = quarantine_df.count()

    results: list[QualityCheckResult] = []

    # 1. Bronze schema & non-empty checks
    results.append(check_required_columns(bronze_df, config.data_quality.required_columns, bronze_table, run_id, now))
    results.append(check_non_empty(bronze_df, bronze_table, run_id, now))

    # 2. Stage record-count reconciliation (Bronze == Silver + Quarantine)
    reconcile_diff = abs(bronze_count - (silver_count + quarantine_count))
    results.append(
        _make_result(
            check_name="stage_count_reconciliation",
            table_name=silver_table,
            total=bronze_count,
            failed=reconcile_diff,
            severity="CRITICAL",
            details=(
                f"Bronze ({bronze_count}) = Silver ({silver_count}) + "
                f"Quarantine ({quarantine_count}); diff={reconcile_diff}"
            ),
            run_id=run_id,
            now=now,
        )
    )

    # 3. Silver non-empty & mandatory field integrity checks
    results.append(check_non_empty(silver_df, silver_table, run_id, now))

    silver_checks = [
        (
            "silver_missing_game_name",
            F.col("name").isNull() | (F.trim(F.col("name")) == ""),
            "CRITICAL",
            "Missing game name in Silver",
        ),
        (
            "silver_missing_platform",
            F.col("platform").isNull() | (F.trim(F.col("platform")) == ""),
            "CRITICAL",
            "Missing platform in Silver",
        ),
        (
            "silver_missing_genre",
            F.col("genre").isNull() | (F.trim(F.col("genre")) == ""),
            "CRITICAL",
            "Missing genre in Silver",
        ),
        (
            "silver_invalid_rank",
            F.col("rank").isNull() | (F.col("rank") <= 0),
            "HIGH",
            "Null or non-positive rank in Silver",
        ),
        (
            "silver_null_sales_values",
            F.col("na_sales").isNull()
            | F.col("eu_sales").isNull()
            | F.col("jp_sales").isNull()
            | F.col("other_sales").isNull()
            | F.col("global_sales").isNull(),
            "CRITICAL",
            "Null numeric sales values in Silver",
        ),
        (
            "silver_negative_sales_values",
            (F.col("na_sales") < 0)
            | (F.col("eu_sales") < 0)
            | (F.col("jp_sales") < 0)
            | (F.col("other_sales") < 0)
            | (F.col("global_sales") < 0),
            "CRITICAL",
            "Negative sales values in Silver",
        ),
        (
            "silver_out_of_range_year",
            F.col("year").isNotNull()
            & (
                (F.col("year") < config.data_quality.min_valid_year)
                | (F.col("year") > config.data_quality.max_valid_year)
            ),
            "HIGH",
            f"Year outside [{config.data_quality.min_valid_year}, {config.data_quality.max_valid_year}]",
        ),
        (
            "silver_missing_year_completeness",
            F.col("is_year_missing") == F.lit(True),
            "WARNING",
            "Records preserved with missing Year (source N/A)",
        ),
        (
            "silver_missing_publisher_completeness",
            F.col("is_publisher_missing") == F.lit(True),
            "WARNING",
            "Records preserved with missing Publisher (source N/A)",
        ),
        (
            "silver_sales_reconciliation",
            F.col("has_sales_discrepancy") == F.lit(True),
            "WARNING",
            f"|Global_Sales - sum(regional)| > {config.data_quality.sales_reconciliation_tolerance}",
        ),
    ]

    for check_name, cond, severity, desc in silver_checks:
        results.append(
            check_condition(
                silver_df,
                check_name=check_name,
                table_name=silver_table,
                fail_condition=cond,
                severity=severity,
                description=desc,
                run_id=run_id,
                now=now,
                total_count=silver_count,
            )
        )

    # 4. Duplicate check on Silver business key
    dup_count = (
        silver_df.groupBy("name", "platform", "year", "genre", "publisher", "global_sales")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )
    results.append(
        _make_result(
            check_name="silver_no_exact_duplicates",
            table_name=silver_table,
            total=silver_count,
            failed=dup_count,
            severity="HIGH",
            details=f"Duplicate business-key groups in Silver: {dup_count}",
            run_id=run_id,
            now=now,
        )
    )

    # 5. Quarantine rate monitoring
    results.append(
        _make_result(
            check_name="quarantine_record_rate",
            table_name=quarantine_table,
            total=bronze_count,
            failed=quarantine_count,
            severity="WARNING",
            details=f"Quarantined {quarantine_count} of {bronze_count} source records",
            run_id=run_id,
            now=now,
        )
    )

    # Persist results to Delta table (idempotent per pipeline_run_id)
    rows = [asdict(r) for r in results]
    dq_df = spark.createDataFrame(rows, schema=DQ_RESULT_SCHEMA)

    if spark.catalog.tableExists(dq_table):
        (
            dq_df.write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", f"pipeline_run_id = '{run_id}'")
            .saveAsTable(dq_table)
        )
    else:
        dq_df.write.format("delta").mode("overwrite").saveAsTable(dq_table)

    logger.info("Persisted %d data quality check results to '%s'.", len(results), dq_table)

    # Evaluate configurable quality gate
    critical_failures = [r for r in results if r.severity == "CRITICAL" and r.records_failed > 0]
    high_failures = [r for r in results if r.severity == "HIGH" and r.records_failed > 0]
    warnings = [r for r in results if r.status == "WARN"]
    silver_retention_pct = round((silver_count / bronze_count) * 100.0, 2) if bronze_count else 0.0

    gate_passed = True
    gate_reasons: list[str] = []
    if config.data_quality.fail_on_critical and critical_failures:
        gate_passed = False
        gate_reasons.append(f"Critical DQ failures: {[r.check_name for r in critical_failures]}")
    if high_failures:
        gate_passed = False
        gate_reasons.append(f"High-severity DQ failures: {[r.check_name for r in high_failures]}")
    if silver_retention_pct < config.data_quality.min_silver_pass_rate_pct:
        gate_passed = False
        gate_reasons.append(
            f"Silver retention {silver_retention_pct}% < threshold {config.data_quality.min_silver_pass_rate_pct}%"
        )

    summary = {
        "dq_table": dq_table,
        "run_id": run_id,
        "total_checks": len(results),
        "passed_checks": sum(1 for r in results if r.status == "PASS"),
        "warning_checks": len(warnings),
        "failed_checks": len(critical_failures) + len(high_failures),
        "silver_retention_pct": silver_retention_pct,
        "gate_passed": gate_passed,
        "gate_reasons": gate_reasons,
        "checks": [asdict(r) for r in results],
    }

    if not gate_passed:
        logger.error("DATA QUALITY GATE FAILED: %s", "; ".join(gate_reasons))
        raise RuntimeError(f"Data quality gate failed: {'; '.join(gate_reasons)}")

    logger.info(
        "DATA QUALITY GATE PASSED | checks=%d | pass=%d | warn=%d | fail=%d | retention=%.2f%%",
        summary["total_checks"],
        summary["passed_checks"],
        summary["warning_checks"],
        summary["failed_checks"],
        silver_retention_pct,
    )
    return summary
