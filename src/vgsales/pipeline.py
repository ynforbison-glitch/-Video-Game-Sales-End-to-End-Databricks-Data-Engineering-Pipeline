"""End-to-end Video Game Sales pipeline orchestrator."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from typing import Any

from vgsales.aggregations import build_gold_tables
from vgsales.config import PipelineConfig, get_spark_session, get_workspace_client, load_config
from vgsales.data_quality import run_data_quality_suite
from vgsales.ingestion import (
    ensure_unity_catalog_storage,
    ingest_to_bronze,
    inspect_local_csv,
    upload_csv_to_volume,
)
from vgsales.logging_config import get_logger
from vgsales.transformations import run_silver_layer

logger = get_logger("pipeline")


def verify_tables(spark, config: PipelineConfig) -> dict[str, int]:
    """Verify all Bronze, Silver, Quarantine, DQ, and Gold tables exist and are readable."""
    tables_to_check = [
        config.bronze_table(),
        config.silver_table(),
        config.quarantine_table(),
        config.data_quality_table(),
        *(config.gold_table(k) for k in config.tables["gold"]),
    ]
    counts: dict[str, int] = {}
    for table in tables_to_check:
        if not spark.catalog.tableExists(table):
            raise RuntimeError(f"Expected Unity Catalog table does not exist: {table}")
        counts[table] = spark.table(table).count()
        logger.info("Verified table '%s': %d rows", table, counts[table])
    return counts


def run_pipeline(
    config: PipelineConfig | None = None,
    *,
    stage: str = "all",
    run_id: str | None = None,
    skip_upload: bool = False,
) -> dict[str, Any]:
    """Execute the complete pipeline or an individual stage on remote Databricks compute."""
    cfg = config or load_config()
    pipeline_run_id = run_id or f"vgsales-{datetime.now(UTC).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:8]}"
    started_at = datetime.now(UTC)

    logger.info("=== Starting vgsales pipeline | run_id=%s | stage=%s ===", pipeline_run_id, stage)
    summary: dict[str, Any] = {
        "run_id": pipeline_run_id,
        "stage": stage,
        "started_at": started_at.isoformat(),
        "catalog": cfg.databricks.catalog,
        "schema": cfg.databricks.schema,
        "volume_path": cfg.volume_file_path,
        "steps": {},
    }

    client = get_workspace_client(cfg)

    if stage in ("all", "verify", "upload") and not skip_upload:
        inspection = inspect_local_csv(cfg.source.local_path)
        summary["steps"]["inspect_source"] = {
            "path": inspection.path,
            "size_bytes": inspection.size_bytes,
            "row_count": inspection.row_count,
            "columns": list(inspection.columns),
            "encoding": inspection.encoding,
            "delimiter": inspection.delimiter,
            "duplicate_headers": inspection.duplicate_header_count,
            "malformed_rows": inspection.malformed_row_count,
        }
        storage = ensure_unity_catalog_storage(client, cfg)
        summary["steps"]["unity_catalog_storage"] = storage

    if stage in ("all", "upload") and not skip_upload:
        upload_res = upload_csv_to_volume(client, cfg)
        summary["steps"]["upload_source"] = upload_res

    if stage in ("all", "bronze", "silver", "quality", "gold", "verify_tables"):
        spark = get_spark_session(cfg)
        logger.info("Connected to remote Databricks Spark version: %s", spark.version)
        summary["spark_version"] = spark.version

        if stage in ("all", "bronze"):
            summary["steps"]["bronze"] = ingest_to_bronze(spark, cfg, pipeline_run_id)

        if stage in ("all", "silver"):
            summary["steps"]["silver"] = run_silver_layer(spark, cfg, pipeline_run_id)

        if stage in ("all", "quality"):
            summary["steps"]["data_quality"] = run_data_quality_suite(spark, cfg, pipeline_run_id)

        if stage in ("all", "gold"):
            summary["steps"]["gold"] = build_gold_tables(spark, cfg)

        if stage in ("all", "verify_tables"):
            summary["steps"]["verified_tables"] = verify_tables(spark, cfg)

    finished_at = datetime.now(UTC)
    summary["finished_at"] = finished_at.isoformat()
    summary["duration_seconds"] = round((finished_at - started_at).total_seconds(), 2)
    logger.info(
        "=== Completed vgsales pipeline | run_id=%s | duration=%.2fs ===",
        pipeline_run_id,
        summary["duration_seconds"],
    )
    return summary


def main() -> None:
    """CLI entrypoint for Databricks Jobs python_wheel_task or local execution."""
    import argparse

    parser = argparse.ArgumentParser(description="Run the Video Game Sales Databricks pipeline.")
    parser.add_argument(
        "--stage",
        default="all",
        choices=["all", "verify", "upload", "bronze", "silver", "quality", "gold", "verify_tables"],
        help="Pipeline stage to execute.",
    )
    parser.add_argument("--config", default=None, help="Optional path to pipeline_config.yml.")
    parser.add_argument("--run-id", default=None, help="Optional explicit pipeline run ID.")
    parser.add_argument(
        "--skip-upload",
        action="store_true",
        help="Skip local CSV inspection and upload (for remote Databricks Job runs).",
    )
    args = parser.parse_args()

    cfg = load_config(args.config)
    result = run_pipeline(
        cfg,
        stage=args.stage,
        run_id=args.run_id,
        skip_upload=args.skip_upload,
    )
    print(json.dumps(result, indent=2, default=str))


if __name__ == "__main__":
    main()
