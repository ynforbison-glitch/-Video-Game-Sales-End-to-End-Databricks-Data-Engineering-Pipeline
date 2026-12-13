"""Source CSV inspection, Unity Catalog Volume upload, and Bronze Delta ingestion."""

from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound, ResourceAlreadyExists, ResourceDoesNotExist
from databricks.sdk.service.catalog import VolumeType
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from vgsales.config import PipelineConfig
from vgsales.logging_config import get_logger

logger = get_logger("ingestion")


@dataclass(frozen=True)
class SourceInspectionResult:
    """Metadata gathered from inspecting the local CSV file prior to upload."""

    path: str
    size_bytes: int
    encoding: str
    delimiter: str
    columns: tuple[str, ...]
    row_count: int
    duplicate_header_count: int
    malformed_row_count: int


def inspect_local_csv(local_path: str | Path) -> SourceInspectionResult:
    """Verify the local CSV file exists and inspect its basic structure."""
    path = Path(local_path)
    if not path.is_file():
        raise FileNotFoundError(f"Source CSV not found at: {path}")

    raw_bytes = path.read_bytes()
    size_bytes = len(raw_bytes)

    decoded_text: str | None = None
    detected_encoding = "utf-8"
    for encoding in ("utf-8-sig", "utf-8", "latin-1"):
        try:
            decoded_text = raw_bytes.decode(encoding)
            detected_encoding = encoding
            break
        except UnicodeDecodeError:
            continue

    if decoded_text is None:
        raise ValueError(f"Unable to decode source CSV: {path}")

    lines = decoded_text.splitlines()
    if not lines:
        raise ValueError(f"Source CSV is empty: {path}")

    sniffer = csv.Sniffer()
    try:
        dialect = sniffer.sniff("\n".join(lines[:20]), delimiters=",;\t|")
        delimiter = dialect.delimiter
    except csv.Error:
        delimiter = ","

    reader = csv.reader(lines, delimiter=delimiter)
    header = next(reader)
    data_rows = list(reader)

    duplicate_headers = sum(1 for row in data_rows if row == header)
    malformed_rows = sum(1 for row in data_rows if len(row) != len(header))

    result = SourceInspectionResult(
        path=str(path),
        size_bytes=size_bytes,
        encoding=detected_encoding,
        delimiter=delimiter,
        columns=tuple(header),
        row_count=len(data_rows),
        duplicate_header_count=duplicate_headers,
        malformed_row_count=malformed_rows,
    )
    logger.info(
        "Inspected local source CSV: %s | size=%d bytes | rows=%d | cols=%d | "
        "encoding=%s | delimiter=%r | dup_headers=%d | malformed=%d",
        result.path,
        result.size_bytes,
        result.row_count,
        len(result.columns),
        result.encoding,
        result.delimiter,
        result.duplicate_header_count,
        result.malformed_row_count,
    )
    return result


def ensure_unity_catalog_storage(client: WorkspaceClient, config: PipelineConfig) -> dict[str, str]:
    """Ensure the target Unity Catalog schema and managed volume exist."""
    catalog = config.databricks.catalog
    schema = config.databricks.schema
    volume = config.databricks.volume
    full_schema = f"{catalog}.{schema}"
    full_volume = f"{catalog}.{schema}.{volume}"

    # Verify catalog accessibility
    client.catalogs.get(catalog)
    logger.info("Verified Unity Catalog '%s' is accessible.", catalog)

    # Create schema if missing
    try:
        client.schemas.get(full_schema)
        logger.info("Unity Catalog schema '%s' already exists.", full_schema)
    except (ResourceDoesNotExist, NotFound):
        client.schemas.create(
            name=schema,
            catalog_name=catalog,
            comment="Video Game Sales Medallion Data Engineering Pipeline",
        )
        logger.info("Created Unity Catalog schema '%s'.", full_schema)

    # Create managed volume if missing
    try:
        client.volumes.read(full_volume)
        logger.info("Unity Catalog volume '%s' already exists.", full_volume)
    except (ResourceDoesNotExist, NotFound):
        try:
            client.volumes.create(
                catalog_name=catalog,
                schema_name=schema,
                name=volume,
                volume_type=VolumeType.MANAGED,
                comment="Raw ingested source files for Video Game Sales pipeline",
            )
            logger.info("Created managed Unity Catalog volume '%s'.", full_volume)
        except ResourceAlreadyExists:
            logger.info("Unity Catalog volume '%s' already exists.", full_volume)

    # Ensure parent directory inside volume exists
    remote_dir = str(Path(config.volume_file_path).parent)
    client.files.create_directory(remote_dir)
    logger.info("Verified volume directory '%s'.", remote_dir)

    return {
        "catalog": catalog,
        "schema": full_schema,
        "volume": full_volume,
        "volume_path": config.volume_file_path,
    }


def upload_csv_to_volume(client: WorkspaceClient, config: PipelineConfig) -> dict[str, Any]:
    """Upload the local CSV to the Unity Catalog Volume and verify exact byte size."""
    local_path = Path(config.source.local_path)
    if not local_path.is_file():
        raise FileNotFoundError(f"Source CSV not found: {local_path}")

    local_size = local_path.stat().st_size
    remote_path = config.volume_file_path

    logger.info("Uploading '%s' (%d bytes) to '%s'...", local_path, local_size, remote_path)
    with local_path.open("rb") as file_handle:
        client.files.upload(remote_path, file_handle, overwrite=True)

    metadata = client.files.get_metadata(remote_path)
    remote_size = metadata.content_length
    if remote_size != local_size:
        raise RuntimeError(f"Uploaded file size mismatch: local={local_size} bytes, remote={remote_size} bytes.")

    logger.info(
        "Upload verified successfully: '%s' (%d bytes matches local source).",
        remote_path,
        remote_size,
    )
    return {
        "local_path": str(local_path),
        "remote_path": remote_path,
        "local_size_bytes": local_size,
        "remote_size_bytes": remote_size,
        "verified": True,
    }


def ingest_to_bronze(spark: SparkSession, config: PipelineConfig, run_id: str) -> dict[str, Any]:
    """Read raw CSV from Unity Catalog Volume on remote Spark and persist Bronze Delta table.

    All source columns are preserved as raw strings to prevent silent data loss
    during ingestion. Ingestion metadata and lineage columns are appended.
    """
    volume_path = config.volume_file_path
    bronze_table = config.bronze_table()
    ingestion_ts = datetime.now(UTC).isoformat()

    logger.info("Reading raw CSV on remote Spark from '%s'...", volume_path)
    raw_df: DataFrame = (
        spark.read.format("csv")
        .option("header", "true")
        .option("inferSchema", "false")
        .option("multiLine", "false")
        .option("escape", '"')
        .option("quote", '"')
        .option("mode", "PERMISSIVE")
        .load(volume_path)
    )

    # Validate required columns exist at ingestion boundary
    actual_columns = set(raw_df.columns)
    missing_columns = [c for c in config.data_quality.required_columns if c not in actual_columns]
    if missing_columns:
        raise ValueError(f"Bronze schema validation failed. Missing required columns: {missing_columns}")

    bronze_df = (
        raw_df.withColumn("_ingestion_timestamp", F.lit(ingestion_ts).cast("timestamp"))
        .withColumn("_source_file", F.lit(volume_path))
        .withColumn("_pipeline_run_id", F.lit(run_id))
        .withColumn("_bronze_row_id", F.monotonically_increasing_id())
    )

    logger.info("Writing Bronze Delta table '%s' (overwrite, idempotent)...", bronze_table)
    (bronze_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(bronze_table))

    row_count = spark.table(bronze_table).count()
    logger.info("Bronze table '%s' persisted successfully with %d rows.", bronze_table, row_count)

    return {
        "table": bronze_table,
        "source_file": volume_path,
        "row_count": row_count,
        "columns": raw_df.columns,
        "run_id": run_id,
        "ingestion_timestamp": ingestion_ts,
    }
