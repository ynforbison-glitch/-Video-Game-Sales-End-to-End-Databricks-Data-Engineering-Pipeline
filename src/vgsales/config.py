"""Configuration loading and remote Databricks session management."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

# Prevent macOS c-ares DNS hangs in gRPC used by Databricks Connect.
os.environ.setdefault("GRPC_DNS_RESOLVER", "native")

import yaml
from databricks.sdk import WorkspaceClient

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config" / "pipeline_config.yml"


@dataclass(frozen=True)
class DatabricksConfig:
    """Databricks workspace, compute, and Unity Catalog configuration."""

    profile: str
    serverless: bool
    warehouse_id: str
    catalog: str
    schema: str
    volume: str

    @property
    def full_schema(self) -> str:
        return f"{self.catalog}.{self.schema}"

    @property
    def volume_root(self) -> str:
        return f"/Volumes/{self.catalog}/{self.schema}/{self.volume}"

    def table_name(self, name: str) -> str:
        return f"{self.catalog}.{self.schema}.{name}"


@dataclass(frozen=True)
class SourceConfig:
    """Local source file and Unity Catalog Volume destination."""

    local_path: str
    volume_subpath: str


@dataclass(frozen=True)
class DataQualityConfig:
    """Configurable thresholds and rules for data quality checks."""

    min_valid_year: int
    max_valid_year: int
    sales_reconciliation_tolerance: float
    required_columns: tuple[str, ...]
    fail_on_critical: bool = True
    min_silver_pass_rate_pct: float = 95.0


@dataclass(frozen=True)
class PipelineConfig:
    """Top-level pipeline configuration."""

    databricks: DatabricksConfig
    source: SourceConfig
    tables: dict[str, Any] = field(default_factory=dict)
    data_quality: DataQualityConfig = field(
        default_factory=lambda: DataQualityConfig(
            min_valid_year=1970,
            max_valid_year=2026,
            sales_reconciliation_tolerance=0.02,
            required_columns=(),
        )
    )

    @property
    def volume_file_path(self) -> str:
        subpath = self.source.volume_subpath.lstrip("/")
        return f"{self.databricks.volume_root}/{subpath}"

    def bronze_table(self) -> str:
        return self.databricks.table_name(self.tables["bronze"])

    def silver_table(self) -> str:
        return self.databricks.table_name(self.tables["silver"])

    def quarantine_table(self) -> str:
        return self.databricks.table_name(self.tables["quarantine"])

    def data_quality_table(self) -> str:
        return self.databricks.table_name(self.tables["data_quality"])

    def gold_table(self, key: str) -> str:
        return self.databricks.table_name(self.tables["gold"][key])


DEFAULT_CONFIG_DATA: dict[str, Any] = {
    "databricks": {
        "profile": "DEFAULT",
        "serverless": True,
        "warehouse_id": "",
        "catalog": "workspace",
        "schema": "vgsales",
        "volume": "raw_data",
    },
    "source": {
        "local_path": "/Users/mac/Downloads/vgsales.csv",
        "volume_subpath": "raw/vgsales.csv",
    },
    "tables": {
        "bronze": "vgsales_bronze",
        "silver": "vgsales_silver",
        "quarantine": "vgsales_quarantine",
        "data_quality": "vgsales_data_quality_results",
        "gold": {
            "sales_overview": "gold_sales_overview",
            "sales_by_year": "gold_sales_by_year",
            "sales_by_genre": "gold_sales_by_genre",
            "sales_by_platform": "gold_sales_by_platform",
            "sales_by_publisher": "gold_sales_by_publisher",
            "sales_by_region": "gold_sales_by_region",
            "top_games": "gold_top_games",
            "genre_platform_analysis": "gold_genre_platform_analysis",
        },
    },
    "data_quality": {
        "min_valid_year": 1970,
        "max_valid_year": 2026,
        "sales_reconciliation_tolerance": 0.02,
        "required_columns": [
            "Rank",
            "Name",
            "Platform",
            "Year",
            "Genre",
            "Publisher",
            "NA_Sales",
            "EU_Sales",
            "JP_Sales",
            "Other_Sales",
            "Global_Sales",
        ],
        "fail_on_critical": True,
        "min_silver_pass_rate_pct": 95.0,
    },
}


def load_config(config_path: str | Path | None = None) -> PipelineConfig:
    """Load pipeline configuration from YAML, with built-in defaults for remote wheel execution."""
    path = Path(config_path) if config_path else DEFAULT_CONFIG_PATH
    if path.is_file():
        with path.open("r", encoding="utf-8") as handle:
            raw = yaml.safe_load(handle)
    else:
        raw = DEFAULT_CONFIG_DATA

    db_raw = raw["databricks"]
    src_raw = raw["source"]
    dq_raw = raw["data_quality"]

    databricks_cfg = DatabricksConfig(
        profile=os.getenv("DATABRICKS_CONFIG_PROFILE", db_raw["profile"]),
        serverless=bool(db_raw.get("serverless", True)),
        warehouse_id=os.getenv("DATABRICKS_WAREHOUSE_ID", db_raw["warehouse_id"]),
        catalog=os.getenv("VGSALES_CATALOG", db_raw["catalog"]),
        schema=os.getenv("VGSALES_SCHEMA", db_raw["schema"]),
        volume=os.getenv("VGSALES_VOLUME", db_raw["volume"]),
    )

    source_cfg = SourceConfig(
        local_path=os.getenv("VGSALES_SOURCE_PATH", src_raw["local_path"]),
        volume_subpath=src_raw["volume_subpath"],
    )

    dq_cfg = DataQualityConfig(
        min_valid_year=int(dq_raw["min_valid_year"]),
        max_valid_year=int(dq_raw["max_valid_year"]),
        sales_reconciliation_tolerance=float(dq_raw["sales_reconciliation_tolerance"]),
        required_columns=tuple(dq_raw["required_columns"]),
        fail_on_critical=bool(dq_raw.get("fail_on_critical", True)),
        min_silver_pass_rate_pct=float(dq_raw.get("min_silver_pass_rate_pct", 95.0)),
    )

    return PipelineConfig(
        databricks=databricks_cfg,
        source=source_cfg,
        tables=raw["tables"],
        data_quality=dq_cfg,
    )


def get_workspace_client(config: PipelineConfig) -> WorkspaceClient:
    """Create an authenticated Databricks WorkspaceClient using the configured profile.

    When running inside a Databricks Job/Notebook runtime, falls back to the
    in-cluster default authentication automatically.
    """
    if os.getenv("DATABRICKS_RUNTIME_VERSION"):
        return WorkspaceClient()
    return WorkspaceClient(profile=config.databricks.profile)


def get_spark_session(config: PipelineConfig):
    """Return a remote Databricks Spark session via Databricks Connect.

    Never falls back to a local SparkSession. Raises RuntimeError if remote
    Databricks compute is unavailable.
    """
    # When executing directly inside a Databricks Job on remote compute,
    # SparkSession.getActiveSession() is already backed by remote Databricks compute.
    if os.getenv("DATABRICKS_RUNTIME_VERSION"):
        from pyspark.sql import SparkSession

        active = SparkSession.getActiveSession()
        if active is not None:
            return active
        return SparkSession.builder.getOrCreate()

    try:
        from databricks.connect import DatabricksSession
    except ImportError as exc:
        raise RuntimeError(
            "databricks-connect is not installed in the active environment. "
            "Install dependencies via `uv sync` before running the pipeline."
        ) from exc

    builder = DatabricksSession.builder.profile(config.databricks.profile)
    if config.databricks.serverless:
        builder = builder.serverless(True)

    try:
        spark = builder.getOrCreate()
    except Exception as exc:
        raise RuntimeError(
            f"Failed to connect to remote Databricks compute using profile "
            f"'{config.databricks.profile}' (serverless={config.databricks.serverless}). "
            f"Refusing to fall back to local Spark. Root error: {exc}"
        ) from exc

    return spark
