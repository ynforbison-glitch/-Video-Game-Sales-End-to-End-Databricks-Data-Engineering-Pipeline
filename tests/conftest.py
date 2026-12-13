"""Shared pytest fixtures using remote Databricks Serverless Spark (never local Spark)."""

from __future__ import annotations

import pytest

from vgsales.config import PipelineConfig, get_spark_session, load_config


@pytest.fixture(scope="session")
def pipeline_config() -> PipelineConfig:
    return load_config()


@pytest.fixture(scope="session")
def spark(pipeline_config: PipelineConfig):
    """Remote Databricks Spark session shared across the test suite."""
    return get_spark_session(pipeline_config)
