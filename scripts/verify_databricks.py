"""Verify Databricks workspace auth, Unity Catalog access, and remote Spark Serverless connectivity."""

from __future__ import annotations

import json
import sys

from vgsales.config import get_spark_session, get_workspace_client, load_config
from vgsales.logging_config import get_logger

logger = get_logger("verify_databricks")


def main() -> int:
    config = load_config()
    client = get_workspace_client(config)

    me = client.current_user.me()
    catalog = client.catalogs.get(config.databricks.catalog)
    warehouse = client.warehouses.get(config.databricks.warehouse_id)

    spark = get_spark_session(config)
    spark_check = spark.sql(
        "SELECT current_user() AS user, current_catalog() AS catalog, current_version().dbr_version AS dbr_version"
    ).collect()[0]

    report = {
        "authenticated_user": me.user_name,
        "workspace_host": client.config.host,
        "catalog": catalog.name,
        "sql_warehouse": {
            "id": warehouse.id,
            "name": warehouse.name,
            "state": str(warehouse.state),
            "serverless": warehouse.enable_serverless_compute,
        },
        "remote_spark": {
            "spark_version": spark.version,
            "dbr_version": spark_check["dbr_version"],
            "user": spark_check["user"],
            "default_catalog": spark_check["catalog"],
        },
    }
    print(json.dumps(report, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
