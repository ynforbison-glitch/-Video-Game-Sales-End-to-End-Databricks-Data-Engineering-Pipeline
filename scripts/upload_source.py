"""Inspect local vgsales.csv, ensure Unity Catalog Volume exists, and upload with size verification."""

from __future__ import annotations

import json
import sys

from vgsales.config import get_workspace_client, load_config
from vgsales.ingestion import (
    ensure_unity_catalog_storage,
    inspect_local_csv,
    upload_csv_to_volume,
)


def main() -> int:
    config = load_config()
    inspection = inspect_local_csv(config.source.local_path)
    client = get_workspace_client(config)
    storage = ensure_unity_catalog_storage(client, config)
    upload = upload_csv_to_volume(client, config)

    print(
        json.dumps(
            {
                "inspection": {
                    "path": inspection.path,
                    "size_bytes": inspection.size_bytes,
                    "encoding": inspection.encoding,
                    "delimiter": inspection.delimiter,
                    "columns": list(inspection.columns),
                    "row_count": inspection.row_count,
                    "duplicate_header_count": inspection.duplicate_header_count,
                    "malformed_row_count": inspection.malformed_row_count,
                },
                "storage": storage,
                "upload": upload,
            },
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
