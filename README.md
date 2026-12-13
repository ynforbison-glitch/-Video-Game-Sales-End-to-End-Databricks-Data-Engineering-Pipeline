# Video Game Sales — End-to-End Databricks Data Engineering Pipeline

A production-quality **Medallion Architecture** (Bronze → Silver → Gold) data engineering project built with **PySpark**, **Delta Lake**, **Unity Catalog**, **Databricks Connect**, **Databricks Asset Bundles**, and **Databricks AI/BI (Lakeview) Dashboards** for the Video Game Sales (`vgsales.csv`) dataset.

All Spark transformations, validations, and analytical aggregations are engineered to run exclusively on **remote Databricks Serverless Compute** — never via a local Spark session or local Pandas processing.

---

## 1. Architecture

```mermaid
flowchart LR
    A["Local Source<br/>~/Downloads/vgsales.csv<br/>(1,355,781 bytes | 16,598 rows)"]
    B["Unity Catalog Volume<br/>/Volumes/workspace/vgsales/raw_data/raw/vgsales.csv"]
    C["Bronze Delta Table<br/>workspace.vgsales.vgsales_bronze"]
    D["Silver Delta Table<br/>workspace.vgsales.vgsales_silver"]
    Q["Quarantine Delta Table<br/>workspace.vgsales.vgsales_quarantine"]
    DQ["Data Quality Framework & Gate<br/>workspace.vgsales.vgsales_data_quality_results"]
    G["Gold Analytical Delta Tables (8)<br/>workspace.vgsales.gold_*"]
    D1["AI/BI Dashboard 1<br/>Executive Overview"]
    D2["AI/BI Dashboard 2<br/>Market Analysis"]

    A -->|Databricks SDK Upload + Byte Verification| B
    B -->|Remote Databricks Serverless Spark| C
    C -->|Clean, Cast, Deduplicate| D
    C -->|Integrity Failures| Q
    D --> DQ
    Q --> DQ
    DQ -->|Quality Gate PASS| G
    G -->|Serverless Starter Warehouse| D1
    G -->|Serverless Starter Warehouse| D2
```

---

## 2. Technology Stack

| Component | Technology |
|---|---|
| Distributed Compute | Databricks Serverless Compute via `databricks-connect==16.4.24` |
| Storage & Governance | Unity Catalog (`workspace.vgsales`), Unity Catalog Managed Volumes, Delta Lake |
| SDK & Automation | `databricks-sdk==0.175.0`, Databricks CLI `v0.299.0`, Databricks Asset Bundles |
| Python Environment | Python `3.12.13` managed by `uv` (`.venv`) |
| BI & Visualisation | Databricks AI/BI (Lakeview) Dashboards on `Serverless Starter Warehouse` |
| Quality & Testing | Reusable PySpark DQ Framework, `pytest`, `ruff` |

---

## 3. Deployed Databricks Resources

- **Workspace Host:** `https://dbc-8fa96bc0-518a.cloud.databricks.com`
- **Authentication Profile:** `DEFAULT` (`auth_type = databricks-cli`)
- **SQL Warehouse:** `Serverless Starter Warehouse` (`14c6c26513fa95ee`)
- **Unity Catalog:** `workspace`
- **Schema:** `workspace.vgsales`
- **Managed Volume:** `workspace.vgsales.raw_data`
- **Uploaded Source File:** `/Volumes/workspace/vgsales/raw_data/raw/vgsales.csv` (`1,355,781` bytes, verified)

### Target Delta Tables

| Layer | Table Name | Purpose |
|---|---|---|
| Bronze | `workspace.vgsales.vgsales_bronze` | Raw source strings + ingestion timestamp, source file, run ID, row ID |
| Silver | `workspace.vgsales.vgsales_silver` | Standardized, typed, deduplicated records with reconciliation flags |
| Quarantine | `workspace.vgsales.vgsales_quarantine` | Rejected records with explicit `rejection_reason` array & lineage |
| Data Quality | `workspace.vgsales.vgsales_data_quality_results` | Persistent check-level DQ metrics per pipeline run |
| Gold | `workspace.vgsales.gold_sales_overview` | Executive single-row KPI summary |
| Gold | `workspace.vgsales.gold_sales_by_year` | Annual sales & release count trends |
| Gold | `workspace.vgsales.gold_sales_by_genre` | Genre sales & market share |
| Gold | `workspace.vgsales.gold_sales_by_platform` | Platform sales, lifespan, and market share |
| Gold | `workspace.vgsales.gold_sales_by_publisher` | Publisher dominance & portfolio breadth |
| Gold | `workspace.vgsales.gold_sales_by_region` | Regional contribution (NA, EU, JP, Other) |
| Gold | `workspace.vgsales.gold_top_games` | Ranked games with regional share percentages |
| Gold | `workspace.vgsales.gold_genre_platform_analysis` | Multi-dimensional cube powering heatmaps & interactive filters |

---

## 4. Project Structure

```text
.
├── config/
│   └── pipeline_config.yml          # Centralized catalog, schema, volume, table & DQ config
├── dashboards/
│   ├── executive_overview/
│   │   └── executive_overview.lvdash.json
│   └── market_analysis/
│       └── market_analysis.lvdash.json
├── resources/
│   └── jobs.yml                     # Databricks Asset Bundle serverless workflow job
├── scripts/
│   ├── verify_databricks.py         # Workspace, UC, warehouse & remote Spark verification
│   ├── upload_source.py             # Local CSV inspection, UC volume setup & verified upload
│   └── run_pipeline.py              # CLI runner for full or stage-by-stage execution
├── sql/
│   ├── bronze/bronze_vgsales.sql
│   ├── silver/silver_vgsales.sql
│   └── gold/gold_analytics.sql
├── src/vgsales/
│   ├── config.py                    # YAML config loader & strict remote DatabricksSession
│   ├── logging_config.py            # Structured logging without secret leakage
│   ├── ingestion.py                 # Local inspection, UC volume upload & Bronze Delta write
│   ├── transformations.py           # Silver cleaning, ANSI-safe casting & Quarantine routing
│   ├── data_quality.py              # Reusable PySpark DQ checks & configurable quality gate
│   ├── aggregations.py              # 8 optimized Gold analytical Delta tables
│   ├── pipeline.py                  # End-to-end orchestrator & CLI wheel entrypoint
│   └── dashboard_manager.py         # Lakeview AI/BI dashboard generator & deployer
├── tests/
│   ├── conftest.py                  # Remote Databricks Serverless Spark pytest fixture
│   ├── test_schema.py
│   ├── test_transformations.py
│   └── test_data_quality.py
├── databricks.yml                   # Databricks Asset Bundle configuration
├── pyproject.toml                   # Python 3.12 + Databricks Connect dependencies
└── README.md
```

---

## 5. Prerequisites & Installation

1. Authenticated Databricks CLI profile (`DEFAULT`) configured via `databricks auth login`.
2. `uv` installed (detected at `/Users/mac/.local/bin/uv`).
3. Source file present at `/Users/mac/Downloads/vgsales.csv`.

```bash
# Create Python 3.12 virtual environment and install dependencies
uv sync --python 3.12 --extra dev
```

> **macOS gRPC Note:** `src/vgsales/config.py` automatically sets `GRPC_DNS_RESOLVER=native` to prevent macOS `c-ares` DNS hangs during Databricks Connect initialization.

---

## 6. Medallion Layers & Data Quality Framework

- **Ingestion (`src/vgsales/ingestion.py`):** Verifies local CSV encoding (`utf-8-sig`), delimiter (`,`), headers (11 columns), row count (`16,598`), duplicate headers (`0`), and malformed rows (`0`), uploads to `/Volumes/workspace/vgsales/raw_data/raw/vgsales.csv`, and validates exact byte-length equality (`1,355,781` bytes).
- **Bronze (`vgsales_bronze`):** Reads raw CSV on remote Spark with `inferSchema=false` to prevent silent truncation, appends `_ingestion_timestamp`, `_source_file`, `_pipeline_run_id`, and `_bronze_row_id`, and writes idempotently as Delta.
- **Silver (`vgsales_silver`) & Quarantine (`vgsales_quarantine`):**
  - Trims whitespace and converts sentinel tokens (`""`, `"N/A"`, `"NA"`, `"NULL"`, `"NONE"`) to SQL `NULL`.
  - Uses ANSI-safe `try_cast` for `rank` (`INT`), `year` (`INT`), and all 5 sales metrics (`DOUBLE`).
  - Preserves records with missing `year` or `publisher` in Silver (with `is_year_missing` and `is_publisher_missing` flags) without fabricating values.
  - Flags regional vs. global sales discrepancies exceeding `±0.02` (`has_sales_discrepancy`).
  - Routes severe failures (`INVALID_RANK`, `MISSING_GAME_NAME`, `MISSING_PLATFORM`, `MISSING_GENRE`, `INVALID_YEAR`, `INVALID_SALES_VALUE`, `NEGATIVE_SALES_VALUE`, `DUPLICATE_RECORD`) to `vgsales_quarantine` with explicit rejection reasons.
- **Data Quality Gate (`src/vgsales/data_quality.py`):** Evaluates 16 checks across Bronze, Silver, Quarantine, and stage count reconciliation (`Bronze == Silver + Quarantine`), persists every check to `workspace.vgsales.vgsales_data_quality_results` (idempotent per `pipeline_run_id`), halts on `CRITICAL`/`HIGH` failures or retention below `95%`, and records non-critical `WARNING` metrics.
- **Gold (`src/vgsales/aggregations.py`):** Builds and runs `OPTIMIZE` on all 8 analytical Delta tables without over-partitioning.

---

## 7. Databricks AI/BI Dashboards

Both dashboards are generated and published in Databricks via `python -m vgsales.dashboard_manager`:

1. **Video Game Sales — Executive Overview**
   - Artifact: `dashboards/executive_overview/executive_overview.lvdash.json`
   - Includes 6 KPI cards (Total Global Sales, Game Releases, Platforms, Publishers, Genres, Year Span) and 7 charts (Sales by Year, Genre, Platform, Region Bar & Pie, Top 10 Games, Top 10 Publishers).
2. **Video Game Market Analysis**
   - Artifact: `dashboards/market_analysis/market_analysis.lvdash.json`
   - Includes interactive multi-select filters (**Release Year, Platform, Genre, Publisher**), Platform & Genre comparisons, a **Genre vs. Platform Heatmap**, annual sales & release trends, Publisher & Regional comparisons, and a detailed Top 100 analytical table.

---

## 8. Execution Commands

### Run the pipeline from Docker (Databricks remote Spark)

Docker runs the Python client and Databricks CLI only. Spark transformations
continue to execute on Databricks Serverless; this project does not start local
Spark in the container.

1. Install and start Docker Desktop.
2. Set the source CSV path and build the image:

   ```bash
   export VGSALES_SOURCE_FILE="$HOME/Downloads/vgsales.csv"
   docker compose build
   ```

3. Use your existing host OAuth profile to provide a short-lived access token
   directly to each one-shot container. The token is not printed or written to
   a file, and `--rm` removes the container after execution:

   ```bash
   DATABRICKS_TOKEN="$("$HOME/.local/bin/databricks" auth token DEFAULT -o json | python3 -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')" \
     docker compose run --rm --entrypoint python pipeline scripts/verify_databricks.py

   DATABRICKS_TOKEN="$("$HOME/.local/bin/databricks" auth token DEFAULT -o json | python3 -c 'import json,sys; print(json.load(sys.stdin)["access_token"])')" \
     docker compose run --rm pipeline
   ```

The CSV is mounted read-only at `/data/vgsales.csv`. OAuth profile/cache data is
kept on the host by the Databricks CLI; only a short-lived access token is
passed to the container environment at runtime. Do not print or log the token.

### Run directly on the host

```bash
# 1. Verify Databricks auth, Unity Catalog & remote Serverless Spark
.venv/bin/python scripts/verify_databricks.py

# 2. Inspect local CSV, ensure UC Volume & upload source file
.venv/bin/python scripts/upload_source.py

# 3. Run full end-to-end Medallion pipeline on remote Databricks Serverless Compute
.venv/bin/python scripts/run_pipeline.py --stage all

# 4. Or run individual stages (idempotent reruns)
.venv/bin/python scripts/run_pipeline.py --stage bronze --skip-upload
.venv/bin/python scripts/run_pipeline.py --stage silver --skip-upload
.venv/bin/python scripts/run_pipeline.py --stage quality --skip-upload
.venv/bin/python scripts/run_pipeline.py --stage gold --skip-upload
.venv/bin/python scripts/run_pipeline.py --stage verify_tables --skip-upload

# 5. Deploy / update both Databricks AI/BI Dashboards
.venv/bin/python -m vgsales.dashboard_manager

# 6. Validate & deploy Databricks Asset Bundle Job
databricks bundle validate
databricks bundle deploy
databricks bundle run vgsales_medallion_pipeline

# 7. Run remote-Spark pytest suite and linter
.venv/bin/pytest
.venv/bin/ruff check src tests scripts
```

---

## 9. Monitoring & Troubleshooting

- **Idempotency:** Rerunning the pipeline overwrites Bronze, Silver, Quarantine, and Gold Delta tables cleanly without creating duplicates, and uses `replaceWhere` on `pipeline_run_id` for `vgsales_data_quality_results`.
- **`SERVERLESS_COMPUTE_EXHAUSTED`:** If Databricks returns `RESOURCE_EXHAUSTED: Sorry, cannot run the resource because you've exhausted your available credits`, upgrade the Databricks account / add a payment method in the Databricks Account Console, then rerun `.venv/bin/python scripts/run_pipeline.py --stage all` and `.venv/bin/pytest`.
- **No Local Spark Fallback:** `get_spark_session()` intentionally raises `RuntimeError` if remote Databricks compute is unavailable, ensuring datasets are never silently processed locally.
