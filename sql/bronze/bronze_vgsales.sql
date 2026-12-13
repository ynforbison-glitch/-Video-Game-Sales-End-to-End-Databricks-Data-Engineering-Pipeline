-- Bronze Layer Reference Query
-- Inspect raw ingested Video Game Sales records and ingestion lineage metadata.

SELECT
    COUNT(*) AS total_bronze_rows,
    COUNT(DISTINCT _pipeline_run_id) AS pipeline_runs,
    MIN(_ingestion_timestamp) AS first_ingested_at,
    MAX(_ingestion_timestamp) AS last_ingested_at,
    ANY_VALUE(_source_file) AS source_file
FROM workspace.vgsales.vgsales_bronze;
