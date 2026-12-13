-- Silver & Quarantine Layer Reference Queries

-- 1. Silver vs Quarantine record reconciliation
SELECT
    (SELECT COUNT(*) FROM workspace.vgsales.vgsales_bronze) AS bronze_rows,
    (SELECT COUNT(*) FROM workspace.vgsales.vgsales_silver) AS silver_rows,
    (SELECT COUNT(*) FROM workspace.vgsales.vgsales_quarantine) AS quarantine_rows;

-- 2. Quarantine breakdown by rejection reason
SELECT
    rejection_reason,
    COUNT(*) AS quarantined_records
FROM workspace.vgsales.vgsales_quarantine
GROUP BY rejection_reason
ORDER BY quarantined_records DESC;

-- 3. Latest Data Quality check summary
SELECT
    check_name,
    table_name,
    records_checked,
    records_passed,
    records_failed,
    pass_percentage,
    severity,
    status,
    details,
    execution_timestamp
FROM workspace.vgsales.vgsales_data_quality_results
QUALIFY ROW_NUMBER() OVER (PARTITION BY check_name ORDER BY execution_timestamp DESC) = 1
ORDER BY severity, check_name;
