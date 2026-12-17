-- 05_validation_queries.sql
-- Purpose: Data quality, reconciliation, and Star Schema validation checks for DBeaver.

-- 1. Check all tables in DuckDB
SHOW TABLES;

-- 2. Quarantine breakdown by reason
SELECT
    quarantine_reason,
    COUNT(*) AS quarantined_rows
FROM quarantine_sales
GROUP BY quarantine_reason
ORDER BY quarantined_rows DESC;

-- 3. Medallion & Gold row-count reconciliation
SELECT 'bronze_sales' AS table_name, COUNT(*) AS row_count FROM bronze_sales
UNION ALL
SELECT 'quarantine_sales', COUNT(*) FROM quarantine_sales
UNION ALL
SELECT 'silver_sales', COUNT(*) FROM silver_sales
UNION ALL
SELECT 'dim_date', COUNT(*) FROM dim_date
UNION ALL
SELECT 'dim_product', COUNT(*) FROM dim_product
UNION ALL
SELECT 'dim_region', COUNT(*) FROM dim_region
UNION ALL
SELECT 'fact_sales', COUNT(*) FROM fact_sales;

-- 4. Gold fact_sales headline totals
SELECT
    COUNT(*) AS fact_rows,
    COUNT(DISTINCT invoice_no) AS distinct_orders,
    SUM(quantity) AS total_units,
    ROUND(SUM(line_total), 2) AS total_revenue
FROM fact_sales;

-- 5. Star Schema join check by region_group and year
SELECT
    r.region_group,
    d.year,
    COUNT(*) AS line_items,
    COUNT(DISTINCT f.invoice_no) AS distinct_orders,
    SUM(f.quantity) AS total_units,
    ROUND(SUM(f.line_total), 2) AS net_revenue
FROM fact_sales f
JOIN dim_region r ON f.region_key = r.region_key
JOIN dim_date d ON f.date_key = d.date_key
GROUP BY r.region_group, d.year
ORDER BY r.region_group, d.year;
