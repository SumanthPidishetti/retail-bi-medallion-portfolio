-- 01_bronze_ingestion.sql
-- Purpose: Load raw Online Retail II data as strings (VARCHAR) with source_sheet lineage.
-- Note: In src/run_pipeline.py, `stage_raw_bronze` is registered from the fetched Excel DataFrame.

CREATE OR REPLACE TABLE bronze_sales AS
SELECT
    CAST(invoice_no AS VARCHAR) AS invoice_no,
    CAST(stock_code AS VARCHAR) AS stock_code,
    CAST(description AS VARCHAR) AS description,
    CAST(quantity AS VARCHAR) AS quantity,
    CAST(invoice_date AS VARCHAR) AS invoice_date,
    CAST(unit_price AS VARCHAR) AS unit_price,
    CAST(customer_id AS VARCHAR) AS customer_id,
    CAST(country AS VARCHAR) AS country,
    CAST(source_sheet AS VARCHAR) AS source_sheet
FROM stage_raw_bronze;
