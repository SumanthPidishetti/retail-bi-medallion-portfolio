-- 02_quarantine_validation.sql
-- Purpose: Isolate invalid or cancelled records from bronze_sales with an explicit quarantine_reason.

CREATE OR REPLACE TABLE quarantine_sales AS
WITH typed_attempt AS (
    SELECT
        NULLIF(TRIM(invoice_no), '') AS invoice_no_clean,
        NULLIF(TRIM(stock_code), '') AS stock_code_clean,
        NULLIF(TRIM(description), '') AS description_clean,
        TRY_CAST(NULLIF(TRIM(quantity), '') AS DOUBLE) AS qty_num,
        TRY_CAST(NULLIF(TRIM(unit_price), '') AS DOUBLE) AS price_num,
        COALESCE(
            TRY_CAST(invoice_date AS TIMESTAMP),
            TRY_STRPTIME(TRIM(invoice_date), '%Y-%m-%d %H:%M:%S'),
            TRY_STRPTIME(TRIM(invoice_date), '%Y-%m-%d %H:%M'),
            TRY_STRPTIME(TRIM(invoice_date), '%d/%m/%Y %H:%M'),
            TRY_STRPTIME(TRIM(invoice_date), '%m/%d/%Y %H:%M'),
            TRY_STRPTIME(TRIM(invoice_date), '%d-%m-%Y %H:%M')
        ) AS invoice_ts,
        NULLIF(TRIM(customer_id), '') AS customer_id_clean,
        NULLIF(TRIM(country), '') AS country_clean,
        source_sheet
    FROM bronze_sales
),
flagged AS (
    SELECT
        *,
        CASE
            WHEN invoice_no_clean IS NULL THEN 'missing_invoice_no'
            WHEN UPPER(invoice_no_clean) LIKE 'C%' THEN 'cancelled_invoice'
            WHEN stock_code_clean IS NULL THEN 'missing_stock_code'
            WHEN qty_num IS NULL OR qty_num <= 0 THEN 'invalid_or_non_positive_quantity'
            WHEN price_num IS NULL OR price_num < 0 THEN 'invalid_or_negative_unit_price'
            WHEN invoice_ts IS NULL THEN 'invalid_invoice_date'
            ELSE NULL
        END AS quarantine_reason
    FROM typed_attempt
)
SELECT
    invoice_no_clean AS invoice_no,
    stock_code_clean AS stock_code,
    description_clean AS description,
    qty_num AS quantity,
    invoice_ts AS invoice_date,
    price_num AS unit_price,
    customer_id_clean AS customer_id,
    country_clean AS country,
    source_sheet,
    quarantine_reason
FROM flagged
WHERE quarantine_reason IS NOT NULL;
