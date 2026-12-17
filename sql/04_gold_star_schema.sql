-- 04_gold_star_schema.sql
-- Purpose: Build Gold Star Schema (dim_date, dim_product, dim_region, fact_sales) with PK/FK constraints.

DROP TABLE IF EXISTS fact_sales;
DROP TABLE IF EXISTS dim_date;
DROP TABLE IF EXISTS dim_product;
DROP TABLE IF EXISTS dim_region;

-- 1. dim_date with PRIMARY KEY (deduplicated per calendar day)
CREATE TABLE dim_date (
    date_key INT PRIMARY KEY,
    full_date DATE,
    year INT,
    month INT,
    month_name VARCHAR,
    weekday VARCHAR,
    is_weekend BOOLEAN
);

INSERT INTO dim_date
WITH distinct_days AS (
    SELECT DISTINCT
        CAST(invoice_date AS DATE) AS full_date
    FROM silver_sales
    WHERE invoice_date IS NOT NULL
)
SELECT
    CAST(STRFTIME(full_date, '%Y%m%d') AS INT) AS date_key,
    full_date,
    CAST(EXTRACT(YEAR FROM full_date) AS INT) AS year,
    CAST(EXTRACT(MONTH FROM full_date) AS INT) AS month,
    STRFTIME(full_date, '%B') AS month_name,
    STRFTIME(full_date, '%A') AS weekday,
    CASE
        WHEN EXTRACT(ISODOW FROM full_date) IN (6, 7) THEN TRUE
        ELSE FALSE
    END AS is_weekend
FROM distinct_days
ORDER BY full_date;

-- 2. dim_product with PRIMARY KEY
CREATE TABLE dim_product (
    product_key BIGINT PRIMARY KEY,
    stock_code VARCHAR,
    description VARCHAR
);

INSERT INTO dim_product
WITH distinct_products AS (
    SELECT
        stock_code,
        COALESCE(MAX(NULLIF(TRIM(description), '')), 'Unknown Product') AS description
    FROM silver_sales
    WHERE stock_code IS NOT NULL
    GROUP BY stock_code
)
SELECT
    ROW_NUMBER() OVER (ORDER BY stock_code, description) AS product_key,
    stock_code,
    description
FROM distinct_products;

-- 3. dim_region with PRIMARY KEY
CREATE TABLE dim_region (
    region_key BIGINT PRIMARY KEY,
    country VARCHAR,
    region_group VARCHAR
);

INSERT INTO dim_region
WITH distinct_countries AS (
    SELECT DISTINCT
        COALESCE(NULLIF(TRIM(country), ''), 'Unspecified') AS country
    FROM silver_sales
)
SELECT
    ROW_NUMBER() OVER (ORDER BY country) AS region_key,
    country,
    CASE
        WHEN LOWER(country) = 'united kingdom' THEN 'United Kingdom'
        ELSE 'International'
    END AS region_group
FROM distinct_countries
ORDER BY country;

-- 4. fact_sales with PRIMARY KEY and FOREIGN KEY constraints
CREATE TABLE fact_sales (
    sales_line_key BIGINT PRIMARY KEY,
    date_key INT REFERENCES dim_date(date_key),
    product_key BIGINT REFERENCES dim_product(product_key),
    region_key BIGINT REFERENCES dim_region(region_key),
    invoice_no VARCHAR,
    customer_id VARCHAR,
    year INT,
    month INT,
    quantity BIGINT,
    unit_price DOUBLE,
    line_total DOUBLE
);

INSERT INTO fact_sales
SELECT
    ROW_NUMBER() OVER (
        ORDER BY s.invoice_date, s.invoice_no, s.stock_code
    ) AS sales_line_key,
    CAST(STRFTIME(CAST(s.invoice_date AS DATE), '%Y%m%d') AS INT) AS date_key,
    p.product_key,
    r.region_key,
    s.invoice_no,
    s.customer_id,
    CAST(EXTRACT(YEAR FROM CAST(s.invoice_date AS DATE)) AS INT) AS year,
    CAST(EXTRACT(MONTH FROM CAST(s.invoice_date AS DATE)) AS INT) AS month,
    CAST(s.quantity AS BIGINT) AS quantity,
    CAST(s.unit_price AS DOUBLE) AS unit_price,
    CAST(s.line_total AS DOUBLE) AS line_total
FROM silver_sales s
INNER JOIN dim_product p
    ON s.stock_code = p.stock_code
INNER JOIN dim_region r
    ON COALESCE(NULLIF(TRIM(s.country), ''), 'Unspecified') = r.country;
