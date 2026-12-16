# Retail BI Medallion ELT Pipeline (AWS S3, DuckDB & Power BI)

An end-to-end cloud-enabled ELT and business intelligence portfolio project that ingests raw retail data from **AWS S3**, transforms and validates records through a **Medallion architecture (Bronze, Quarantine, Silver, Gold)** using **DuckDB**, exports compressed **ZSTD Parquet** layers back to S3, and feeds a **Star Schema** model in **Power BI**.

---

## Architecture Overview

~~~text
AWS S3 (raw/*.xlsx, raw/*.csv)
        |
        v
Python Ingestion & DuckDB Medallion ELT (src/run_pipeline.py)
  |-- Bronze      : Untouched raw snapshot (1,067,371 rows) -> s3://<bucket>/bronze/
  |-- Quarantine  : Invalid, cancelled ('C%'), & bad rows with reason (22,956 rows) -> s3://<bucket>/quarantine/
  |-- Silver      : Cleaned, typed, & deduplicated valid transactions (1,010,532 rows) -> s3://<bucket>/silver/
  +-- Gold        : Star Schema (dim_date, dim_product, dim_region, fact_sales) -> s3://<bucket>/gold/
        |
        v
Power BI Desktop (Star Schema reporting & interactive analysis)
~~~

---

## Project Structure

~~~text
bi_retail_portfolio/
|-- powerbi/                 # Power BI report (.pbix) connected to Gold Parquet outputs
|-- src/
|   +-- run_pipeline.py      # End-to-end S3 raw loader, DuckDB ELT, and S3 Parquet sync
|-- .env                     # Local secrets & environment variables (gitignored)
|-- .env.example             # Template for required environment variables
|-- .gitignore               # Ignores secrets, local DuckDB DB, and generated data layers
|-- README.md                # Project documentation
+-- requirements.txt         # Python dependencies
~~~

---

## Medallion Data Layers & Gold Star Schema

* **Bronze (`bronze_sales`):** Loads all sheets from the raw retail Excel workbook in S3 (`online_retail_II.xlsx`) as strings with `source_sheet` preserved so raw values remain untouched.
* **Quarantine (`quarantine_sales`):** Captures missing invoices, cancelled invoices (`InvoiceNo` starting with `C`), non-positive/invalid quantities, negative/invalid prices, or invalid timestamps along with a `quarantine_reason` label.
* **Silver (`silver_sales`):** Filters to valid records, normalizes types, computes `line_total`, standardizes missing product descriptions/countries, and deduplicates rows via `ROW_NUMBER()`.
* **Gold Star Schema:**
  * `dim_date` — Calendar attributes (`date_key`, `full_date`, `year`, `month`, `month_name`, `day`, `day_of_week`).
  * `dim_product` — Surrogate `product_key`, `stock_code`, and `description`.
  * `dim_region` — Surrogate `region_key`, `country`, and `region_group` (enriched via optional `country_region_lookup.csv` from S3 with `United Kingdom` / `International` fallback).
  * `fact_sales` — Fact table partitioned in Parquet by `(year, month)` under `gold/fact_sales/`.

---

## Setup & Execution

### 1. Install Dependencies
~~~powershell
pip install -r requirements.txt
~~~

### 2. Configure Environment Variables
Copy `.env.example` to `.env` and fill in your AWS credentials and bucket details (never commit `.env`):

~~~ini
AWS_ACCESS_KEY_ID=your_access_key_here
AWS_SECRET_ACCESS_KEY=your_secret_key_here
AWS_DEFAULT_REGION=eu-central-1
S3_BUCKET_NAME=retail-bi-portfolio-sumanthpidishetti
S3_RAW_PREFIX=raw
ENABLE_S3_SYNC=true
~~~

### 3. Upload Raw Data to S3
Upload your raw source files to your S3 bucket under the `raw/` prefix:
* `s3://<bucket>/raw/online_retail_II.xlsx`
* `s3://<bucket>/raw/country_region_lookup.csv` *(optional)*

### 4. Run the Pipeline
From the project root (`C:\bi_retail_portfolio`):
~~~powershell
py src\run_pipeline.py
~~~

---

## Security & Version Control Notes
* **Secrets:** `.env` is excluded via `.gitignore` and must never be committed. Only placeholder values belong in `.env.example`.
* **Local Artifacts:** Generated `data/` folders and `*.duckdb` files are ignored by Git; S3 serves as the cloud storage layer for raw inputs and processed Parquet layers.
