# Retail BI Medallion ELT Pipeline (AWS S3, DuckDB & Power BI)

An end-to-end cloud data engineering and Business Intelligence project that transforms raw, messy e-commerce transactions from the **UCI Online Retail II** dataset into trustworthy, auditable analytics.

Python orchestrates ingestion and modular SQL scripts executed in **DuckDB** across **Bronze**, **Quarantine**, **Silver**, and a **Gold Star Schema**, exporting **ZSTD-compressed Parquet** artifacts to **AWS S3** to power an interactive **Power BI** dashboard.

---

## Architecture Overview

![End-to-End Retail BI Medallion ELT Pipeline Architecture](project_pipeline.png)

*(Update the image filename above if your diagram is saved under a different path in the repo.)*

1. **Raw Sources:** Direct HTTPS download of `online_retail_II.xlsx` from the UCI Machine Learning Repository (paired with an optional local `country_region_lookup.csv` mapping).
2. **Python & DuckDB Orchestrator (`src/run_pipeline.py`):** Fetches data into memory, registers DataFrames in DuckDB, and executes modular SQL scripts from `sql/` with idempotent overwrites.
3. **Medallion Storage (AWS S3):** Exports each layer as ZSTD-compressed Parquet (`bronze/`, `quarantine/`, `silver/`, and partitioned `gold/` outputs) and syncs to `s3://<bucket-name>/`.
4. **Gold Star Schema:** Models clean transactions into `fact_sales` (partitioned by `year` and `month`) joined to `dim_date`, `dim_product`, and `dim_region` with primary/foreign key constraints.
5. **BI & Decisions (Power BI):** Feeds `powerbi/online_retail_dashboard.pbix` for KPI tracking (Net Revenue, Total Orders, Units Sold, AOV), seasonality trends, and regional/product insights.

---

## Project Structure

```text
retail-bi-medallion-portfolio/
├── sql/
│   ├── 01_bronze_ingestion.sql      # Raw ingestion as VARCHAR with source_sheet lineage
│   ├── 02_quarantine_validation.sql # Isolates invalid/cancelled rows with quarantine_reason
│   ├── 03_silver_transformation.sql # Type casting, line_total, standardization & deduplication
│   ├── 04_gold_star_schema.sql      # Star Schema tables (PK/FK constraints)
│   └── 05_validation_queries.sql    # Reconciliation & data quality checks for DBeaver
├── src/
│   └── run_pipeline.py              # End-to-end ELT orchestrator
├── powerbi/
│   └── online_retail_dashboard.pbix # Power BI report (Star Schema & DAX measures)
├── data/                            # Local Medallion Parquet outputs (gitignored)
├── .env.example                     # Environment variable template
├── requirements.txt                 # Python dependencies
└── README.md
