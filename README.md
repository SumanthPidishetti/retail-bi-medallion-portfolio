# Retail BI Medallion ELT Pipeline

An end-to-end data engineering and business intelligence portfolio project built on the **UCI Online Retail II** dataset (1.06M+ rows). This pipeline transforms messy raw retail spreadsheets into a clean, audited **Gold Star Schema** stored in **AWS S3** and visualized in **Power BI** for reliable business decision-making.

---

## Architecture Overview

<<<<<<< HEAD
1. **Raw Sources:** Direct HTTPS download of `online_retail_II.xlsx` from the UCI Machine Learning Repository (paired with an optional local `country_region_lookup.csv` mapping).
2. **Python & DuckDB Orchestrator (`src/run_pipeline.py`):** Fetches data into memory, registers DataFrames in DuckDB, and executes modular SQL scripts from `sql/` with idempotent overwrites.
3. **Medallion Storage (AWS S3):** Exports each layer as ZSTD-compressed Parquet (`bronze/`, `quarantine/`, `silver/`, and partitioned `gold/` outputs) and syncs to `s3://<bucket-name>/`.
4. **Gold Star Schema:** Models clean transactions into `fact_sales` (partitioned by `year` and `month`) joined to `dim_date`, `dim_product`, and `dim_region` with primary/foreign key constraints.
5. **BI & Decisions (Power BI):** Feeds `powerbi/online_retail_dashboard.pbix` for KPI tracking (Net Revenue, Total Orders, Units Sold, AOV), seasonality trends, and regional/product insights.
=======
![End-to-End Retail BI Medallion ELT Pipeline Architecture](images/pipeline.png)

### Pipeline Flow (ELT Approach)

1. **Raw Sources:** Automated HTTPS download of the multi-sheet `online_retail_II.xlsx` workbook from the UCI Machine Learning Repository, combined with `country_region_lookup.csv` (mapping 43 countries into UK vs. International).
2. **Python & DuckDB Orchestrator (`src/run_pipeline.py`):** Runs modular SQL scripts (`sql/01` to `sql/04`) locally inside DuckDB with idempotent overwrites:
   * **Bronze (`bronze_sales`):** Loads all raw tabs untouched as text (`VARCHAR`) with `source_sheet` lineage metadata.
   * **Quarantine (`quarantine_sales`):** Isolates cancelled invoices (`C%`), zero/negative prices or quantities, missing invoice IDs, and invalid dates with an explicit `quarantine_reason` label.
   * **Silver (`silver_sales`):** Casts proper data types, computes `line_total = quantity * unit_price`, applies fallback enrichment, and removes exact duplicates using `ROW_NUMBER()`.
   * **Gold (`dim_date`, `dim_product`, `dim_region`, `fact_sales`):** Models the cleaned data into an analytics-ready Star Schema partitioned by `year` and `month`.
3. **Cloud Storage (AWS S3):** `sync_folder_to_s3()` uploads each layer folder (`bronze/`, `quarantine/`, `silver/`, `gold/`) to AWS S3 using `boto3`.
4. **BI & Visualization (Power BI):** `powerbi/online_retail_dashboard.pbix` connects to the Gold Star Schema via 1-to-many single-direction relationships and DAX measures.
5. **Business Value:** Enables inventory planning, regional strategy, revenue monitoring, and full auditability of cancelled or invalid records.
>>>>>>> 1650ff3 (Add README with architecture diagram and project details)

---

## Data Reconciliation

Every single raw row is accounted for across the Medallion layers:

| Layer | Row Count | Share | Description |
| :--- | ---: | ---: | :--- |
| **Bronze (`bronze_sales`)** | **1,067,371** | 100.0% | All raw Excel rows loaded untouched |
| **Quarantine (`quarantine_sales`)** | 22,956 | 2.1% | Cancelled (`C%`) and invalid records isolated for audit |
| **Duplicates Removed** | 33,883 | 3.2% | Exact duplicate rows removed via `ROW_NUMBER()` |
| **Silver & Gold Fact (`fact_sales`)** | **1,010,532** | 94.7% | Clean, verified transactions ready for Power BI |

> **Check:** `1,067,371 Bronze = 22,956 Quarantine + 33,883 Duplicates Removed + 1,010,532 Silver / Gold Fact`

---

## Gold Star Schema

| Table | Type | Primary / Foreign Key | Purpose & Scale |
| :--- | :--- | :--- | :--- |
| **`fact_sales`** | Fact | `date_key`, `product_key`, `region_key` | 1,010,532 rows: `invoice_no`, `quantity`, `unit_price`, `line_total` |
| **`dim_date`** | Dimension | `date_key` | 604 days: `full_date`, `year`, `month`, `month_name`, `day`, `day_of_week` |
| **`dim_product`** | Dimension | `product_key` | 6,663 unique SKUs: `stock_code` and standardized `description` |
| **`dim_region`** | Dimension | `region_key` | 43 countries mapped to UK vs. International |

---

## Power BI Dashboard & Business Decisions

![Power BI Dashboard Preview](images/dashboard_preview.png)

*(Tip: Add a screenshot of your Power BI dashboard at `images/dashboard_preview.png` so visitors can preview the visuals right away.)*

### Core DAX KPIs

* **Net Revenue:** `20.48M` (`SUM(fact_sales[line_total])`)
* **Total Orders:** `42K` (`DISTINCTCOUNT(fact_sales[invoice_no])`)
* **Units Sold:** `11M` (`SUM(fact_sales[quantity])`)
* **Average Order Value (AOV):** `488.24` (`DIVIDE([Net Revenue], [Total Orders])`)

### Decisions Enabled

* **Inventory & Stock Planning:** Spot Q4 holiday demand peaks and fast- vs. slow-moving SKUs ahead of time.
* **Regional Strategy:** Compare UK (~84%+) vs. International performance to target promotions and fulfillment.
* **Revenue & Pricing Health:** Track trusted net revenue, orders, and AOV without cancelled-order bias.
* **Auditability:** Trace unusual dips or spikes directly back to `quarantine_sales`.

---

## AWS S3 Bucket Layout

```text
s3://retail-bi-portfolio-sumanthpidishetti/
├── raw/          (source Excel workbook + country_region_lookup.csv)
├── bronze/       (raw snapshot files)
├── quarantine/   (flagged invalid/cancelled rows + quarantine_reason)
├── silver/       (clean deduplicated transactions)
└── gold/         (dim_date, dim_product, dim_region, fact_sales/year/month/)
```

---

## Repository Structure

```text
retail-bi-medallion-portfolio/
├── images/
│   ├── pipeline_diagram.png
│   └── dashboard_preview.png
├── sql/
│   ├── 01_bronze_ingestion.sql
│   ├── 02_quarantine_validation.sql
│   ├── 03_silver_transformation.sql
│   └── 04_gold_star_schema.sql
├── src/
│   └── run_pipeline.py
├── powerbi/
│   └── online_retail_dashboard.pbix
├── .env.example
├── .gitignore
├── requirements.txt
└── README.md
```

---

## How to Run Locally

### 1. Clone the repository

```bash
git clone [https://github.com/SumanthPidishetti/retail-bi-medallion-portfolio.git](https://github.com/SumanthPidishetti/retail-bi-medallion-portfolio.git)
cd retail-bi-medallion-portfolio
```

### 2. Install dependencies

```bash
pip install -r requirements.txt
```

### 3. Configure AWS credentials

Copy `.env.example` to `.env` and fill in your AWS credentials and S3 bucket name:

```bash
cp .env.example .env
```

*(Real AWS keys in `.env`, local `data/` folders, and `*.duckdb` files are ignored by `.gitignore`.)*

### 4. Run the pipeline

```bash
python src/run_pipeline.py
```

This will:

1. Download the UCI Online Retail II dataset.
2. Build the Bronze, Quarantine, Silver, and Gold Star Schema tables in DuckDB.
3. Sync all layer folders to your AWS S3 bucket.

### 5. Open the Power BI report

Open `powerbi/online_retail_dashboard.pbix` in **Power BI Desktop** to explore the interactive Star Schema model and KPIs.

---

## Author

**Sumanth Pidishetti**

