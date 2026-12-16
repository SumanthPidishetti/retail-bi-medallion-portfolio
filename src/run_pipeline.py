import io
import os
from pathlib import Path
import tempfile
import boto3
import duckdb
import pandas as pd


def load_dotenv_file(env_path: Path) -> None:
    """Loads KEY=VALUE entries from a .env file into os.environ if not already set."""
    if not env_path.exists():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


# ==========================================
# 1. Configuration (Project Paths & AWS S3)
# ==========================================
BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv_file(BASE_DIR / ".env")

RAW_DIR = BASE_DIR / "data" / "raw"
BRONZE_DIR = BASE_DIR / "data" / "bronze"
QUARANTINE_DIR = BASE_DIR / "data" / "quarantine"
SILVER_DIR = BASE_DIR / "data" / "silver"
GOLD_DIR = BASE_DIR / "data" / "gold"
DB_PATH = BASE_DIR / "retail_portfolio.duckdb"

# Enable S3 sync by setting ENABLE_S3_SYNC=true in your environment or .env
ENABLE_S3_SYNC = os.getenv("ENABLE_S3_SYNC", "true").lower() == "true"
S3_BUCKET = os.getenv("S3_BUCKET_NAME", "retail-bi-portfolio-sumanthpidishetti")
S3_RAW_PREFIX = os.getenv("S3_RAW_PREFIX", "raw").strip("/")
S3_LAYERS = ["bronze", "quarantine", "silver", "gold"]


def ensure_directories() -> None:
    for folder in [BRONZE_DIR, QUARANTINE_DIR, SILVER_DIR, GOLD_DIR]:
        folder.mkdir(parents=True, exist_ok=True)


def get_s3_client():
    return boto3.client(
        "s3",
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY"),
        region_name=os.getenv("AWS_DEFAULT_REGION") or os.getenv("AWS_REGION"),
    )


def list_s3_raw_keys(s3_client, bucket: str, prefix: str) -> list[str]:
    paginator = s3_client.get_paginator("list_objects_v2")
    keys: list[str] = []
    full_prefix = f"{prefix}/" if prefix else ""
    for page in paginator.paginate(Bucket=bucket, Prefix=full_prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if not key.endswith("/"):
                keys.append(key)
    return keys


def load_retail_excel_from_s3_to_dataframe() -> pd.DataFrame:
    """
    Loads online_retail_II.xlsx (all sheets combined) from AWS S3 as strings
    so raw values are preserved untouched for the Bronze snapshot.
    """
    s3 = get_s3_client()
    keys = list_s3_raw_keys(s3, S3_BUCKET, S3_RAW_PREFIX)

    preferred_key = f"{S3_RAW_PREFIX}/online_retail_II.xlsx"
    xlsx_key = (
        preferred_key
        if preferred_key in keys
        else next(
            (
                k
                for k in sorted(keys)
                if k.lower().endswith(".xlsx") and "retail" in k.lower()
            ),
            None,
        )
    )
    if not xlsx_key:
        raise FileNotFoundError(
            f"Retail Excel file not found in s3://{S3_BUCKET}/{S3_RAW_PREFIX}/"
        )

    print(f"Reading retail Excel workbook from S3: s3://{S3_BUCKET}/{xlsx_key}")
    body = s3.get_object(Bucket=S3_BUCKET, Key=xlsx_key)["Body"].read()
    sheets_dict = pd.read_excel(io.BytesIO(body), sheet_name=None, dtype=str)

    frames: list[pd.DataFrame] = []
    for sheet_name, df_sheet in sheets_dict.items():
        if df_sheet is not None and not df_sheet.empty:
            df_sheet = df_sheet.copy()
            df_sheet["source_sheet"] = sheet_name
            frames.append(df_sheet)

    if not frames:
        raise ValueError(f"No rows found in s3://{S3_BUCKET}/{xlsx_key}")

    return pd.concat(frames, ignore_index=True)


def download_country_lookup_from_s3() -> Path | None:
    """
    Downloads an optional country/region lookup CSV from S3 into a temp file
    so DuckDB can query it with read_csv_auto. Returns None if not found.
    """
    s3 = get_s3_client()
    keys = list_s3_raw_keys(s3, S3_BUCKET, S3_RAW_PREFIX)

    preferred_key = f"{S3_RAW_PREFIX}/country_region_lookup.csv"
    lookup_key = (
        preferred_key
        if preferred_key in keys
        else next(
            (
                k
                for k in sorted(keys)
                if k.lower().endswith(".csv")
                and ("lookup" in k.lower() or "region" in k.lower())
            ),
            None,
        )
    )
    if not lookup_key:
        return None

    print(f"Downloading country lookup CSV from S3: s3://{S3_BUCKET}/{lookup_key}")
    body = s3.get_object(Bucket=S3_BUCKET, Key=lookup_key)["Body"].read()
    tmp_path = Path(tempfile.gettempdir()) / Path(lookup_key).name
    tmp_path.write_bytes(body)
    return tmp_path


def resolve_column(columns: set[str], candidates: list[str], required: bool = True) -> str | None:
    lower_map = {c.lower().strip(): c for c in columns}
    for cand in candidates:
        key = cand.lower().strip()
        if key in lower_map:
            return lower_map[key]
    if required:
        raise KeyError(f"Could not find any of {candidates} in columns: {sorted(columns)}")
    return None


def quote_ident(col_name: str) -> str:
    escaped = col_name.replace('"', '""')
    return f'"{escaped}"'


def run_medallion_elt(con: duckdb.DuckDBPyConnection) -> None:
    """
    Executes Medallion ELT in DuckDB:
    1. Bronze: Untouched raw snapshot from S3 online_retail_II.xlsx
    2. Quarantine & Silver: Validation split + cleaned/deduped Silver layer
    3. Gold: Star schema (dim_date, dim_product, dim_region, fact_sales) + Parquet exports
    """
    raw_df = load_retail_excel_from_s3_to_dataframe()
    con.register("raw_retail_df", raw_df)

    # --- 1. BRONZE: Untouched raw snapshot ---
    con.execute("""
        CREATE OR REPLACE TABLE bronze_sales AS
        SELECT *
        FROM raw_retail_df;
    """)
    con.unregister("raw_retail_df")

    bronze_parquet = (BRONZE_DIR / "bronze_sales.parquet").as_posix()
    con.execute(f"""
        COPY bronze_sales
        TO '{bronze_parquet}'
        (FORMAT PARQUET, COMPRESSION ZSTD);
    """)

    bronze_cols = {row[0] for row in con.execute("DESCRIBE bronze_sales").fetchall()}

    col_invoice = resolve_column(bronze_cols, ["InvoiceNo", "Invoice", "invoice_no"])
    col_stock = resolve_column(bronze_cols, ["StockCode", "stock_code"])
    col_desc = resolve_column(bronze_cols, ["Description", "description"], required=False)
    col_qty = resolve_column(bronze_cols, ["Quantity", "quantity"])
    col_date = resolve_column(bronze_cols, ["InvoiceDate", "invoice_date"])
    col_price = resolve_column(bronze_cols, ["Price", "UnitPrice", "unit_price", "price"])
    col_cust = resolve_column(bronze_cols, ["Customer ID", "CustomerID", "customer_id"], required=False)
    col_country = resolve_column(bronze_cols, ["Country", "country"])

    q_inv = quote_ident(col_invoice)
    q_stock = quote_ident(col_stock)
    q_desc = quote_ident(col_desc) if col_desc else "NULL"
    q_qty = quote_ident(col_qty)
    q_date = quote_ident(col_date)
    q_price = quote_ident(col_price)
    q_cust = quote_ident(col_cust) if col_cust else "NULL"
    q_country = quote_ident(col_country)

    # --- 2. QUARANTINE: Capture invalid, cancelled, or bad rows with reason ---
    con.execute(f"""
        CREATE OR REPLACE TABLE quarantine_sales AS
        SELECT
            b.*,
            CASE
                WHEN NULLIF(TRIM(CAST(b.{q_inv} AS VARCHAR)), '') IS NULL THEN 'Missing Invoice'
                WHEN UPPER(TRIM(CAST(b.{q_inv} AS VARCHAR))) LIKE 'C%' THEN 'Cancelled invoice'
                WHEN TRY_CAST(b.{q_qty} AS DOUBLE) IS NULL OR TRY_CAST(b.{q_qty} AS DOUBLE) <= 0 THEN 'Invalid or non-positive Quantity'
                WHEN TRY_CAST(b.{q_price} AS DOUBLE) IS NULL OR TRY_CAST(b.{q_price} AS DOUBLE) < 0 THEN 'Invalid or negative Price'
                WHEN TRY_CAST(b.{q_date} AS TIMESTAMP) IS NULL THEN 'Invalid InvoiceDate'
                ELSE 'Other validation failure'
            END AS quarantine_reason
        FROM bronze_sales b
        WHERE NULLIF(TRIM(CAST(b.{q_inv} AS VARCHAR)), '') IS NULL
           OR UPPER(TRIM(CAST(b.{q_inv} AS VARCHAR))) LIKE 'C%'
           OR TRY_CAST(b.{q_qty} AS DOUBLE) IS NULL
           OR TRY_CAST(b.{q_qty} AS DOUBLE) <= 0
           OR TRY_CAST(b.{q_price} AS DOUBLE) IS NULL
           OR TRY_CAST(b.{q_price} AS DOUBLE) < 0
           OR TRY_CAST(b.{q_date} AS TIMESTAMP) IS NULL;
    """)

    quarantine_parquet = (QUARANTINE_DIR / "quarantine_sales.parquet").as_posix()
    con.execute(f"""
        COPY quarantine_sales
        TO '{quarantine_parquet}'
        (FORMAT PARQUET, COMPRESSION ZSTD);
    """)

    # --- 3. SILVER: Clean, type, and deduplicate valid rows ---
    con.execute(f"""
        CREATE OR REPLACE TABLE silver_sales AS
        WITH valid_rows AS (
            SELECT
                TRIM(CAST({q_inv} AS VARCHAR)) AS invoice_no,
                TRIM(CAST({q_stock} AS VARCHAR)) AS stock_code,
                COALESCE(NULLIF(TRIM(CAST({q_desc} AS VARCHAR)), ''), 'Unknown Product') AS description,
                CAST(ROUND(TRY_CAST({q_qty} AS DOUBLE)) AS INTEGER) AS quantity,
                TRY_CAST({q_date} AS TIMESTAMP) AS invoice_timestamp,
                CAST(TRY_CAST({q_price} AS DOUBLE) AS DOUBLE) AS unit_price,
                CAST(TRY_CAST({q_price} AS DOUBLE) * ROUND(TRY_CAST({q_qty} AS DOUBLE)) AS DOUBLE) AS line_total,
                NULLIF(TRIM(CAST({q_cust} AS VARCHAR)), '') AS customer_id,
                COALESCE(NULLIF(TRIM(CAST({q_country} AS VARCHAR)), ''), 'Unspecified') AS country
            FROM bronze_sales
            WHERE NULLIF(TRIM(CAST({q_inv} AS VARCHAR)), '') IS NOT NULL
              AND UPPER(TRIM(CAST({q_inv} AS VARCHAR))) NOT LIKE 'C%'
              AND TRY_CAST({q_qty} AS DOUBLE) IS NOT NULL
              AND TRY_CAST({q_qty} AS DOUBLE) > 0
              AND TRY_CAST({q_price} AS DOUBLE) IS NOT NULL
              AND TRY_CAST({q_price} AS DOUBLE) >= 0
              AND TRY_CAST({q_date} AS TIMESTAMP) IS NOT NULL
        ),
        deduped AS (
            SELECT
                *,
                ROW_NUMBER() OVER (
                    PARTITION BY invoice_no, stock_code, quantity, invoice_timestamp, unit_price, COALESCE(customer_id, '')
                    ORDER BY invoice_timestamp
                ) AS row_num
            FROM valid_rows
        )
        SELECT
            invoice_no,
            stock_code,
            description,
            quantity,
            invoice_timestamp,
            unit_price,
            line_total,
            customer_id,
            country
        FROM deduped
        WHERE row_num = 1;
    """)

    silver_parquet = (SILVER_DIR / "silver_sales.parquet").as_posix()
    con.execute(f"""
        COPY silver_sales
        TO '{silver_parquet}'
        (FORMAT PARQUET, COMPRESSION ZSTD);
    """)

    # --- 4. GOLD STAR SCHEMA (Clean build with consistent surrogate & natural keys) ---
    con.execute("""
        DROP TABLE IF EXISTS fact_sales;
        DROP TABLE IF EXISTS dim_date;
        DROP TABLE IF EXISTS dim_product;
        DROP TABLE IF EXISTS dim_region;
    """)

    con.execute("""
        CREATE TABLE dim_date AS
        SELECT DISTINCT
            CAST(strftime(invoice_timestamp, '%Y%m%d') AS INTEGER) AS date_key,
            CAST(invoice_timestamp AS DATE) AS full_date,
            CAST(EXTRACT(YEAR FROM invoice_timestamp) AS INTEGER) AS year,
            CAST(EXTRACT(MONTH FROM invoice_timestamp) AS INTEGER) AS month,
            strftime(invoice_timestamp, '%B') AS month_name,
            CAST(EXTRACT(DAY FROM invoice_timestamp) AS INTEGER) AS day,
            CAST(EXTRACT(DOW FROM invoice_timestamp) AS INTEGER) AS day_of_week
        FROM silver_sales
        WHERE invoice_timestamp IS NOT NULL;
    """)

    con.execute("""
        CREATE TABLE dim_product AS
        SELECT
            CAST(ROW_NUMBER() OVER (ORDER BY stock_code) AS INTEGER) AS product_key,
            stock_code,
            ANY_VALUE(description) AS description
        FROM silver_sales
        WHERE stock_code IS NOT NULL
        GROUP BY stock_code;
    """)

    lookup_path = download_country_lookup_from_s3()
    if lookup_path:
        lookup_posix = lookup_path.as_posix()
        con.execute(f"""
            CREATE OR REPLACE TABLE stage_country_lookup AS
            SELECT *
            FROM read_csv_auto('{lookup_posix}', header=True);
        """)
        lookup_cols = {row[0] for row in con.execute("DESCRIBE stage_country_lookup").fetchall()}
        l_country = resolve_column(lookup_cols, ["Country", "country"])
        l_region = resolve_column(
            lookup_cols, ["Region", "region", "region_group", "Market", "market"], required=False
        )
        ql_country = quote_ident(l_country)
        ql_region = quote_ident(l_region) if l_region else None

        if ql_region:
            con.execute(f"""
                CREATE TABLE dim_region AS
                WITH distinct_countries AS (
                    SELECT DISTINCT country FROM silver_sales
                ),
                mapped AS (
                    SELECT DISTINCT
                        s.country,
                        COALESCE(
                            NULLIF(TRIM(CAST(l.{ql_region} AS VARCHAR)), ''),
                            CASE
                                WHEN LOWER(TRIM(s.country)) = 'united kingdom' THEN 'United Kingdom'
                                ELSE 'International'
                            END
                        ) AS region_group
                    FROM distinct_countries s
                    LEFT JOIN stage_country_lookup l
                        ON LOWER(TRIM(s.country)) = LOWER(TRIM(CAST(l.{ql_country} AS VARCHAR)))
                )
                SELECT
                    CAST(ROW_NUMBER() OVER (ORDER BY country) AS INTEGER) AS region_key,
                    country,
                    region_group
                FROM mapped;
            """)
        else:
            con.execute("""
                CREATE TABLE dim_region AS
                WITH distinct_countries AS (
                    SELECT DISTINCT country FROM silver_sales
                ),
                mapped AS (
                    SELECT DISTINCT
                        country,
                        CASE
                            WHEN LOWER(TRIM(country)) = 'united kingdom' THEN 'United Kingdom'
                            ELSE 'International'
                        END AS region_group
                    FROM distinct_countries
                )
                SELECT
                    CAST(ROW_NUMBER() OVER (ORDER BY country) AS INTEGER) AS region_key,
                    country,
                    region_group
                FROM mapped;
            """)
    else:
        con.execute("""
            CREATE TABLE dim_region AS
            WITH distinct_countries AS (
                SELECT DISTINCT country FROM silver_sales
            ),
            mapped AS (
                SELECT DISTINCT
                    country,
                    CASE
                        WHEN LOWER(TRIM(country)) = 'united kingdom' THEN 'United Kingdom'
                        ELSE 'International'
                    END AS region_group
                FROM distinct_countries
            )
            SELECT
                CAST(ROW_NUMBER() OVER (ORDER BY country) AS INTEGER) AS region_key,
                country,
                region_group
            FROM mapped;
        """)

    con.execute("""
        CREATE TABLE fact_sales AS
        SELECT
            s.invoice_no,
            CAST(strftime(s.invoice_timestamp, '%Y%m%d') AS INTEGER) AS date_key,
            CAST(EXTRACT(YEAR FROM s.invoice_timestamp) AS INTEGER) AS year,
            CAST(EXTRACT(MONTH FROM s.invoice_timestamp) AS INTEGER) AS month,
            p.product_key,
            r.region_key,
            s.stock_code,
            s.country,
            s.customer_id,
            s.quantity,
            s.unit_price,
            s.line_total
        FROM silver_sales s
        LEFT JOIN dim_product p
            ON s.stock_code = p.stock_code
        LEFT JOIN dim_region r
            ON s.country = r.country;
    """)

    # Export Gold dimensions & partitioned fact_sales as Parquet files
    dim_date_parquet = (GOLD_DIR / "dim_date.parquet").as_posix()
    dim_product_parquet = (GOLD_DIR / "dim_product.parquet").as_posix()
    dim_region_parquet = (GOLD_DIR / "dim_region.parquet").as_posix()
    fact_sales_dir = (GOLD_DIR / "fact_sales").as_posix()

    con.execute(f"""
        COPY dim_date
        TO '{dim_date_parquet}'
        (FORMAT PARQUET, COMPRESSION ZSTD);
    """)
    con.execute(f"""
        COPY dim_product
        TO '{dim_product_parquet}'
        (FORMAT PARQUET, COMPRESSION ZSTD);
    """)
    con.execute(f"""
        COPY dim_region
        TO '{dim_region_parquet}'
        (FORMAT PARQUET, COMPRESSION ZSTD);
    """)
    con.execute(f"""
        COPY fact_sales
        TO '{fact_sales_dir}'
        (FORMAT PARQUET, PARTITION_BY (year, month), OVERWRITE_OR_IGNORE, COMPRESSION ZSTD);
    """)

    bronze_cnt = con.execute("SELECT COUNT(*) FROM bronze_sales").fetchone()[0]
    quar_cnt = con.execute("SELECT COUNT(*) FROM quarantine_sales").fetchone()[0]
    silver_cnt = con.execute("SELECT COUNT(*) FROM silver_sales").fetchone()[0]
    fact_cnt = con.execute("SELECT COUNT(*) FROM fact_sales").fetchone()[0]
    print(
        f"Row counts -> Bronze: {bronze_cnt:,} | Quarantine: {quar_cnt:,} | "
        f"Silver: {silver_cnt:,} | Fact Sales: {fact_cnt:,}"
    )


def sync_parquet_layers_to_s3() -> None:
    """Uploads local Parquet files across bronze, quarantine, silver, and gold to AWS S3."""
    s3 = get_s3_client()
    data_root = BASE_DIR / "data"

    for layer in S3_LAYERS:
        layer_dir = data_root / layer
        if not layer_dir.exists():
            continue

        for file_path in layer_dir.rglob("*.parquet"):
            s3_key = file_path.relative_to(data_root).as_posix()
            print(f"Uploading {file_path} -> s3://{S3_BUCKET}/{s3_key}")
            s3.upload_file(str(file_path), S3_BUCKET, s3_key)

    print(f"AWS S3 Parquet sync complete for bucket '{S3_BUCKET}'.")


def main() -> None:
    ensure_directories()
    con = duckdb.connect(str(DB_PATH))
    try:
        run_medallion_elt(con)
        print("Local DuckDB Medallion ELT & Parquet exports complete.")
    finally:
        con.close()

    if ENABLE_S3_SYNC:
        sync_parquet_layers_to_s3()
    else:
        print("S3 sync skipped (set ENABLE_S3_SYNC=true to upload Parquet files to S3).")


if __name__ == "__main__":
    main()