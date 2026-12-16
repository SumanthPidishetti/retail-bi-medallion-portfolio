import io
import os
import re
from pathlib import Path
from typing import Dict, List, Optional

import boto3
import duckdb
import pandas as pd
import requests

DEFAULT_ONLINE_RETAIL_URL = (
    "https://archive.ics.uci.edu/ml/machine-learning-databases/00502/online_retail_II.xlsx"
)


def load_env_file(env_path: Path = Path(".env")) -> None:
    """Load simple KEY=VALUE pairs from a local .env file if present."""
    if not env_path.exists():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip().strip('"').strip("'")
        os.environ.setdefault(key, val)


def normalize_col_name(col: str) -> str:
    """Normalize column names like 'InvoiceNo' / 'Invoice' or 'UnitPrice' / 'Price'."""
    cleaned = re.sub(r"[^a-zA-Z0-9]+", "_", str(col).strip().lower()).strip("_")
    alias_map = {
        "invoice": "invoice_no",
        "invoiceno": "invoice_no",
        "invoice_number": "invoice_no",
        "stockcode": "stock_code",
        "stock_code": "stock_code",
        "description": "description",
        "quantity": "quantity",
        "invoicedate": "invoice_date",
        "invoice_date": "invoice_date",
        "price": "unit_price",
        "unitprice": "unit_price",
        "unit_price": "unit_price",
        "customer_id": "customer_id",
        "customerid": "customer_id",
        "country": "country",
    }
    return alias_map.get(cleaned, cleaned)


def fetch_retail_bronze_df(
    source_url: Optional[str] = None,
    local_fallback_path: Optional[Path] = None,
) -> pd.DataFrame:
    """Fetch Online Retail II (.xlsx) directly via HTTP into memory or from local fallback."""
    url = (source_url or DEFAULT_ONLINE_RETAIL_URL).strip()
    excel_bytes: Optional[bytes] = None

    if url:
        try:
            resp = requests.get(url, timeout=180)
            resp.raise_for_status()
            excel_bytes = resp.content
        except Exception as exc:
            if local_fallback_path and local_fallback_path.exists():
                print(
                    f"Direct URL fetch failed ({exc}); using local fallback: {local_fallback_path}"
                )
                excel_bytes = local_fallback_path.read_bytes()
            else:
                raise RuntimeError(f"Failed to download dataset from {url}: {exc}") from exc
    elif local_fallback_path and local_fallback_path.exists():
        excel_bytes = local_fallback_path.read_bytes()
    else:
        raise RuntimeError("No valid data URL or local fallback Excel file found.")

    sheets_dict: Dict[str, pd.DataFrame] = pd.read_excel(
        io.BytesIO(excel_bytes),
        sheet_name=None,
        dtype=str,
        engine="openpyxl",
    )

    frames: List[pd.DataFrame] = []
    for sheet_name, df in sheets_dict.items():
        if df is None or df.empty:
            continue
        frame = df.copy()
        frame.columns = [normalize_col_name(c) for c in frame.columns]
        for expected_col in [
            "invoice_no",
            "stock_code",
            "description",
            "quantity",
            "invoice_date",
            "unit_price",
            "customer_id",
            "country",
        ]:
            if expected_col not in frame.columns:
                frame[expected_col] = None

        frame = frame[
            [
                "invoice_no",
                "stock_code",
                "description",
                "quantity",
                "invoice_date",
                "unit_price",
                "customer_id",
                "country",
            ]
        ].astype("string")
        frame["source_sheet"] = str(sheet_name)
        frames.append(frame)

    if not frames:
        raise RuntimeError("Excel file was fetched, but no non-empty sheets were found.")

    return pd.concat(frames, ignore_index=True)


def load_optional_region_lookup(
    data_dir: Path,
    s3_client: Optional[object],
    bucket_name: Optional[str],
    raw_prefix: str,
) -> Optional[pd.DataFrame]:
    """Load optional country_region_lookup.csv from S3 raw prefix or local data directory."""
    local_lookup = data_dir / "country_region_lookup.csv"

    if s3_client is not None and bucket_name:
        s3_key = f"{raw_prefix.strip('/')}/country_region_lookup.csv"
        try:
            obj = s3_client.get_object(Bucket=bucket_name, Key=s3_key)
            return pd.read_csv(obj["Body"])
        except Exception:
            pass

    if local_lookup.exists():
        return pd.read_csv(local_lookup)

    return None


def build_medallion_tables(
    con: duckdb.DuckDBPyConnection,
    bronze_df: pd.DataFrame,
    region_lookup_df: Optional[pd.DataFrame],
) -> Dict[str, int]:
    """Execute Bronze, Quarantine, Silver, and Gold Star Schema SQL transformations."""
    con.register("stage_raw_bronze", bronze_df)

    # 1. BRONZE: Raw ingestion as strings + source_sheet lineage
    con.execute(
        """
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
        """
    )

    parsed_cte = """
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
    """

    # 2. QUARANTINE: Isolate invalid/cancelled records with reason
    con.execute(
        f"""
        CREATE OR REPLACE TABLE quarantine_sales AS
        {parsed_cte}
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
        """
    )

    # 3. SILVER: Clean, type-cast, compute line_total, standardize, and deduplicate
    con.execute(
        f"""
        CREATE OR REPLACE TABLE silver_sales AS
        {parsed_cte},
        valid_rows AS (
            SELECT
                invoice_no_clean AS invoice_no,
                UPPER(stock_code_clean) AS stock_code,
                COALESCE(description_clean, 'Unknown Product') AS description,
                CAST(ROUND(qty_num) AS BIGINT) AS quantity,
                invoice_ts AS invoice_date,
                CAST(price_num AS DOUBLE) AS unit_price,
                CAST(ROUND(qty_num) AS BIGINT) * CAST(price_num AS DOUBLE) AS line_total,
                customer_id_clean AS customer_id,
                COALESCE(country_clean, 'Unspecified') AS country,
                source_sheet,
                ROW_NUMBER() OVER (
                    PARTITION BY
                        invoice_no_clean,
                        UPPER(stock_code_clean),
                        invoice_ts,
                        CAST(ROUND(qty_num) AS BIGINT),
                        CAST(price_num AS DOUBLE),
                        COALESCE(country_clean, 'Unspecified')
                    ORDER BY source_sheet, invoice_ts
                ) AS row_num
            FROM flagged
            WHERE quarantine_reason IS NULL
        )
        SELECT
            invoice_no,
            stock_code,
            description,
            quantity,
            invoice_date,
            unit_price,
            line_total,
            customer_id,
            country,
            source_sheet
        FROM valid_rows
        WHERE row_num = 1;
        """
    )

    # Optional region lookup table for Gold dim_region
    if region_lookup_df is not None and not region_lookup_df.empty:
        lookup_norm = region_lookup_df.copy()
        lookup_norm.columns = [
            re.sub(r"[^a-zA-Z0-9]+", "_", str(c).strip().lower()).strip("_")
            for c in lookup_norm.columns
        ]
        if {"country", "region_group"}.issubset(set(lookup_norm.columns)):
            con.register(
                "stage_region_lookup", lookup_norm[["country", "region_group"]].dropna()
            )
        else:
            con.execute(
                "CREATE OR REPLACE TEMP TABLE stage_region_lookup (country VARCHAR, region_group VARCHAR);"
            )
    else:
        con.execute(
            "CREATE OR REPLACE TEMP TABLE stage_region_lookup (country VARCHAR, region_group VARCHAR);"
        )

    # 4. GOLD STAR SCHEMA: dim_date, dim_product, dim_region, fact_sales
    con.execute(
        """
        CREATE OR REPLACE TABLE dim_date AS
        WITH distinct_dates AS (
            SELECT DISTINCT CAST(invoice_date AS DATE) AS full_date
            FROM silver_sales
        )
        SELECT
            CAST(STRFTIME(full_date, '%Y%m%d') AS INTEGER) AS date_key,
            full_date,
            CAST(EXTRACT(YEAR FROM full_date) AS INTEGER) AS year,
            CAST(EXTRACT(MONTH FROM full_date) AS INTEGER) AS month,
            STRFTIME(full_date, '%B') AS month_name,
            CAST(EXTRACT(DAY FROM full_date) AS INTEGER) AS day,
            STRFTIME(full_date, '%A') AS day_of_week
        FROM distinct_dates
        ORDER BY full_date;
        """
    )

    con.execute(
        """
        CREATE OR REPLACE TABLE dim_product AS
        WITH distinct_products AS (
            SELECT DISTINCT
                stock_code,
                description
            FROM silver_sales
        )
        SELECT
            CAST(ROW_NUMBER() OVER (ORDER BY stock_code, description) AS INTEGER) AS product_key,
            stock_code,
            description
        FROM distinct_products;
        """
    )

    con.execute(
        """
        CREATE OR REPLACE TABLE dim_region AS
        WITH distinct_countries AS (
            SELECT DISTINCT country
            FROM silver_sales
        ),
        enriched AS (
            SELECT
                c.country,
                COALESCE(
                    NULLIF(TRIM(l.region_group), ''),
                    CASE
                        WHEN LOWER(TRIM(c.country)) = 'united kingdom' THEN 'United Kingdom'
                        ELSE 'International'
                    END
                ) AS region_group
            FROM distinct_countries c
            LEFT JOIN stage_region_lookup l
                ON LOWER(TRIM(c.country)) = LOWER(TRIM(l.country))
        )
        SELECT
            CAST(ROW_NUMBER() OVER (ORDER BY country, region_group) AS INTEGER) AS region_key,
            country,
            region_group
        FROM enriched;
        """
    )

    con.execute(
        """
        CREATE OR REPLACE TABLE fact_sales AS
        SELECT
            CAST(STRFTIME(CAST(s.invoice_date AS DATE), '%Y%m%d') AS INTEGER) AS date_key,
            p.product_key,
            r.region_key,
            s.invoice_no,
            s.quantity,
            s.unit_price,
            s.line_total,
            CAST(EXTRACT(YEAR FROM s.invoice_date) AS INTEGER) AS year,
            CAST(EXTRACT(MONTH FROM s.invoice_date) AS INTEGER) AS month
        FROM silver_sales s
        INNER JOIN dim_product p
            ON s.stock_code = p.stock_code
           AND s.description = p.description
        INNER JOIN dim_region r
            ON s.country = r.country;
        """
    )

    counts: Dict[str, int] = {}
    for tbl in [
        "bronze_sales",
        "quarantine_sales",
        "silver_sales",
        "dim_date",
        "dim_product",
        "dim_region",
        "fact_sales",
    ]:
        counts[tbl] = int(con.execute(f"SELECT COUNT(*) FROM {tbl};").fetchone()[0])

    return counts


def export_parquet_artifacts(con: duckdb.DuckDBPyConnection, data_dir: Path) -> None:
    """Export Bronze, Quarantine, Silver, and Gold Star Schema as ZSTD Parquet."""
    bronze_dir = data_dir / "bronze"
    quarantine_dir = data_dir / "quarantine"
    silver_dir = data_dir / "silver"
    gold_dir = data_dir / "gold"

    for d in [bronze_dir, quarantine_dir, silver_dir, gold_dir]:
        d.mkdir(parents=True, exist_ok=True)

    con.execute(
        f"COPY bronze_sales TO '{(bronze_dir / 'bronze_sales.parquet').as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD);"
    )
    con.execute(
        f"COPY quarantine_sales TO '{(quarantine_dir / 'quarantine_sales.parquet').as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD);"
    )
    con.execute(
        f"COPY silver_sales TO '{(silver_dir / 'silver_sales.parquet').as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD);"
    )

    for dim_tbl in ["dim_date", "dim_product", "dim_region"]:
        con.execute(
            f"COPY {dim_tbl} TO '{(gold_dir / f'{dim_tbl}.parquet').as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD);"
        )

    fact_out_dir = gold_dir / "fact_sales"
    con.execute(
        f"""
        COPY fact_sales TO '{fact_out_dir.as_posix()}'
        (FORMAT PARQUET, COMPRESSION ZSTD, PARTITION_BY (year, month), OVERWRITE_OR_IGNORE);
        """
    )


def sync_folder_to_s3(
    s3_client: object,
    local_dir: Path,
    bucket_name: str,
    s3_prefix: str,
) -> None:
    """Upload all files under local_dir to s3://<bucket>/<s3_prefix>/."""
    prefix = s3_prefix.strip("/")
    for file_path in local_dir.rglob("*"):
        if file_path.is_file():
            rel_key = file_path.relative_to(local_dir).as_posix()
            s3_key = f"{prefix}/{rel_key}" if prefix else rel_key
            s3_client.upload_file(str(file_path), bucket_name, s3_key)


def main() -> None:
    load_env_file(Path(".env"))

    project_root = Path(__file__).resolve().parent.parent
    data_dir = project_root / "data"
    db_path = project_root / os.getenv("DUCKDB_PATH", "retail_bi.duckdb")

    data_url = os.getenv("ONLINE_RETAIL_URL", DEFAULT_ONLINE_RETAIL_URL).strip()
    local_xlsx = data_dir / "raw" / "online_retail_II.xlsx"

    enable_s3_sync = os.getenv("ENABLE_S3_SYNC", "false").strip().lower() in {"1", "true", "yes"}
    bucket_name = os.getenv("S3_BUCKET_NAME", "").strip()
    aws_region = os.getenv("AWS_DEFAULT_REGION", os.getenv("AWS_REGION", "eu-central-1")).strip()
    raw_prefix = os.getenv("S3_RAW_PREFIX", "raw").strip("/")

    s3_client = None
    if enable_s3_sync or bucket_name:
        s3_client = boto3.client("s3", region_name=aws_region or None)

    print(f"Fetching raw Online Retail II workbook from {data_url}...")
    bronze_df = fetch_retail_bronze_df(
        source_url=data_url,
        local_fallback_path=local_xlsx,
    )

    region_lookup_df = load_optional_region_lookup(
        data_dir=data_dir,
        s3_client=s3_client,
        bucket_name=bucket_name if bucket_name else None,
        raw_prefix=raw_prefix,
    )

    con = duckdb.connect(str(db_path))
    try:
        counts = build_medallion_tables(con, bronze_df, region_lookup_df)
        export_parquet_artifacts(con, data_dir)

        print("Medallion & Gold Star Schema Row Counts:")
        for table_name, row_count in counts.items():
            print(f"  - {table_name}: {row_count:,}")

        if enable_s3_sync:
            if not bucket_name:
                raise ValueError("ENABLE_S3_SYNC is true, but S3_BUCKET_NAME is not set.")
            print(f"Syncing Medallion Parquet outputs to s3://{bucket_name}/...")
            sync_folder_to_s3(
                s3_client, data_dir / "bronze", bucket_name, os.getenv("S3_BRONZE_PREFIX", "bronze")
            )
            sync_folder_to_s3(
                s3_client,
                data_dir / "quarantine",
                bucket_name,
                os.getenv("S3_QUARANTINE_PREFIX", "quarantine"),
            )
            sync_folder_to_s3(
                s3_client, data_dir / "silver", bucket_name, os.getenv("S3_SILVER_PREFIX", "silver")
            )
            sync_folder_to_s3(
                s3_client, data_dir / "gold", bucket_name, os.getenv("S3_GOLD_PREFIX", "gold")
            )
            print("S3 sync completed.")
        else:
            print("S3 sync skipped (set ENABLE_S3_SYNC=true in .env to upload Parquet files to S3).")
    finally:
        con.close()


if __name__ == "__main__":
    main()