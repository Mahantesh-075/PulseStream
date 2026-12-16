import logging
import os
import re
import time
from typing import Any, Dict, List, Tuple

import boto3
import duckdb
from botocore.client import Config

logger = logging.getLogger("pulsestream.api.lakehouse")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ROOT_USER = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_ROOT_PASSWORD = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin_secret")
LAKEHOUSE_BUCKET = os.getenv("LAKEHOUSE_BUCKET", "pulsestream-lakehouse")
LAKEHOUSE_PREFIX = os.getenv("LAKEHOUSE_PREFIX", "lakehouse/orders_historical").strip("/")

FORBIDDEN_SQL_PATTERN = re.compile(
    r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|CREATE|REPLACE|TRUNCATE|ATTACH|DETACH|COPY|EXPORT|IMPORT|PRAGMA|SET|CALL)\b",
    re.IGNORECASE,
)

PRESET_QUERIES: Dict[str, str] = {
    "category_summary": """
SELECT
    category,
    channel,
    COUNT(*) AS total_events,
    SUM(CASE WHEN event_type = 'ORDER_CREATED' AND payment_status = 'SUCCESS' THEN gross_amount ELSE 0 END) AS total_gmv,
    ROUND(AVG(unit_price), 2) AS avg_unit_price,
    SUM(CASE WHEN event_type = 'ORDER_CREATED' THEN quantity ELSE 0 END) AS units_sold
FROM orders_historical
GROUP BY category, channel
ORDER BY total_gmv DESC
LIMIT 25
""".strip(),
    "regional_performance": """
SELECT
    region,
    date,
    COUNT(*) AS events,
    SUM(CASE WHEN event_type = 'ORDER_CREATED' AND payment_status = 'SUCCESS' THEN gross_amount ELSE 0 END) AS revenue,
    SUM(CASE WHEN payment_status = 'FAILED' THEN 1 ELSE 0 END) AS failed_payments
FROM orders_historical
GROUP BY region, date
ORDER BY date DESC, revenue DESC
LIMIT 50
""".strip(),
    "top_skus_historical": """
SELECT
    sku_id,
    sku_name,
    category,
    COUNT(*) AS order_events,
    SUM(quantity) AS total_units,
    ROUND(SUM(gross_amount), 2) AS total_revenue,
    MIN(stock_level) AS min_observed_stock
FROM orders_historical
WHERE event_type = 'ORDER_CREATED' AND payment_status = 'SUCCESS'
GROUP BY sku_id, sku_name, category
ORDER BY total_revenue DESC
LIMIT 15
""".strip(),
}


def _s3_client() -> Any:
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ROOT_USER,
        aws_secret_access_key=MINIO_ROOT_PASSWORD,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def list_parquet_objects() -> List[Dict[str, Any]]:
    s3 = _s3_client()
    objects: List[Dict[str, Any]] = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=LAKEHOUSE_BUCKET, Prefix=f"{LAKEHOUSE_PREFIX}/"):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".parquet"):
                objects.append({
                    "key": obj["Key"],
                    "size_bytes": obj["Size"],
                    "last_modified": obj["LastModified"].isoformat(),
                })
    return objects


def _configure_duckdb_connection() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    con.execute("LOAD httpfs;")
    endpoint_host = MINIO_ENDPOINT.replace("http://", "").replace("https://", "")
    use_ssl = "true" if MINIO_ENDPOINT.startswith("https://") else "false"
    con.execute(f"SET s3_endpoint='{endpoint_host}';")
    con.execute(f"SET s3_access_key_id='{MINIO_ROOT_USER}';")
    con.execute(f"SET s3_secret_access_key='{MINIO_ROOT_PASSWORD}';")
    con.execute(f"SET s3_use_ssl={use_ssl};")
    con.execute("SET s3_url_style='path';")
    con.execute("SET s3_region='us-east-1';")
    return con


def check_duckdb_health() -> Tuple[bool, str]:
    try:
        con = _configure_duckdb_connection()
        con.execute("SELECT 1").fetchone()
        con.close()
        return True, "ok"
    except Exception as exc:
        return False, str(exc)


def execute_lakehouse_query(sql: str | None = None, preset: str | None = None) -> Dict[str, Any]:
    chosen_sql = (sql or "").strip()
    if not chosen_sql:
        chosen_sql = PRESET_QUERIES.get(preset or "category_summary", PRESET_QUERIES["category_summary"])

    cleaned = chosen_sql.rstrip("; \n\t")
    if not cleaned.upper().startswith(("SELECT", "WITH", "DESCRIBE", "SHOW")):
        raise ValueError("Only read-only SELECT / WITH / DESCRIBE / SHOW queries are permitted.")
    if FORBIDDEN_SQL_PATTERN.search(cleaned):
        raise ValueError("Query contains forbidden write or configuration keywords.")

    parquet_files = list_parquet_objects()
    if not parquet_files:
        return {
            "columns": [],
            "rows": [],
            "row_count": 0,
            "execution_ms": 0.0,
            "parquet_files_count": 0,
            "sql": cleaned,
            "message": "No Parquet files have been flushed to the Lakehouse bucket yet (flushes occur every 60s or 1000 events).",
        }

    s3_glob = f"s3://{LAKEHOUSE_BUCKET}/{LAKEHOUSE_PREFIX}/**/*.parquet"
    start = time.perf_counter()
    con = _configure_duckdb_connection()
    try:
        con.execute(
            f"CREATE OR REPLACE VIEW orders_historical AS "
            f"SELECT * FROM read_parquet('{s3_glob}', hive_partitioning=true, union_by_name=true);"
        )
        rel = con.execute(cleaned)
        columns = [desc[0] for desc in rel.description] if rel.description else []
        raw_rows = rel.fetchmany(500)
        rows: List[Dict[str, Any]] = []
        for r in raw_rows:
            row_dict: Dict[str, Any] = {}
            for idx, col in enumerate(columns):
                val = r[idx]
                if hasattr(val, "isoformat"):
                    val = val.isoformat()
                row_dict[col] = val
            rows.append(row_dict)
    finally:
        con.close()

    elapsed_ms = round((time.perf_counter() - start) * 1000.0, 2)
    return {
        "columns": columns,
        "rows": rows,
        "row_count": len(rows),
        "execution_ms": elapsed_ms,
        "parquet_files_count": len(parquet_files),
        "sql": cleaned,
        "message": None,
    }

