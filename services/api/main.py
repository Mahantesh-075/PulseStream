import asyncio
import json
import logging
import os
import time
from collections import defaultdict, deque
from contextlib import asynccontextmanager
from typing import Any, Dict, List, Optional

import clickhouse_connect
import httpx
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient
from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel

from duckdb_lakehouse import (
    PRESET_QUERIES,
    check_duckdb_health,
    execute_lakehouse_query,
    list_parquet_objects,
)

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format='{"ts":"%(asctime)s","level":"%(levelname)s","service":"api","msg":"%(message)s"}',
)
logger = logging.getLogger("pulsestream.api")

REDPANDA_BROKERS = os.getenv("REDPANDA_BROKERS", "redpanda:9092")
TOPIC_EVENTS = os.getenv("REDPANDA_TOPIC_EVENTS", "retail-events")
TOPIC_DLQ = os.getenv("REDPANDA_TOPIC_DLQ", "dlq-events")
TOPIC_ALERTS = os.getenv("REDPANDA_TOPIC_ALERTS", "alerts.stockout")
CONSUMER_GROUP = os.getenv("REDPANDA_CONSUMER_GROUP", "pulsestream-processor-v1")

CLICKHOUSE_HOST = os.getenv("CLICKHOUSE_HOST", "clickhouse")
CLICKHOUSE_PORT = int(os.getenv("CLICKHOUSE_PORT", "8123"))
CLICKHOUSE_DB = os.getenv("CLICKHOUSE_DB", "pulsestream")
CLICKHOUSE_USER = os.getenv("CLICKHOUSE_USER", "pulsestream")
CLICKHOUSE_PASSWORD = os.getenv("CLICKHOUSE_PASSWORD", "pulsestream_secret")

PRODUCER_CONTROL_URL = os.getenv("PRODUCER_CONTROL_URL", "http://producer:8001")
PROCESSOR_HEALTH_URL = os.getenv("PROCESSOR_HEALTH_URL", "http://processor:8002")
RATE_LIMIT_PER_MIN = int(os.getenv("API_RATE_LIMIT_PER_MIN", "600"))
CORS_ORIGINS = [o.strip() for o in os.getenv("CORS_ORIGINS", "*").split(",") if o.strip()]

STARTED_AT = time.monotonic()

WINDOW_MINUTES_MAP = {
    "5m": 5,
    "15m": 15,
    "1h": 60,
}

_rate_buckets: Dict[str, deque] = defaultdict(deque)


def get_ch_client() -> Any:
    return clickhouse_connect.get_client(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        username=CLICKHOUSE_USER,
        password=CLICKHOUSE_PASSWORD,
        database=CLICKHOUSE_DB,
        connect_timeout=5,
        send_receive_timeout=15,
    )


@asynccontextmanager
async def lifespan(_app: FastAPI):
    logger.info("PulseStream API starting up")
    yield
    logger.info("PulseStream API shutting down")


app = FastAPI(
    title="PulseStream Real-Time Analytics & Lakehouse API",
    version="1.0.0",
    description="Sub-second ClickHouse OLAP metrics, Stockout Alerting, and DuckDB Lakehouse SQL API",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ORIGINS if CORS_ORIGINS else ["*"],
    allow_credentials=True,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["*"],
)


@app.middleware("http")
async def rate_limit_middleware(request: Request, call_next: Any) -> Any:
    if request.url.path == "/health":
        return await call_next(request)
    client_ip = request.client.host if request.client else "unknown"
    now = time.monotonic()
    bucket = _rate_buckets[client_ip]
    while bucket and bucket[0] < now - 60.0:
        bucket.popleft()
    if len(bucket) >= RATE_LIMIT_PER_MIN:
        return JSONResponse(status_code=429, content={"detail": "Rate limit exceeded"})
    bucket.append(now)
    return await call_next(request)


class LakehouseQueryRequest(BaseModel):
    sql: Optional[str] = None
    preset: Optional[str] = "category_summary"


class BurstToggleRequest(BaseModel):
    burst: Optional[bool] = None
    eps: Optional[int] = None


def _check_clickhouse() -> Dict[str, Any]:
    start = time.perf_counter()
    try:
        client = get_ch_client()
        client.command("SELECT 1")
        latency_ms = round((time.perf_counter() - start) * 1000.0, 2)
        return {"status": "ok", "latency_ms": latency_ms}
    except Exception as exc:
        return {"status": "error", "error": str(exc)}


def _check_redpanda() -> Dict[str, Any]:
    start = time.perf_counter()
    try:
        admin = AdminClient({"bootstrap.servers": REDPANDA_BROKERS})
        meta = admin.list_topics(timeout=2.0)
        latency_ms = round((time.perf_counter() - start) * 1000.0, 2)
        return {"status": "ok", "topics_count": len(meta.topics), "latency_ms": latency_ms}
    except Exception as exc:
        return {"status": "error", "error": str(exc)}


@app.get("/health")
def health_check() -> JSONResponse:
    ch = _check_clickhouse()
    rp = _check_redpanda()
    duck_ok, duck_msg = check_duckdb_health()
    duck = {"status": "ok" if duck_ok else "error", "detail": duck_msg}

    all_ok = ch["status"] == "ok" and rp["status"] == "ok" and duck["status"] == "ok"
    payload = {
        "status": "healthy" if all_ok else "degraded",
        "uptime_seconds": round(time.monotonic() - STARTED_AT, 1),
        "services": {
            "clickhouse": ch,
            "redpanda": rp,
            "duckdb": duck,
        },
    }
    return JSONResponse(status_code=200 if all_ok else 503, content=payload)


def _fetch_live_metrics(window: str = "5m", region: Optional[str] = None) -> Dict[str, Any]:
    minutes = WINDOW_MINUTES_MAP.get(window, 5)
    t_start = time.perf_counter()
    client = get_ch_client()

    region_filter = ""
    params: Dict[str, Any] = {"minutes": minutes}
    if region and region != "ALL":
        region_filter = "AND region = %(region)s"
        params["region"] = region

    # 1. Summary KPIs from 1-minute rollup table + exact recent latency from hot table
    summary_res = client.query(
        f"""
        SELECT
            coalesce(sum(gmv), 0) AS gmv,
            coalesce(sum(order_count), 0) AS order_count,
            coalesce(sum(failed_count), 0) AS failed_count,
            coalesce(sum(cart_abandoned_count), 0) AS cart_abandoned_count,
            coalesce(sum(units_sold), 0) AS units_sold,
            coalesce(sum(total_events), 0) AS total_events
        FROM agg_revenue_1m
        WHERE minute_bucket >= now('UTC') - INTERVAL %(minutes)s MINUTE
        {region_filter}
        """,
        parameters=params,
    )
    s_row = summary_res.first_row if summary_res.row_count else (0.0, 0, 0, 0, 0, 0)
    gmv, order_count, failed_count, cart_abandoned_count, units_sold, total_events = s_row

    # 2. Recent throughput (last 30s) + P95 end-to-end latency
    throughput_res = client.query(
        f"""
        SELECT
            count() / 30.0 AS events_per_sec,
            countIf(event_type = 'ORDER_CREATED') / 30.0 AS orders_per_sec,
            coalesce(quantile(0.95)(dateDiff('millisecond', event_timestamp, ingested_at)), 0) AS p95_latency_ms
        FROM fact_orders_live
        WHERE ingested_at >= now('UTC') - INTERVAL 30 SECOND
        {region_filter}
        """,
        parameters=params,
    )
    tp_row = throughput_res.first_row if throughput_res.row_count else (0.0, 0.0, 0.0)

    # 3. Active alerts & DLQ count
    alerts_res = client.query(
        """
        SELECT count()
        FROM fact_stockout_alerts
        WHERE alert_timestamp >= now('UTC') - INTERVAL 15 MINUTE
        """
    )
    active_alerts = int(alerts_res.first_row[0]) if alerts_res.row_count else 0

    dlq_res = client.query(
        """
        SELECT count()
        FROM fact_dlq_events
        WHERE ingested_at >= now('UTC') - INTERVAL %(minutes)s MINUTE
        """,
        parameters={"minutes": minutes},
    )
    dlq_count = int(dlq_res.first_row[0]) if dlq_res.row_count else 0

    # 4. Time-series (10-second buckets for crisp real-time chart over window)
    bucket_sec = 10 if minutes <= 15 else 60
    ts_res = client.query(
        f"""
        SELECT
            toStartOfInterval(event_timestamp, INTERVAL {bucket_sec} SECOND) AS bucket,
            round(sumIf(gross_amount, event_type = 'ORDER_CREATED' AND payment_status = 'SUCCESS'), 2) AS gmv,
            countIf(event_type = 'ORDER_CREATED') AS orders,
            countIf(event_type = 'ORDER_CREATED' AND payment_status = 'FAILED') AS failed_orders,
            countIf(event_type = 'CART_ABANDONED') AS cart_abandoned,
            count() AS events
        FROM fact_orders_live
        WHERE event_timestamp >= now('UTC') - INTERVAL %(minutes)s MINUTE
        {region_filter}
        GROUP BY bucket
        ORDER BY bucket ASC
        """,
        parameters=params,
    )
    time_series = [
        {
            "timestamp": row[0].isoformat() if hasattr(row[0], "isoformat") else str(row[0]),
            "gmv": float(row[1]),
            "orders": int(row[2]),
            "failed_orders": int(row[3]),
            "cart_abandoned": int(row[4]),
            "events": int(row[5]),
        }
        for row in ts_res.result_rows
    ]

    # 5. Regional breakdown
    reg_res = client.query(
        """
        SELECT
            region,
            round(sum(gmv), 2) AS gmv,
            sum(order_count) AS orders,
            sum(units_sold) AS units_sold,
            sum(failed_count) AS failed_orders
        FROM agg_revenue_1m
        WHERE minute_bucket >= now('UTC') - INTERVAL %(minutes)s MINUTE
        GROUP BY region
        ORDER BY gmv DESC
        """,
        parameters={"minutes": minutes},
    )
    total_reg_gmv = sum(float(r[1]) for r in reg_res.result_rows) or 1.0
    regional_breakdown = [
        {
            "region": r[0],
            "gmv": float(r[1]),
            "orders": int(r[2]),
            "units_sold": int(r[3]),
            "failed_orders": int(r[4]),
            "share_pct": round((float(r[1]) / total_reg_gmv) * 100.0, 1),
        }
        for r in reg_res.result_rows
    ]

    # 6. Channel & Category breakdown
    ch_res = client.query(
        f"""
        SELECT
            channel,
            round(sum(gmv), 2) AS gmv,
            sum(order_count) AS orders
        FROM agg_revenue_1m
        WHERE minute_bucket >= now('UTC') - INTERVAL %(minutes)s MINUTE
        {region_filter}
        GROUP BY channel
        ORDER BY gmv DESC
        """,
        parameters=params,
    )
    channel_breakdown = [
        {"channel": r[0], "gmv": float(r[1]), "orders": int(r[2])}
        for r in ch_res.result_rows
    ]

    cat_res = client.query(
        f"""
        SELECT
            category,
            round(sum(gmv), 2) AS gmv,
            sum(order_count) AS orders
        FROM agg_revenue_1m
        WHERE minute_bucket >= now('UTC') - INTERVAL %(minutes)s MINUTE
        {region_filter}
        GROUP BY category
        ORDER BY gmv DESC
        """,
        parameters=params,
    )
    category_breakdown = [
        {"category": r[0], "gmv": float(r[1]), "orders": int(r[2])}
        for r in cat_res.result_rows
    ]

    # 7. Top SKUs
    sku_res = client.query(
        """
        SELECT
            sku_id,
            any(sku_name) AS sku_name,
            category,
            round(sum(gmv), 2) AS gmv,
            sum(units_sold) AS units_sold,
            sum(order_count) AS order_count
        FROM agg_sku_1m
        WHERE minute_bucket >= now('UTC') - INTERVAL %(minutes)s MINUTE
        GROUP BY sku_id, category
        ORDER BY gmv DESC
        LIMIT 8
        """,
        parameters={"minutes": minutes},
    )
    top_skus = [
        {
            "sku_id": r[0],
            "sku_name": r[1],
            "category": r[2],
            "gmv": float(r[3]),
            "units_sold": int(r[4]),
            "order_count": int(r[5]),
        }
        for r in sku_res.result_rows
    ]

    # 8. Recent live event feed
    feed_res = client.query(
        f"""
        SELECT
            event_id,
            event_type,
            event_timestamp,
            channel,
            store_id,
            region,
            sku_id,
            sku_name,
            category,
            quantity,
            gross_amount,
            payment_status,
            stock_level
        FROM fact_orders_live
        WHERE event_timestamp >= now('UTC') - INTERVAL %(minutes)s MINUTE
        {region_filter}
        ORDER BY event_timestamp DESC
        LIMIT 12
        """,
        parameters=params,
    )
    recent_events = [
        {
            "event_id": r[0],
            "event_type": r[1],
            "event_timestamp": r[2].isoformat() if hasattr(r[2], "isoformat") else str(r[2]),
            "channel": r[3],
            "store_id": r[4],
            "region": r[5],
            "sku_id": r[6],
            "sku_name": r[7],
            "category": r[8],
            "quantity": int(r[9]),
            "gross_amount": float(r[10]),
            "payment_status": r[11],
            "stock_level": int(r[12]),
        }
        for r in feed_res.result_rows
    ]

    query_latency_ms = round((time.perf_counter() - t_start) * 1000.0, 2)
    avg_order_value = round(float(gmv) / int(order_count), 2) if order_count else 0.0
    failure_rate_pct = round((int(failed_count) / int(order_count)) * 100.0, 2) if order_count else 0.0

    return {
        "window": window,
        "region": region or "ALL",
        "kpis": {
            "gmv": round(float(gmv), 2),
            "order_count": int(order_count),
            "orders_per_sec": round(float(tp_row[1]), 1),
            "events_per_sec": round(float(tp_row[0]), 1),
            "avg_order_value": avg_order_value,
            "failure_rate_pct": failure_rate_pct,
            "active_alerts": active_alerts,
            "dlq_count": dlq_count,
            "units_sold": int(units_sold),
            "total_events": int(total_events),
            "pipeline_latency_ms": round(max(0.0, float(tp_row[2])), 1),
            "query_latency_ms": query_latency_ms,
        },
        "time_series": time_series,
        "regional_breakdown": regional_breakdown,
        "channel_breakdown": channel_breakdown,
        "category_breakdown": category_breakdown,
        "top_skus": top_skus,
        "recent_events": recent_events,
    }


@app.get("/api/v1/metrics/live")
def get_live_metrics(
    window: str = Query(default="5m", pattern="^(5m|15m|1h)$"),
    region: Optional[str] = Query(default=None),
) -> Dict[str, Any]:
    try:
        return _fetch_live_metrics(window=window, region=region)
    except Exception as exc:
        logger.exception("Failed querying live metrics: %s", exc)
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/api/v1/stream/live")
async def stream_live_metrics(
    window: str = Query(default="5m", pattern="^(5m|15m|1h)$"),
    region: Optional[str] = Query(default=None),
) -> StreamingResponse:
    async def event_generator():
        while True:
            try:
                payload = await asyncio.to_thread(_fetch_live_metrics, window, region)
                yield f"data: {json.dumps(payload)}\n\n"
            except Exception as exc:
                yield f"event: error\ndata: {json.dumps({'error': str(exc)})}\n\n"
            await asyncio.sleep(1.5)

    return StreamingResponse(event_generator(), media_type="text/event-stream")


@app.get("/api/v1/alerts/stockouts")
def get_stockout_alerts(limit: int = Query(default=30, ge=1, le=200)) -> Dict[str, Any]:
    try:
        client = get_ch_client()
        alerts_res = client.query(
            """
            SELECT
                alert_id,
                alert_type,
                severity,
                alert_timestamp,
                sku_id,
                sku_name,
                store_id,
                region,
                current_stock,
                reorder_threshold,
                failure_rate,
                message
            FROM fact_stockout_alerts
            ORDER BY alert_timestamp DESC
            LIMIT %(limit)s
            """,
            parameters={"limit": limit},
        )
        alerts = [
            {
                "alert_id": r[0],
                "alert_type": r[1],
                "severity": r[2],
                "alert_timestamp": r[3].isoformat() if hasattr(r[3], "isoformat") else str(r[3]),
                "sku_id": r[4],
                "sku_name": r[5],
                "store_id": r[6],
                "region": r[7],
                "current_stock": int(r[8]),
                "reorder_threshold": int(r[9]),
                "failure_rate": float(r[10]),
                "message": r[11],
            }
            for r in alerts_res.result_rows
        ]

        low_stock_res = client.query(
            """
            SELECT
                sku_id,
                sku_name,
                category,
                stock_level,
                reorder_threshold,
                last_store_id,
                last_region,
                updated_at
            FROM fact_sku_inventory FINAL
            WHERE stock_level < reorder_threshold
            ORDER BY stock_level ASC
            LIMIT 25
            """
        )
        low_stock_skus = [
            {
                "sku_id": r[0],
                "sku_name": r[1],
                "category": r[2],
                "stock_level": int(r[3]),
                "reorder_threshold": int(r[4]),
                "last_store_id": r[5],
                "last_region": r[6],
                "updated_at": r[7].isoformat() if hasattr(r[7], "isoformat") else str(r[7]),
            }
            for r in low_stock_res.result_rows
        ]

        return {
            "alerts": alerts,
            "low_stock_skus": low_stock_skus,
            "total_alerts": len(alerts),
            "low_stock_count": len(low_stock_skus),
        }
    except Exception as exc:
        logger.exception("Failed fetching stockout alerts: %s", exc)
        raise HTTPException(status_code=500, detail=str(exc))


@app.get("/api/v1/lakehouse/historical")
def query_lakehouse_get(
    sql: Optional[str] = Query(default=None),
    preset: Optional[str] = Query(default="category_summary"),
) -> Dict[str, Any]:
    try:
        result = execute_lakehouse_query(sql=sql, preset=preset)
        result["presets"] = PRESET_QUERIES
        return result
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        logger.exception("Lakehouse DuckDB query failed: %s", exc)
        raise HTTPException(status_code=500, detail=str(exc))


@app.post("/api/v1/lakehouse/historical")
def query_lakehouse_post(body: LakehouseQueryRequest) -> Dict[str, Any]:
    try:
        result = execute_lakehouse_query(sql=body.sql, preset=body.preset)
        result["presets"] = PRESET_QUERIES
        return result
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))
    except Exception as exc:
        logger.exception("Lakehouse DuckDB query failed: %s", exc)
        raise HTTPException(status_code=500, detail=str(exc))


def _get_kafka_topic_lag() -> Dict[str, Any]:
    try:
        consumer = Consumer({
            "bootstrap.servers": REDPANDA_BROKERS,
            "group.id": CONSUMER_GROUP,
            "enable.auto.commit": False,
        })
        try:
            meta = consumer.list_topics(topic=TOPIC_EVENTS, timeout=2.0)
            partitions = list(meta.topics[TOPIC_EVENTS].partitions.keys())
            tps = [TopicPartition(TOPIC_EVENTS, p) for p in partitions]
            committed = consumer.committed(tps, timeout=2.0)

            total_lag = 0
            total_high = 0
            for tp in committed:
                low, high = consumer.get_watermark_offsets(tp, timeout=2.0)
                total_high += max(0, high)
                offset = tp.offset if tp.offset >= 0 else low
                total_lag += max(0, high - offset)

            dlq_meta = consumer.list_topics(topic=TOPIC_DLQ, timeout=2.0)
            dlq_parts = [TopicPartition(TOPIC_DLQ, p) for p in dlq_meta.topics[TOPIC_DLQ].partitions.keys()]
            dlq_messages = 0
            for tp in dlq_parts:
                low, high = consumer.get_watermark_offsets(tp, timeout=2.0)
                dlq_messages += max(0, high - low)

            return {
                "topic": TOPIC_EVENTS,
                "partitions": len(partitions),
                "total_messages": total_high,
                "consumer_lag": total_lag,
                "dlq_topic_messages": dlq_messages,
            }
        finally:
            consumer.close()
    except Exception as exc:
        return {"error": str(exc), "consumer_lag": None}


@app.get("/api/v1/system/health")
async def system_observability() -> Dict[str, Any]:
    producer_info: Dict[str, Any] = {}
    processor_info: Dict[str, Any] = {}

    async with httpx.AsyncClient(timeout=2.5) as http:
        try:
            r = await http.get(f"{PRODUCER_CONTROL_URL}/health")
            producer_info = r.json()
        except Exception as exc:
            producer_info = {"status": "unreachable", "error": str(exc)}

        try:
            r = await http.get(f"{PROCESSOR_HEALTH_URL}/health")
            processor_info = r.json()
        except Exception as exc:
            processor_info = {"status": "unreachable", "error": str(exc)}

    def _ch_counts() -> Dict[str, int]:
        client = get_ch_client()
        counts = {}
        for tbl in ("fact_orders_live", "fact_stockout_alerts", "fact_dlq_events", "fact_sku_inventory"):
            res = client.query(f"SELECT count() FROM {tbl}")
            counts[tbl] = int(res.first_row[0]) if res.row_count else 0
        return counts

    ch_counts, kafka_stats, parquet_objs = await asyncio.gather(
        asyncio.to_thread(_ch_counts),
        asyncio.to_thread(_get_kafka_topic_lag),
        asyncio.to_thread(list_parquet_objects),
    )

    return {
        "producer": producer_info,
        "processor": processor_info,
        "redpanda": kafka_stats,
        "clickhouse_rows": ch_counts,
        "lakehouse": {
            "parquet_files": len(parquet_objs),
            "total_bytes": sum(o["size_bytes"] for o in parquet_objs),
            "recent_files": parquet_objs[-10:],
        },
    }


@app.post("/api/v1/system/burst")
async def toggle_burst_mode(body: BurstToggleRequest) -> Dict[str, Any]:
    async with httpx.AsyncClient(timeout=3.0) as http:
        try:
            res = await http.post(f"{PRODUCER_CONTROL_URL}/burst", json=body.model_dump(exclude_none=True))
            return res.json()
        except Exception as exc:
            raise HTTPException(status_code=502, detail=f"Failed contacting producer: {exc}")

