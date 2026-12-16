import io
import logging
import os
import threading
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Tuple

import boto3
import clickhouse_connect
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.client import Config
from bytewax.outputs import DynamicSink, StatelessSinkPartition

logger = logging.getLogger("pulsestream.processor.sinks")


class MetricsRegistry:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.processed_events = 0
        self.dlq_events = 0
        self.alerts_emitted = 0
        self.ch_batches_written = 0
        self.parquet_files_written = 0
        self.last_event_at: str | None = None
        self.last_parquet_at: str | None = None
        self.last_error: str | None = None

    def inc(self, field: str, delta: int = 1) -> None:
        with self._lock:
            setattr(self, field, getattr(self, field) + delta)

    def set_attr(self, field: str, value: Any) -> None:
        with self._lock:
            setattr(self, field, value)

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "status": "ok",
                "processed_events": self.processed_events,
                "dlq_events": self.dlq_events,
                "alerts_emitted": self.alerts_emitted,
                "ch_batches_written": self.ch_batches_written,
                "parquet_files_written": self.parquet_files_written,
                "last_event_at": self.last_event_at,
                "last_parquet_at": self.last_parquet_at,
                "last_error": self.last_error,
            }


metrics = MetricsRegistry()


def _create_clickhouse_client() -> Any:
    return clickhouse_connect.get_client(
        host=os.getenv("CLICKHOUSE_HOST", "clickhouse"),
        port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
        username=os.getenv("CLICKHOUSE_USER", "pulsestream"),
        password=os.getenv("CLICKHOUSE_PASSWORD", "pulsestream_secret"),
        database=os.getenv("CLICKHOUSE_DB", "pulsestream"),
        connect_timeout=10,
        send_receive_timeout=30,
    )


class ClickHouseHotPartition(StatelessSinkPartition):
    def __init__(self) -> None:
        self.client = _create_clickhouse_client()

    def write_batch(self, items: List[Tuple[str, List[Dict[str, Any]]]]) -> None:
        events: List[Dict[str, Any]] = []
        for _key, batch in items:
            events.extend(batch)
        if not events:
            return

        order_rows = []
        inv_latest: Dict[str, Tuple[Any, ...]] = {}
        now_utc = datetime.now(timezone.utc)

        for ev in events:
            ts = ev["event_timestamp_dt"]
            order_rows.append([
                ev["event_id"],
                ev["event_type"],
                ts,
                now_utc,
                ev["channel"],
                ev["store_id"],
                ev["region"],
                ev["sku_id"],
                ev["sku_name"],
                ev["category"],
                int(ev["quantity"]),
                float(ev["unit_price"]),
                float(ev["gross_amount"]),
                ev["currency"],
                ev["payment_status"],
                int(ev["stock_level"]),
            ])
            inv_latest[ev["sku_id"]] = (
                ev["sku_id"],
                ev["sku_name"],
                ev["category"],
                int(ev["stock_level"]),
                int(ev["reorder_threshold"]),
                ev["store_id"],
                ev["region"],
                now_utc,
            )

        try:
            self.client.insert(
                "fact_orders_live",
                order_rows,
                column_names=[
                    "event_id",
                    "event_type",
                    "event_timestamp",
                    "ingested_at",
                    "channel",
                    "store_id",
                    "region",
                    "sku_id",
                    "sku_name",
                    "category",
                    "quantity",
                    "unit_price",
                    "gross_amount",
                    "currency",
                    "payment_status",
                    "stock_level",
                ],
            )
            if inv_latest:
                self.client.insert(
                    "fact_sku_inventory",
                    list(inv_latest.values()),
                    column_names=[
                        "sku_id",
                        "sku_name",
                        "category",
                        "stock_level",
                        "reorder_threshold",
                        "last_store_id",
                        "last_region",
                        "updated_at",
                    ],
                )
            metrics.inc("ch_batches_written", 1)
            metrics.inc("processed_events", len(order_rows))
            metrics.set_attr("last_event_at", now_utc.isoformat())
        except Exception as exc:
            logger.exception("ClickHouse hot batch insert failed: %s", exc)
            metrics.set_attr("last_error", str(exc))
            self.client = _create_clickhouse_client()


class ClickHouseHotSink(DynamicSink):
    def build(self, step_id: str, worker_index: int, worker_count: int) -> ClickHouseHotPartition:
        return ClickHouseHotPartition()


class ClickHouseAlertsPartition(StatelessSinkPartition):
    def __init__(self) -> None:
        self.client = _create_clickhouse_client()

    def write_batch(self, items: List[Tuple[str, List[Dict[str, Any]]]]) -> None:
        alerts: List[Dict[str, Any]] = []
        for _key, batch in items:
            alerts.extend(batch)
        if not alerts:
            return

        rows = [
            [
                a["alert_id"],
                a["alert_type"],
                a["severity"],
                a["alert_timestamp_dt"],
                a["sku_id"],
                a["sku_name"],
                a["store_id"],
                a["region"],
                int(a["current_stock"]),
                int(a["reorder_threshold"]),
                float(a["failure_rate"]),
                a["message"],
            ]
            for a in alerts
        ]
        try:
            self.client.insert(
                "fact_stockout_alerts",
                rows,
                column_names=[
                    "alert_id",
                    "alert_type",
                    "severity",
                    "alert_timestamp",
                    "sku_id",
                    "sku_name",
                    "store_id",
                    "region",
                    "current_stock",
                    "reorder_threshold",
                    "failure_rate",
                    "message",
                ],
            )
            metrics.inc("alerts_emitted", len(rows))
        except Exception as exc:
            logger.exception("ClickHouse alerts insert failed: %s", exc)
            metrics.set_attr("last_error", str(exc))
            self.client = _create_clickhouse_client()


class ClickHouseAlertsSink(DynamicSink):
    def build(self, step_id: str, worker_index: int, worker_count: int) -> ClickHouseAlertsPartition:
        return ClickHouseAlertsPartition()


class ClickHouseDlqPartition(StatelessSinkPartition):
    def __init__(self) -> None:
        self.client = _create_clickhouse_client()

    def write_batch(self, items: List[Tuple[str, List[Dict[str, Any]]]]) -> None:
        dlq_items: List[Dict[str, Any]] = []
        for _key, batch in items:
            dlq_items.extend(batch)
        if not dlq_items:
            return

        now_utc = datetime.now(timezone.utc)
        rows = [
            [
                d["dlq_id"],
                now_utc,
                d["source_topic"],
                d["error_type"],
                d["error_detail"][:500],
                d["raw_payload"][:2000],
            ]
            for d in dlq_items
        ]
        try:
            self.client.insert(
                "fact_dlq_events",
                rows,
                column_names=[
                    "dlq_id",
                    "ingested_at",
                    "source_topic",
                    "error_type",
                    "error_detail",
                    "raw_payload",
                ],
            )
            metrics.inc("dlq_events", len(rows))
        except Exception as exc:
            logger.exception("ClickHouse DLQ insert failed: %s", exc)
            metrics.set_attr("last_error", str(exc))
            self.client = _create_clickhouse_client()


class ClickHouseDlqSink(DynamicSink):
    def build(self, step_id: str, worker_index: int, worker_count: int) -> ClickHouseDlqPartition:
        return ClickHouseDlqPartition()


PARQUET_SCHEMA = pa.schema([
    pa.field("event_id", pa.string()),
    pa.field("event_type", pa.string()),
    pa.field("event_timestamp", pa.timestamp("ms", tz="UTC")),
    pa.field("channel", pa.string()),
    pa.field("store_id", pa.string()),
    pa.field("region", pa.string()),
    pa.field("sku_id", pa.string()),
    pa.field("sku_name", pa.string()),
    pa.field("category", pa.string()),
    pa.field("quantity", pa.int32()),
    pa.field("unit_price", pa.float64()),
    pa.field("gross_amount", pa.float64()),
    pa.field("currency", pa.string()),
    pa.field("payment_status", pa.string()),
    pa.field("stock_level", pa.int32()),
])


class MinioLakehousePartition(StatelessSinkPartition):
    def __init__(self) -> None:
        self.bucket = os.getenv("LAKEHOUSE_BUCKET", "pulsestream-lakehouse")
        self.prefix = os.getenv("LAKEHOUSE_PREFIX", "lakehouse/orders_historical").strip("/")
        self.s3 = boto3.client(
            "s3",
            endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
            aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minioadmin"),
            aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin_secret"),
            config=Config(signature_version="s3v4"),
            region_name="us-east-1",
        )

    def write_batch(self, items: List[Tuple[str, List[Dict[str, Any]]]]) -> None:
        events: List[Dict[str, Any]] = []
        for _key, batch in items:
            events.extend(batch)
        if not events:
            return

        partitions: Dict[Tuple[str, str], List[Dict[str, Any]]] = {}
        for ev in events:
            date_str = ev["event_timestamp_dt"].strftime("%Y-%m-%d")
            cat = ev["category"]
            partitions.setdefault((date_str, cat), []).append(ev)

        files_written = 0
        for (date_str, category), part_events in partitions.items():
            table = pa.table(
                {
                    "event_id": [e["event_id"] for e in part_events],
                    "event_type": [e["event_type"] for e in part_events],
                    "event_timestamp": [e["event_timestamp_dt"] for e in part_events],
                    "channel": [e["channel"] for e in part_events],
                    "store_id": [e["store_id"] for e in part_events],
                    "region": [e["region"] for e in part_events],
                    "sku_id": [e["sku_id"] for e in part_events],
                    "sku_name": [e["sku_name"] for e in part_events],
                    "category": [e["category"] for e in part_events],
                    "quantity": [int(e["quantity"]) for e in part_events],
                    "unit_price": [float(e["unit_price"]) for e in part_events],
                    "gross_amount": [float(e["gross_amount"]) for e in part_events],
                    "currency": [e["currency"] for e in part_events],
                    "payment_status": [e["payment_status"] for e in part_events],
                    "stock_level": [int(e["stock_level"]) for e in part_events],
                },
                schema=PARQUET_SCHEMA,
            )
            buf = io.BytesIO()
            pq.write_table(table, buf, compression="snappy")
            buf.seek(0)
            object_key = (
                f"{self.prefix}/date={date_str}/category={category}/"
                f"part-{int(time.time() * 1000)}-{uuid.uuid4().hex[:8]}.parquet"
            )
            try:
                self.s3.put_object(
                    Bucket=self.bucket,
                    Key=object_key,
                    Body=buf.getvalue(),
                    ContentType="application/octet-stream",
                )
                files_written += 1
            except Exception as exc:
                logger.exception("MinIO Parquet upload failed for %s: %s", object_key, exc)
                metrics.set_attr("last_error", str(exc))

        if files_written:
            metrics.inc("parquet_files_written", files_written)
            metrics.set_attr("last_parquet_at", datetime.now(timezone.utc).isoformat())
            logger.info("Flushed %d Parquet partition file(s) (%d events) to s3://%s/%s",
                        files_written, len(events), self.bucket, self.prefix)


class MinioLakehouseSink(DynamicSink):
    def build(self, step_id: str, worker_index: int, worker_count: int) -> MinioLakehousePartition:
        return MinioLakehousePartition()

