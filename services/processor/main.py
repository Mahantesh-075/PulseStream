import json
import logging
import os
import threading
import time
import uuid
from collections import deque
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict, List, Optional, Tuple

import bytewax.operators as op
from bytewax.connectors.kafka import KafkaSinkMessage, KafkaSourceMessage
from bytewax.connectors.kafka import operators as kop
from bytewax.dataflow import Dataflow
from pydantic import ValidationError

from schemas import RetailEvent
from sinks import (
    ClickHouseAlertsSink,
    ClickHouseDlqSink,
    ClickHouseHotSink,
    MinioLakehouseSink,
    metrics,
)

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format='{"ts":"%(asctime)s","level":"%(levelname)s","service":"processor","msg":"%(message)s"}',
)
logger = logging.getLogger("pulsestream.processor")

BROKERS = [b.strip() for b in os.getenv("REDPANDA_BROKERS", "redpanda:9092").split(",")]
TOPIC_EVENTS = os.getenv("REDPANDA_TOPIC_EVENTS", "retail-events")
TOPIC_DLQ = os.getenv("REDPANDA_TOPIC_DLQ", "dlq-events")
TOPIC_ALERTS = os.getenv("REDPANDA_TOPIC_ALERTS", "alerts.stockout")
CONSUMER_GROUP = os.getenv("REDPANDA_CONSUMER_GROUP", "pulsestream-processor-v1")

REORDER_THRESHOLD = int(os.getenv("REORDER_THRESHOLD", "10"))
FAILURE_RATE_THRESHOLD = float(os.getenv("FAILURE_RATE_THRESHOLD", "0.03"))
FAILURE_WINDOW_SECONDS = int(os.getenv("FAILURE_WINDOW_SECONDS", "120"))

CH_BATCH_INTERVAL_MS = int(os.getenv("CH_BATCH_INTERVAL_MS", "500"))
CH_BATCH_MAX_SIZE = int(os.getenv("CH_BATCH_MAX_SIZE", "500"))
LAKEHOUSE_FLUSH_INTERVAL_SEC = int(os.getenv("LAKEHOUSE_FLUSH_INTERVAL_SEC", "60"))
LAKEHOUSE_FLUSH_MAX_SIZE = int(os.getenv("LAKEHOUSE_FLUSH_MAX_SIZE", "1000"))
HEALTH_PORT = int(os.getenv("PROCESSOR_HEALTH_PORT", "8002"))


class HealthHandler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: Any) -> None:
        return

    def do_GET(self) -> None:
        if self.path == "/health":
            body = json.dumps(metrics.snapshot()).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        self.send_response(404)
        self.end_headers()


_health_started = False
_health_lock = threading.Lock()


def start_health_server() -> None:
    global _health_started
    with _health_lock:
        if _health_started:
            return
        try:
            server = ThreadingHTTPServer(("0.0.0.0", HEALTH_PORT), HealthHandler)
            t = threading.Thread(target=server.serve_forever, daemon=True)
            t.start()
            _health_started = True
            logger.info("Processor health server listening on port %d", HEALTH_PORT)
        except OSError as exc:
            logger.warning("Health server bind skipped: %s", exc)


start_health_server()


def parse_and_validate(msg: KafkaSourceMessage) -> Tuple[str, Dict[str, Any]]:
    raw_bytes = msg.value if msg.value is not None else b""
    raw_text = raw_bytes.decode("utf-8", errors="replace")
    try:
        data = json.loads(raw_text)
    except json.JSONDecodeError as exc:
        return (
            "dlq",
            {
                "dlq_id": str(uuid.uuid4()),
                "source_topic": TOPIC_EVENTS,
                "error_type": "JSON_DECODE_ERROR",
                "error_detail": str(exc),
                "raw_payload": raw_text,
            },
        )

    try:
        ev = RetailEvent.model_validate(data)
    except ValidationError as exc:
        return (
            "dlq",
            {
                "dlq_id": str(uuid.uuid4()),
                "source_topic": TOPIC_EVENTS,
                "error_type": "SCHEMA_VALIDATION_ERROR",
                "error_detail": exc.json(),
                "raw_payload": raw_text,
            },
        )

    gross_amount = round(ev.quantity * ev.unit_price, 2) if ev.event_type == "ORDER_CREATED" else 0.0
    return (
        "ok",
        {
            "event_id": ev.event_id,
            "event_type": ev.event_type,
            "event_timestamp_dt": ev.event_timestamp,
            "event_timestamp": ev.event_timestamp.isoformat(),
            "channel": ev.channel,
            "store_id": ev.store_id,
            "region": ev.resolved_region(),
            "sku_id": ev.sku_id,
            "sku_name": ev.resolved_sku_name(),
            "category": ev.category,
            "quantity": ev.quantity,
            "unit_price": ev.unit_price,
            "gross_amount": gross_amount,
            "currency": ev.currency,
            "payment_status": ev.payment_status,
            "reorder_threshold": REORDER_THRESHOLD,
        },
    )


def update_sku_inventory(
    state: Optional[Dict[str, Any]], ev: Dict[str, Any]
) -> Tuple[Dict[str, Any], Tuple[Dict[str, Any], Optional[Dict[str, Any]]]]:
    if state is None:
        # Deterministic starting stock between 22 and 45 so high-velocity SKUs trigger alerts quickly
        seed = sum(ord(c) for c in ev["sku_id"]) % 24
        state = {"stock": 22 + seed, "last_alert_ts": 0.0}

    stock = state["stock"]
    if ev["event_type"] == "ORDER_CREATED" and ev["payment_status"] != "FAILED":
        stock = max(0, stock - int(ev["quantity"]))
    elif ev["event_type"] == "INVENTORY_RESTOCK":
        stock = stock + int(ev["quantity"])

    state["stock"] = stock
    enriched = dict(ev)
    enriched["stock_level"] = stock

    alert: Optional[Dict[str, Any]] = None
    now_mono = time.monotonic()
    if stock < REORDER_THRESHOLD and (now_mono - state["last_alert_ts"]) >= 25.0:
        state["last_alert_ts"] = now_mono
        now_utc = datetime.now(timezone.utc)
        severity = "CRITICAL" if stock <= 3 else "WARNING"
        alert = {
            "alert_id": str(uuid.uuid4()),
            "alert_type": "LOW_STOCK",
            "severity": severity,
            "alert_timestamp_dt": now_utc,
            "alert_timestamp": now_utc.isoformat(),
            "sku_id": enriched["sku_id"],
            "sku_name": enriched["sku_name"],
            "store_id": enriched["store_id"],
            "region": enriched["region"],
            "current_stock": stock,
            "reorder_threshold": REORDER_THRESHOLD,
            "failure_rate": 0.0,
            "message": f"{enriched['sku_id']} ({enriched['sku_name']}) stock dropped to {stock} units (threshold {REORDER_THRESHOLD})",
        }

    return state, (enriched, alert)


def track_failure_rate(
    state: Optional[Dict[str, Any]], ev: Dict[str, Any]
) -> Tuple[Dict[str, Any], Optional[Dict[str, Any]]]:
    if state is None:
        state = {"window": deque(), "last_alert_ts": 0.0}

    if ev["event_type"] != "ORDER_CREATED":
        return state, None

    now_mono = time.monotonic()
    window: deque = state["window"]
    is_failed = 1 if ev["payment_status"] == "FAILED" else 0
    window.append((now_mono, is_failed))

    cutoff = now_mono - FAILURE_WINDOW_SECONDS
    while window and window[0][0] < cutoff:
        window.popleft()

    total = len(window)
    if total >= 25:
        failed = sum(item[1] for item in window)
        rate = failed / total
        if rate > FAILURE_RATE_THRESHOLD and (now_mono - state["last_alert_ts"]) >= 30.0:
            state["last_alert_ts"] = now_mono
            now_utc = datetime.now(timezone.utc)
            alert = {
                "alert_id": str(uuid.uuid4()),
                "alert_type": "HIGH_FAILURE_RATE",
                "severity": "CRITICAL",
                "alert_timestamp_dt": now_utc,
                "alert_timestamp": now_utc.isoformat(),
                "sku_id": ev["sku_id"],
                "sku_name": ev["sku_name"],
                "store_id": ev["store_id"],
                "region": ev["region"],
                "current_stock": ev["stock_level"],
                "reorder_threshold": REORDER_THRESHOLD,
                "failure_rate": round(rate * 100.0, 2),
                "message": f"Store {ev['store_id']} ({ev['region']}) payment failure rate at {rate * 100:.2f}% over {FAILURE_WINDOW_SECONDS}s",
            }
            return state, alert

    return state, None


def to_dlq_kafka_msg(item: Tuple[str, Dict[str, Any]]) -> KafkaSinkMessage:
    _, dlq = item
    payload = {
        "dlq_id": dlq["dlq_id"],
        "source_topic": dlq["source_topic"],
        "error_type": dlq["error_type"],
        "error_detail": dlq["error_detail"],
        "raw_payload": dlq["raw_payload"],
        "failed_at": datetime.now(timezone.utc).isoformat(),
    }
    return KafkaSinkMessage(
        key=dlq["dlq_id"].encode("utf-8"),
        value=json.dumps(payload).encode("utf-8"),
    )


def to_alert_kafka_msg(alert: Dict[str, Any]) -> KafkaSinkMessage:
    serializable = {k: v for k, v in alert.items() if k != "alert_timestamp_dt"}
    return KafkaSinkMessage(
        key=alert["sku_id"].encode("utf-8"),
        value=json.dumps(serializable).encode("utf-8"),
    )


flow = Dataflow("pulsestream_processor")

kafka_in = kop.input(
    "redpanda-in",
    flow,
    brokers=BROKERS,
    topics=[TOPIC_EVENTS],
    add_config={
        "group.id": CONSUMER_GROUP,
        "auto.offset.reset": "earliest",
    },
)

def _log_kafka_err(*args: Any) -> None:
    logger.error("Kafka input error: %s", args)


op.inspect("log-kafka-consumer-errs", kafka_in.errs, _log_kafka_err)

parsed_stream = op.map("parse-and-validate", kafka_in.oks, parse_and_validate)
split = op.branch("branch-valid-dlq", parsed_stream, lambda item: item[0] == "ok")

# --- DLQ Path ---
dlq_kafka_msgs = op.map("dlq-to-kafka-msg", split.falses, to_dlq_kafka_msg)
kop.output("dlq-kafka-sink", dlq_kafka_msgs, brokers=BROKERS, topic=TOPIC_DLQ)

dlq_keyed = op.map("dlq-key", split.falses, lambda item: ("dlq", item[1]))
dlq_batched = op.collect(
    "dlq-collect",
    dlq_keyed,
    timeout=timedelta(seconds=2),
    max_size=100,
)
op.output("dlq-clickhouse-sink", dlq_batched, ClickHouseDlqSink())

# --- Valid Event Path ---
valid_events = op.map("unwrap-valid", split.trues, lambda item: item[1])
keyed_by_sku = op.key_on("key-by-sku", valid_events, lambda ev: ev["sku_id"])
inventory_tracked = op.stateful_map("track-sku-inventory", keyed_by_sku, update_sku_inventory)

enriched_events = op.map("extract-enriched", inventory_tracked, lambda kv: kv[1][0])
stock_alerts = op.filter_map("extract-stock-alerts", inventory_tracked, lambda kv: kv[1][1])

# --- Failure Rate Alerting Path ---
keyed_by_store = op.key_on("key-by-store", enriched_events, lambda ev: ev["store_id"])
failure_tracked = op.stateful_map("track-failure-rate", keyed_by_store, track_failure_rate)
failure_alerts = op.filter_map("extract-failure-alerts", failure_tracked, lambda kv: kv[1])

all_alerts = op.merge("merge-alerts", stock_alerts, failure_alerts)
alert_kafka_msgs = op.map("alerts-to-kafka-msg", all_alerts, to_alert_kafka_msg)
kop.output("alerts-kafka-sink", alert_kafka_msgs, brokers=BROKERS, topic=TOPIC_ALERTS)

alerts_keyed = op.map("alerts-key", all_alerts, lambda a: ("alerts", a))
alerts_batched = op.collect(
    "alerts-collect",
    alerts_keyed,
    timeout=timedelta(milliseconds=500),
    max_size=100,
)
op.output("alerts-clickhouse-sink", alerts_batched, ClickHouseAlertsSink())

# --- Hot Path: ClickHouse 500ms micro-batch sink ---
hot_keyed = op.map("hot-key", enriched_events, lambda ev: ("hot", ev))
hot_batched = op.collect(
    "hot-collect-500ms",
    hot_keyed,
    timeout=timedelta(milliseconds=CH_BATCH_INTERVAL_MS),
    max_size=CH_BATCH_MAX_SIZE,
)
op.output("clickhouse-hot-sink", hot_batched, ClickHouseHotSink())

# --- Cold Lakehouse Path: MinIO Parquet 60s micro-batch sink ---
cold_keyed = op.map("cold-key", enriched_events, lambda ev: ("cold", ev))
cold_batched = op.collect(
    "cold-collect-60s",
    cold_keyed,
    timeout=timedelta(seconds=LAKEHOUSE_FLUSH_INTERVAL_SEC),
    max_size=LAKEHOUSE_FLUSH_MAX_SIZE,
)
op.output("minio-lakehouse-sink", cold_batched, MinioLakehouseSink())
