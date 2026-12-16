import json
import logging
import os
import random
import signal
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, Dict

from confluent_kafka import Producer
from faker import Faker

from catalog import CHANNEL_WEIGHTS, CHANNELS, SKUS, STORES

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format='{"ts":"%(asctime)s","level":"%(levelname)s","service":"producer","msg":"%(message)s"}',
)
logger = logging.getLogger("pulsestream.producer")

fake = Faker()

BROKERS = os.getenv("REDPANDA_BROKERS", "redpanda:9092")
TOPIC_EVENTS = os.getenv("REDPANDA_TOPIC_EVENTS", "retail-events")
BASE_EPS = max(1, int(os.getenv("PRODUCER_RATE_EPS", "50")))
BURST_MULTIPLIER = max(1, int(os.getenv("PRODUCER_BURST_MULTIPLIER", "10")))
MALFORMED_RATIO = float(os.getenv("PRODUCER_MALFORMED_RATIO", "0.02"))
CONTROL_PORT = int(os.getenv("PRODUCER_CONTROL_PORT", "8001"))

SKU_WEIGHTS = [s.weight for s in SKUS]

state_lock = threading.Lock()
runtime_state: Dict[str, Any] = {
    "running": True,
    "burst_mode": os.getenv("PRODUCER_BURST_MODE", "false").lower() == "true",
    "base_eps": BASE_EPS,
    "burst_multiplier": BURST_MULTIPLIER,
    "events_sent": 0,
    "malformed_sent": 0,
    "delivery_errors": 0,
    "started_at": datetime.now(timezone.utc).isoformat(),
}


def current_target_eps() -> int:
    with state_lock:
        base = runtime_state["base_eps"]
        return base * runtime_state["burst_multiplier"] if runtime_state["burst_mode"] else base


class ControlHandler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: Any) -> None:
        return

    def _send_json(self, code: int, payload: Dict[str, Any]) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        if self.path in ("/health", "/status"):
            with state_lock:
                snapshot = dict(runtime_state)
            snapshot["status"] = "ok"
            snapshot["target_eps"] = current_target_eps()
            self._send_json(200, snapshot)
            return
        self._send_json(404, {"error": "not found"})

    def do_POST(self) -> None:
        if self.path == "/burst":
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length) if length > 0 else b"{}"
            try:
                body = json.loads(raw.decode("utf-8"))
            except json.JSONDecodeError:
                self._send_json(400, {"error": "invalid json"})
                return

            with state_lock:
                if "burst" in body:
                    runtime_state["burst_mode"] = bool(body["burst"])
                else:
                    runtime_state["burst_mode"] = not runtime_state["burst_mode"]
                if "eps" in body and isinstance(body["eps"], int) and 1 <= body["eps"] <= 10000:
                    runtime_state["base_eps"] = body["eps"]
                burst = runtime_state["burst_mode"]

            logger.info("Updated producer burst_mode=%s target_eps=%d", burst, current_target_eps())
            self._send_json(200, {"burst_mode": burst, "target_eps": current_target_eps()})
            return
        self._send_json(404, {"error": "not found"})


def build_valid_event() -> Dict[str, Any]:
    sku = random.choices(SKUS, weights=SKU_WEIGHTS, k=1)[0]
    store = random.choice(STORES)
    channel = random.choices(CHANNELS, weights=CHANNEL_WEIGHTS, k=1)[0]

    # Distribution: 82% ORDER_CREATED, 12% CART_ABANDONED, 6% INVENTORY_RESTOCK
    roll = random.random()
    if roll < 0.82:
        event_type = "ORDER_CREATED"
        quantity = random.choices([1, 2, 3, 4], weights=[0.62, 0.24, 0.10, 0.04], k=1)[0]
        p_roll = random.random()
        if p_roll < 0.925:
            payment_status = "SUCCESS"
        elif p_roll < 0.975:
            payment_status = "PENDING"
        else:
            payment_status = "FAILED"
    elif roll < 0.94:
        event_type = "CART_ABANDONED"
        quantity = random.randint(1, 3)
        payment_status = "PENDING"
    else:
        event_type = "INVENTORY_RESTOCK"
        quantity = random.randint(12, 35)
        payment_status = "SUCCESS"

    price_jitter = round(sku.unit_price * random.uniform(0.95, 1.05), 2)

    return {
        "event_id": str(uuid.uuid4()),
        "event_type": event_type,
        "event_timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
        "channel": channel,
        "store_id": store.store_id,
        "region": store.region,
        "sku_id": sku.sku_id,
        "sku_name": sku.sku_name,
        "category": sku.category,
        "quantity": quantity,
        "unit_price": price_jitter,
        "currency": store.currency,
        "payment_status": payment_status,
        "customer_session_id": fake.uuid4(),
    }


def build_malformed_payload() -> bytes:
    variant = random.choice(["corrupt_json", "missing_sku", "negative_price", "bad_channel"])
    if variant == "corrupt_json":
        return b'{"event_id": "broken-json-dlq-test", "channel": "WEB", "unit_price": '
    if variant == "missing_sku":
        return json.dumps({
            "event_id": str(uuid.uuid4()),
            "event_type": "ORDER_CREATED",
            "event_timestamp": datetime.now(timezone.utc).isoformat(),
            "channel": "WEB",
            "store_id": "NYC-US-01",
            "quantity": 1,
            "unit_price": 49.99,
            "payment_status": "SUCCESS",
        }).encode("utf-8")
    if variant == "negative_price":
        ev = build_valid_event()
        ev["unit_price"] = -99.50
        return json.dumps(ev).encode("utf-8")
    ev = build_valid_event()
    ev["channel"] = "UNKNOWN_CHANNEL"
    return json.dumps(ev).encode("utf-8")


def delivery_callback(err: Any, msg: Any) -> None:
    if err is not None:
        with state_lock:
            runtime_state["delivery_errors"] += 1
        logger.error("Kafka delivery error: %s", err)


def handle_shutdown(signum: int, _frame: Any) -> None:
    logger.info("Received signal %s, initiating graceful shutdown", signum)
    with state_lock:
        runtime_state["running"] = False


def main() -> None:
    signal.signal(signal.SIGINT, handle_shutdown)
    signal.signal(signal.SIGTERM, handle_shutdown)

    server = ThreadingHTTPServer(("0.0.0.0", CONTROL_PORT), ControlHandler)
    http_thread = threading.Thread(target=server.serve_forever, daemon=True)
    http_thread.start()
    logger.info("Producer control server listening on port %d", CONTROL_PORT)

    producer = Producer({
        "bootstrap.servers": BROKERS,
        "client.id": "pulsestream-retail-producer",
        "acks": "1",
        "linger.ms": 20,
        "batch.num.messages": 1000,
        "compression.type": "snappy",
    })

    logger.info(
        "Starting producer target_topic=%s brokers=%s base_eps=%d malformed_ratio=%.3f",
        TOPIC_EVENTS,
        BROKERS,
        BASE_EPS,
        MALFORMED_RATIO,
    )

    last_log = time.monotonic()
    sent_since_log = 0

    try:
        while True:
            with state_lock:
                if not runtime_state["running"]:
                    break

            eps = current_target_eps()
            # Emit in 100ms ticks for smooth rate pacing
            tick_interval = 0.1
            tick_count = max(1, int(round(eps * tick_interval)))
            tick_start = time.monotonic()

            for _ in range(tick_count):
                if random.random() < MALFORMED_RATIO:
                    payload = build_malformed_payload()
                    key = b"dlq-candidate"
                    is_malformed = True
                else:
                    event = build_valid_event()
                    payload = json.dumps(event).encode("utf-8")
                    key = event["sku_id"].encode("utf-8")
                    is_malformed = False

                while True:
                    try:
                        producer.produce(
                            topic=TOPIC_EVENTS,
                            key=key,
                            value=payload,
                            on_delivery=delivery_callback,
                        )
                        break
                    except BufferError:
                        producer.poll(0.05)

                with state_lock:
                    runtime_state["events_sent"] += 1
                    if is_malformed:
                        runtime_state["malformed_sent"] += 1
                sent_since_log += 1

            producer.poll(0)

            now = time.monotonic()
            if now - last_log >= 10.0:
                with state_lock:
                    total = runtime_state["events_sent"]
                    bad = runtime_state["malformed_sent"]
                    burst = runtime_state["burst_mode"]
                logger.info(
                    "Producer heartbeat total_sent=%d malformed=%d rate_actual=%.1f/s burst=%s",
                    total,
                    bad,
                    sent_since_log / (now - last_log),
                    burst,
                )
                last_log = now
                sent_since_log = 0

            elapsed = time.monotonic() - tick_start
            if elapsed < tick_interval:
                time.sleep(tick_interval - elapsed)
    finally:
        logger.info("Flushing producer queue before exit...")
        producer.flush(10.0)
        server.shutdown()
        logger.info("Producer shutdown complete")


if __name__ == "__main__":
    main()

