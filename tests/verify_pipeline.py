#!/usr/bin/env python3
"""End-to-end verification suite for PulseStream streaming & lakehouse pipeline."""

import base64
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Dict, Tuple

API_URL = os.getenv("API_URL", "http://localhost:8000").rstrip("/")
FRONTEND_URL = os.getenv("FRONTEND_URL", "http://localhost:3000").rstrip("/")
CLICKHOUSE_URL = os.getenv("CLICKHOUSE_URL", "http://localhost:8123").rstrip("/")
CH_USER = os.getenv("CLICKHOUSE_USER", "pulsestream")
CH_PASS = os.getenv("CLICKHOUSE_PASSWORD", "pulsestream_secret")
CH_DB = os.getenv("CLICKHOUSE_DB", "pulsestream")


def http_get_json(url: str, timeout: float = 10.0) -> Tuple[int, Dict[str, Any]]:
    req = urllib.request.Request(url, method="GET")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status, json.loads(resp.read().decode("utf-8"))


def http_post_json(url: str, body: Dict[str, Any], timeout: float = 20.0) -> Tuple[int, Dict[str, Any]]:
    data = json.dumps(body).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return resp.status, json.loads(resp.read().decode("utf-8"))


def query_clickhouse(sql: str) -> Tuple[float, Dict[str, Any]]:
    encoded = urllib.parse.urlencode({"query": f"{sql} FORMAT JSON"})
    url = f"{CLICKHOUSE_URL}/?database={CH_DB}&{encoded}"
    creds = base64.b64encode(f"{CH_USER}:{CH_PASS}".encode("utf-8")).decode("ascii")
    req = urllib.request.Request(url, headers={"Authorization": f"Basic {creds}"})
    t0 = time.perf_counter()
    with urllib.request.urlopen(req, timeout=10.0) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    return elapsed_ms, payload


def check_step(name: str) -> None:
    print(f"\n[CHECK] {name}...")


def main() -> int:
    # 1. API Health Check (ClickHouse, Redpanda, DuckDB)
    check_step("FastAPI /health connectivity (ClickHouse, Redpanda, DuckDB)")
    status, health = http_get_json(f"{API_URL}/health")
    assert status == 200, f"Expected 200, got {status}"
    assert health.get("status") == "healthy", f"API not healthy: {health}"
    for svc in ("clickhouse", "redpanda", "duckdb"):
        assert health["services"][svc]["status"] == "ok", f"Service {svc} failed: {health}"
    print(f"  PASS: {health['services']}")

    # 2. Verify Redpanda topics are receiving messages (retail-events & dlq-events)
    check_step("Redpanda retail-events and dlq-events message flow")
    rpk_cmd = [
        "docker", "compose", "exec", "-T", "redpanda",
        "rpk", "topic", "consume", "retail-events", "--num", "1", "--offset", "start"
    ]
    res = subprocess.run(rpk_cmd, capture_output=True, text=True, timeout=15)
    assert res.returncode == 0 and len(res.stdout.strip()) > 0, f"retail-events empty: {res.stderr}"

    # Wait briefly for DLQ events (2% of ~50 eps -> ~1/sec)
    dlq_found = False
    for _ in range(15):
        sys_status, sys_health = http_get_json(f"{API_URL}/api/v1/system/health")
        dlq_msgs = int(sys_health.get("redpanda", {}).get("dlq_topic_messages") or 0)
        if dlq_msgs > 0:
            dlq_found = True
            print(f"  PASS: retail-events active; dlq-events has {dlq_msgs} message(s)")
            break
        time.sleep(2)
    assert dlq_found, "No malformed events observed in dlq-events topic"

    # 3. Verify ClickHouse row counts are increasing and sub-second queries work
    check_step("ClickHouse hot tier ingestion growth & sub-second OLAP query")
    q_ms_1, ch_1 = query_clickhouse("SELECT count() AS cnt FROM fact_orders_live")
    cnt_1 = int(ch_1["data"][0]["cnt"])
    time.sleep(3)
    q_ms_2, ch_2 = query_clickhouse("SELECT count() AS cnt FROM fact_orders_live")
    cnt_2 = int(ch_2["data"][0]["cnt"])
    assert cnt_2 > cnt_1, f"Expected ClickHouse row count to grow ({cnt_1} -> {cnt_2})"
    assert q_ms_2 < 1000.0, f"ClickHouse query exceeded 1000ms: {q_ms_2:.2f}ms"
    print(f"  PASS: fact_orders_live rows grew {cnt_1} -> {cnt_2} (query {q_ms_2:.1f}ms)")

    # 4. Verify FastAPI /api/v1/metrics/live and /api/v1/alerts/stockouts
    check_step("FastAPI live metrics & stockout alerts endpoints")
    m_status, metrics = http_get_json(f"{API_URL}/api/v1/metrics/live?window=5m")
    assert m_status == 200
    assert metrics["kpis"]["total_events"] > 0, f"No events in live metrics: {metrics['kpis']}"
    assert len(metrics["time_series"]) > 0, "Time series is empty"

    a_status, alerts = http_get_json(f"{API_URL}/api/v1/alerts/stockouts")
    assert a_status == 200
    assert "alerts" in alerts and "low_stock_skus" in alerts
    print(
        f"  PASS: Live GMV=${metrics['kpis']['gmv']:.2f}, "
        f"EPS={metrics['kpis']['events_per_sec']}, "
        f"P95={metrics['kpis']['pipeline_latency_ms']}ms, "
        f"Alerts={alerts['total_alerts']}"
    )

    # 5. Verify MinIO Parquet Lakehouse files & DuckDB SQL query
    check_step("MinIO Parquet Lakehouse flush & DuckDB historical query")
    lakehouse_ok = False
    deadline = time.monotonic() + 75.0
    last_lh: Dict[str, Any] = {}
    while time.monotonic() < deadline:
        lh_status, last_lh = http_post_json(
            f"{API_URL}/api/v1/lakehouse/historical",
            {"preset": "category_summary"},
        )
        assert lh_status == 200
        if last_lh.get("parquet_files_count", 0) > 0 and last_lh.get("row_count", 0) > 0:
            lakehouse_ok = True
            print(
                f"  PASS: DuckDB queried {last_lh['parquet_files_count']} Parquet file(s) "
                f"returning {last_lh['row_count']} rows in {last_lh['execution_ms']}ms"
            )
            break
        time.sleep(5)
    assert lakehouse_ok, f"Lakehouse Parquet/DuckDB verification timed out: {last_lh}"

    # 6. Verify Next.js Frontend serves HTTP 200
    check_step("Next.js Live Dashboard HTTP 200 check")
    with urllib.request.urlopen(FRONTEND_URL, timeout=10.0) as resp:
        html = resp.read().decode("utf-8", errors="ignore")
        assert resp.status == 200 and "PulseStream" in html
    print(f"  PASS: Frontend responding at {FRONTEND_URL} with HTTP 200")

    print("\nALL E2E VERIFICATION CHECKS PASSED!")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"\nVERIFICATION FAILED: {exc}", file=sys.stderr)
        sys.exit(1)

