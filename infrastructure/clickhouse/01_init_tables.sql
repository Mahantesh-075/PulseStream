CREATE DATABASE IF NOT EXISTS pulsestream;

-- 1. Real-Time Hot Orders & Retail Events Table
-- Uses ReplacingMergeTree(ingested_at) for idempotent deduplication by event_id
CREATE TABLE IF NOT EXISTS pulsestream.fact_orders_live
(
    event_id        String,
    event_type      LowCardinality(String),
    event_timestamp DateTime64(3, 'UTC'),
    ingested_at     DateTime64(3, 'UTC') DEFAULT now64(3),
    channel         LowCardinality(String),
    store_id        LowCardinality(String),
    region          LowCardinality(String),
    sku_id          LowCardinality(String),
    sku_name        String,
    category        LowCardinality(String),
    quantity        Int32,
    unit_price      Float64,
    gross_amount    Float64,
    currency        LowCardinality(String),
    payment_status  LowCardinality(String),
    stock_level     Int32
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(event_timestamp)
ORDER BY (channel, store_id, event_timestamp, event_id)
TTL toDateTime(event_timestamp) + INTERVAL 30 DAY
SETTINGS index_granularity = 8192;

-- 2. 1-Minute Rolling Aggregation Table (Region / Category / Channel)
CREATE TABLE IF NOT EXISTS pulsestream.agg_revenue_1m
(
    minute_bucket        DateTime('UTC'),
    region               LowCardinality(String),
    category             LowCardinality(String),
    channel              LowCardinality(String),
    gmv                  Float64,
    order_count          UInt64,
    failed_count         UInt64,
    cart_abandoned_count UInt64,
    restock_count        UInt64,
    units_sold           UInt64,
    total_events         UInt64
)
ENGINE = SummingMergeTree((gmv, order_count, failed_count, cart_abandoned_count, restock_count, units_sold, total_events))
PARTITION BY toYYYYMM(minute_bucket)
ORDER BY (minute_bucket, region, category, channel)
TTL minute_bucket + INTERVAL 30 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS pulsestream.mv_revenue_1m
TO pulsestream.agg_revenue_1m
AS
SELECT
    toStartOfMinute(event_timestamp) AS minute_bucket,
    region,
    category,
    channel,
    sumIf(gross_amount, event_type = 'ORDER_CREATED' AND payment_status = 'SUCCESS') AS gmv,
    countIf(event_type = 'ORDER_CREATED') AS order_count,
    countIf(event_type = 'ORDER_CREATED' AND payment_status = 'FAILED') AS failed_count,
    countIf(event_type = 'CART_ABANDONED') AS cart_abandoned_count,
    countIf(event_type = 'INVENTORY_RESTOCK') AS restock_count,
    sumIf(toUInt64(greatest(quantity, 0)), event_type = 'ORDER_CREATED' AND payment_status = 'SUCCESS') AS units_sold,
    count() AS total_events
FROM pulsestream.fact_orders_live
GROUP BY minute_bucket, region, category, channel;

-- 3. 1-Minute Top SKUs Aggregation Table
CREATE TABLE IF NOT EXISTS pulsestream.agg_sku_1m
(
    minute_bucket DateTime('UTC'),
    sku_id        LowCardinality(String),
    sku_name      String,
    category      LowCardinality(String),
    gmv           Float64,
    units_sold    UInt64,
    order_count   UInt64
)
ENGINE = SummingMergeTree((gmv, units_sold, order_count))
PARTITION BY toYYYYMM(minute_bucket)
ORDER BY (minute_bucket, sku_id, sku_name, category)
TTL minute_bucket + INTERVAL 30 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS pulsestream.mv_sku_1m
TO pulsestream.agg_sku_1m
AS
SELECT
    toStartOfMinute(event_timestamp) AS minute_bucket,
    sku_id,
    sku_name,
    category,
    sumIf(gross_amount, event_type = 'ORDER_CREATED' AND payment_status = 'SUCCESS') AS gmv,
    sumIf(toUInt64(greatest(quantity, 0)), event_type = 'ORDER_CREATED' AND payment_status = 'SUCCESS') AS units_sold,
    countIf(event_type = 'ORDER_CREATED') AS order_count
FROM pulsestream.fact_orders_live
WHERE event_type = 'ORDER_CREATED'
GROUP BY minute_bucket, sku_id, sku_name, category;

-- 4. Stockout & Anomaly Alerts Table
CREATE TABLE IF NOT EXISTS pulsestream.fact_stockout_alerts
(
    alert_id          String,
    alert_type        LowCardinality(String),
    severity          LowCardinality(String),
    alert_timestamp   DateTime64(3, 'UTC'),
    sku_id            LowCardinality(String),
    sku_name          String,
    store_id          LowCardinality(String),
    region            LowCardinality(String),
    current_stock     Int32,
    reorder_threshold Int32,
    failure_rate      Float64,
    message           String
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(alert_timestamp)
ORDER BY (alert_timestamp, alert_type, sku_id, store_id)
TTL toDateTime(alert_timestamp) + INTERVAL 30 DAY;

-- 5. Current Live SKU Inventory State
CREATE TABLE IF NOT EXISTS pulsestream.fact_sku_inventory
(
    sku_id            LowCardinality(String),
    sku_name          String,
    category          LowCardinality(String),
    stock_level       Int32,
    reorder_threshold Int32,
    last_store_id     LowCardinality(String),
    last_region       LowCardinality(String),
    updated_at        DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (sku_id);

-- 6. Dead-Letter Queue Audit Table
CREATE TABLE IF NOT EXISTS pulsestream.fact_dlq_events
(
    dlq_id       String,
    ingested_at  DateTime64(3, 'UTC') DEFAULT now64(3),
    source_topic LowCardinality(String),
    error_type   LowCardinality(String),
    error_detail String,
    raw_payload  String
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(ingested_at)
ORDER BY (ingested_at, error_type, dlq_id)
TTL toDateTime(ingested_at) + INTERVAL 14 DAY;

