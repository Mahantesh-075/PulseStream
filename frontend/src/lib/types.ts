export type WindowRange = "5m" | "15m" | "1h";

export interface LiveKpis {
  gmv: number;
  order_count: number;
  orders_per_sec: number;
  events_per_sec: number;
  avg_order_value: number;
  failure_rate_pct: number;
  active_alerts: number;
  dlq_count: number;
  units_sold: number;
  total_events: number;
  pipeline_latency_ms: number;
  query_latency_ms: number;
}

export interface TimeSeriesPoint {
  timestamp: string;
  gmv: number;
  orders: number;
  failed_orders: number;
  cart_abandoned: number;
  events: number;
}

export interface RegionalMetric {
  region: string;
  gmv: number;
  orders: number;
  units_sold: number;
  failed_orders: number;
  share_pct: number;
}

export interface BreakdownMetric {
  channel?: string;
  category?: string;
  gmv: number;
  orders: number;
}

export interface TopSkuMetric {
  sku_id: string;
  sku_name: string;
  category: string;
  gmv: number;
  units_sold: number;
  order_count: number;
}

export interface RecentEventItem {
  event_id: string;
  event_type: string;
  event_timestamp: string;
  channel: string;
  store_id: string;
  region: string;
  sku_id: string;
  sku_name: string;
  category: string;
  quantity: number;
  gross_amount: number;
  payment_status: string;
  stock_level: number;
}

export interface LiveMetricsResponse {
  window: WindowRange;
  region: string;
  kpis: LiveKpis;
  time_series: TimeSeriesPoint[];
  regional_breakdown: RegionalMetric[];
  channel_breakdown: BreakdownMetric[];
  category_breakdown: BreakdownMetric[];
  top_skus: TopSkuMetric[];
  recent_events: RecentEventItem[];
}

export interface StockoutAlert {
  alert_id: string;
  alert_type: string;
  severity: string;
  alert_timestamp: string;
  sku_id: string;
  sku_name: string;
  store_id: string;
  region: string;
  current_stock: number;
  reorder_threshold: number;
  failure_rate: number;
  message: string;
}

export interface LowStockSku {
  sku_id: string;
  sku_name: string;
  category: string;
  stock_level: number;
  reorder_threshold: number;
  last_store_id: string;
  last_region: string;
  updated_at: string;
}

export interface AlertsResponse {
  alerts: StockoutAlert[];
  low_stock_skus: LowStockSku[];
  total_alerts: number;
  low_stock_count: number;
}

export interface LakehouseQueryResponse {
  columns: string[];
  rows: Record<string, unknown>[];
  row_count: number;
  execution_ms: number;
  parquet_files_count: number;
  sql: string;
  message: string | null;
  presets?: Record<string, string>;
}

export interface SystemHealthResponse {
  producer: Record<string, unknown>;
  processor: Record<string, unknown>;
  redpanda: Record<string, unknown>;
  clickhouse_rows: Record<string, number>;
  lakehouse: {
    parquet_files: number;
    total_bytes: number;
    recent_files: { key: string; size_bytes: number; last_modified: string }[];
  };
}

