import {
  AlertsResponse,
  LakehouseQueryResponse,
  LiveMetricsResponse,
  SystemHealthResponse,
  WindowRange,
} from "./types";

const API_BASE =
  process.env.NEXT_PUBLIC_API_URL?.replace(/\/$/, "") || "http://localhost:8000";

async function fetchJson<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(`${API_BASE}${path}`, {
    cache: "no-store",
    ...init,
  });
  if (!res.ok) {
    const text = await res.text();
    throw new Error(`HTTP ${res.status}: ${text}`);
  }
  return res.json() as Promise<T>;
}

export function getLiveMetrics(
  window: WindowRange,
  region: string
): Promise<LiveMetricsResponse> {
  const params = new URLSearchParams({ window });
  if (region && region !== "ALL") {
    params.set("region", region);
  }
  return fetchJson<LiveMetricsResponse>(`/api/v1/metrics/live?${params.toString()}`);
}

export function getStockoutAlerts(limit = 40): Promise<AlertsResponse> {
  return fetchJson<AlertsResponse>(`/api/v1/alerts/stockouts?limit=${limit}`);
}

export function runLakehouseQuery(
  sql?: string,
  preset?: string
): Promise<LakehouseQueryResponse> {
  return fetchJson<LakehouseQueryResponse>("/api/v1/lakehouse/historical", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ sql: sql || null, preset: preset || "category_summary" }),
  });
}

export function getSystemHealth(): Promise<SystemHealthResponse> {
  return fetchJson<SystemHealthResponse>("/api/v1/system/health");
}

export function toggleBurstMode(burst?: boolean): Promise<{ burst_mode: boolean; target_eps: number }> {
  return fetchJson<{ burst_mode: boolean; target_eps: number }>("/api/v1/system/burst", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(burst === undefined ? {} : { burst }),
  });
}

