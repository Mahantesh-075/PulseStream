"use client";

import { useEffect, useState } from "react";
import {
  Activity,
  AlertTriangle,
  Cpu,
  Database,
  Flame,
  Layers,
  Radio,
  RefreshCw,
  Server,
  Zap,
} from "lucide-react";
import { AlertFeedDrawer } from "@/components/AlertFeedDrawer";
import { KpiCards } from "@/components/KpiCards";
import { LakehouseExplorer } from "@/components/LakehouseExplorer";
import { RegionalAndChannelBreakdown } from "@/components/RegionalAndChannelBreakdown";
import { RevenueChart } from "@/components/RevenueChart";
import { TopSkusAndFeed } from "@/components/TopSkusAndFeed";
import { getLiveMetrics, getSystemHealth, toggleBurstMode } from "@/lib/api";
import { LiveMetricsResponse, SystemHealthResponse, WindowRange } from "@/lib/types";

export default function Dashboard() {
  const [activeTab, setActiveTab] = useState<"live" | "lakehouse" | "health">("live");
  const [windowRange, setWindowRange] = useState<WindowRange>("5m");
  const [selectedRegion, setSelectedRegion] = useState<string>("ALL");
  const [isAlertsOpen, setIsAlertsOpen] = useState(false);

  const [metrics, setMetrics] = useState<LiveMetricsResponse | null>(null);
  const [health, setHealth] = useState<SystemHealthResponse | null>(null);
  const [isOnline, setIsOnline] = useState(true);
  const [consecutiveFailures, setConsecutiveFailures] = useState(0);
  const [burstMode, setBurstMode] = useState(false);
  const [burstLoading, setBurstLoading] = useState(false);

  useEffect(() => {
    let isMounted = true;

    const pollLiveMetrics = async () => {
      try {
        const res = await getLiveMetrics(windowRange, selectedRegion);
        if (isMounted) {
          setMetrics(res);
          setIsOnline(true);
          setConsecutiveFailures(0);
        }
      } catch {
        if (isMounted) {
          setConsecutiveFailures((prev) => {
            const next = prev + 1;
            if (next >= 2) setIsOnline(false);
            return next;
          });
        }
      }
    };

    pollLiveMetrics();
    const interval = setInterval(pollLiveMetrics, 2000);
    return () => {
      isMounted = false;
      clearInterval(interval);
    };
  }, [windowRange, selectedRegion]);

  useEffect(() => {
    if (activeTab === "health") {
      getSystemHealth()
        .then(setHealth)
        .catch(() => {});
    }
  }, [activeTab]);

  const handleBurstToggle = async () => {
    try {
      setBurstLoading(true);
      const res = await toggleBurstMode(!burstMode);
      setBurstMode(res.burst_mode);
    } catch {
      // transient network fail
    } finally {
      setBurstLoading(false);
    }
  };

  return (
    <div className="min-h-screen bg-[#070b14] text-slate-100">
      {/* Top Header */}
      <header className="sticky top-0 z-40 border-b border-slate-800/80 bg-[#090f1d]/90 backdrop-blur-md">
        <div className="mx-auto flex max-w-7xl items-center justify-between px-4 py-3 sm:px-6">
          <div className="flex items-center gap-3">
            <div className="flex h-9 w-9 items-center justify-center rounded-lg bg-gradient-to-br from-cyan-400 to-blue-600 shadow-lg shadow-cyan-500/20">
              <Zap className="h-5 w-5 text-slate-950 font-bold" />
            </div>
            <div>
              <div className="flex items-center gap-2">
                <h1 className="text-base font-bold tracking-tight text-white">
                  PulseStream
                </h1>
                <span className="rounded bg-cyan-500/10 px-1.5 py-0.5 text-[10px] font-semibold text-cyan-400 border border-cyan-500/20">
                  v1.0 LIVE
                </span>
              </div>
              <p className="text-[11px] text-slate-400">
                Sub-Second Omnichannel Streaming Analytics & Lakehouse
              </p>
            </div>
          </div>

          {/* Right Header Controls */}
          <div className="flex items-center gap-3">
            {/* Online / Reconnecting Badge */}
            <div
              className={`flex items-center gap-1.5 rounded-full px-2.5 py-1 text-xs font-medium border ${
                isOnline
                  ? "border-emerald-500/30 bg-emerald-500/10 text-emerald-400"
                  : "border-rose-500/40 bg-rose-500/10 text-rose-300 animate-pulse"
              }`}
            >
              <span
                className={`h-2 w-2 rounded-full ${
                  isOnline ? "bg-emerald-400 animate-ping" : "bg-rose-400"
                }`}
              />
              {isOnline ? "Streaming Active" : "Reconnecting..."}
            </div>

            {/* Traffic Burst Mode Toggle */}
            <button
              type="button"
              onClick={handleBurstToggle}
              disabled={burstLoading}
              className={`flex items-center gap-1.5 rounded-lg border px-3 py-1.5 text-xs font-semibold transition-all ${
                burstMode
                  ? "border-amber-500/60 bg-amber-500/20 text-amber-300 shadow-md shadow-amber-500/20"
                  : "border-slate-800 bg-slate-900/80 text-slate-400 hover:text-slate-200"
              }`}
            >
              <Flame className={`h-3.5 w-3.5 ${burstMode ? "text-amber-400" : ""}`} />
              {burstLoading
                ? "Switching..."
                : burstMode
                ? "10x Burst Active"
                : "Simulate 10x Spike"}
            </button>

            {/* Alert Drawer Trigger */}
            <button
              type="button"
              onClick={() => setIsAlertsOpen(true)}
              className="relative rounded-lg border border-slate-800 bg-slate-900/80 p-2 text-slate-300 hover:bg-slate-800 hover:text-white"
            >
              <AlertTriangle className="h-4 w-4 text-amber-400" />
              {(metrics?.kpis.active_alerts ?? 0) > 0 && (
                <span className="absolute -top-1 -right-1 flex h-4 w-4 items-center justify-center rounded-full bg-rose-500 text-[10px] font-bold text-white">
                  {metrics?.kpis.active_alerts}
                </span>
              )}
            </button>
          </div>
        </div>

        {/* Navigation Tabs and Window Filter */}
        <div className="mx-auto flex max-w-7xl items-center justify-between border-t border-slate-800/60 px-4 py-2 sm:px-6">
          <div className="flex items-center gap-2">
            <button
              type="button"
              onClick={() => setActiveTab("live")}
              className={`flex items-center gap-1.5 rounded-md px-3 py-1.5 text-xs font-semibold transition-colors ${
                activeTab === "live"
                  ? "bg-cyan-500/15 text-cyan-300 border border-cyan-500/30"
                  : "text-slate-400 hover:text-slate-200"
              }`}
            >
              <Radio className="h-3.5 w-3.5" />
              Live Operations
            </button>
            <button
              type="button"
              onClick={() => setActiveTab("lakehouse")}
              className={`flex items-center gap-1.5 rounded-md px-3 py-1.5 text-xs font-semibold transition-colors ${
                activeTab === "lakehouse"
                  ? "bg-amber-500/15 text-amber-300 border border-amber-500/30"
                  : "text-slate-400 hover:text-slate-200"
              }`}
            >
              <Database className="h-3.5 w-3.5" />
              DuckDB Lakehouse Explorer
            </button>
            <button
              type="button"
              onClick={() => setActiveTab("health")}
              className={`flex items-center gap-1.5 rounded-md px-3 py-1.5 text-xs font-semibold transition-colors ${
                activeTab === "health"
                  ? "bg-violet-500/15 text-violet-300 border border-violet-500/30"
                  : "text-slate-400 hover:text-slate-200"
              }`}
            >
              <Server className="h-3.5 w-3.5" />
              System Observability
            </button>
          </div>

          {activeTab === "live" && (
            <div className="flex items-center gap-1 rounded-lg border border-slate-800 bg-slate-900/60 p-0.5">
              {(["5m", "15m", "1h"] as WindowRange[]).map((w) => (
                <button
                  key={w}
                  type="button"
                  onClick={() => setWindowRange(w)}
                  className={`rounded-md px-2.5 py-1 text-xs font-medium transition-colors ${
                    windowRange === w
                      ? "bg-cyan-500 text-slate-950 font-semibold"
                      : "text-slate-400 hover:text-slate-200"
                  }`}
                >
                  {w}
                </button>
              ))}
            </div>
          )}
        </div>
      </header>

      {/* Main Content Area */}
      <main className="mx-auto max-w-7xl p-4 sm:p-6 space-y-6">
        {activeTab === "live" && (
          <>
            <KpiCards
              kpis={metrics?.kpis ?? null}
              windowRange={windowRange}
              onOpenAlerts={() => setIsAlertsOpen(true)}
            />

            <RevenueChart data={metrics?.time_series || []} />

            <RegionalAndChannelBreakdown
              regional={metrics?.regional_breakdown || []}
              channels={metrics?.channel_breakdown || []}
              categories={metrics?.category_breakdown || []}
              selectedRegion={selectedRegion}
              onSelectRegion={setSelectedRegion}
            />

            <TopSkusAndFeed
              topSkus={metrics?.top_skus || []}
              recentEvents={metrics?.recent_events || []}
            />
          </>
        )}

        {activeTab === "lakehouse" && <LakehouseExplorer />}

        {activeTab === "health" && (
          <div className="space-y-6">
            <div className="flex items-center justify-between rounded-xl border border-slate-800 bg-[#0d1424] p-5">
              <div>
                <h2 className="text-base font-semibold text-white">
                  PulseStream End-to-End Observability
                </h2>
                <p className="text-xs text-slate-400">
                  Real-time broker lag, stream worker state, ClickHouse tables, and MinIO Lakehouse storage
                </p>
              </div>
              <button
                type="button"
                onClick={() => getSystemHealth().then(setHealth)}
                className="flex items-center gap-1.5 rounded-lg border border-slate-700 bg-slate-800 px-3 py-1.5 text-xs text-slate-200 hover:bg-slate-700"
              >
                <RefreshCw className="h-3.5 w-3.5" />
                Refresh State
              </button>
            </div>

            <div className="grid grid-cols-1 gap-4 md:grid-cols-3">
              {/* Producer Info */}
              <div className="rounded-xl border border-slate-800 bg-[#0d1424] p-5">
                <div className="flex items-center gap-2 mb-3 text-cyan-400">
                  <Activity className="h-4 w-4" />
                  <h3 className="text-sm font-semibold text-white">Event Producer</h3>
                </div>
                <div className="space-y-1.5 text-xs text-slate-300">
                  <div className="flex justify-between">
                    <span className="text-slate-400">Target Rate:</span>
                    <span className="font-semibold">{String(health?.producer?.target_eps ?? "50")}/sec</span>
                  </div>
                  <div className="flex justify-between">
                    <span className="text-slate-400">Total Sent:</span>
                    <span className="font-semibold">{Number(health?.producer?.events_sent ?? 0).toLocaleString()}</span>
                  </div>
                  <div className="flex justify-between">
                    <span className="text-slate-400">Malformed Sent:</span>
                    <span className="font-semibold text-amber-400">{Number(health?.producer?.malformed_sent ?? 0).toLocaleString()}</span>
                  </div>
                  <div className="flex justify-between">
                    <span className="text-slate-400">Burst Mode:</span>
                    <span className="font-semibold">{health?.producer?.burst_mode ? "ACTIVE" : "OFF"}</span>
                  </div>
                </div>
              </div>

              {/* Stream Processor Info */}
              <div className="rounded-xl border border-slate-800 bg-[#0d1424] p-5">
                <div className="flex items-center gap-2 mb-3 text-violet-400">
                  <Cpu className="h-4 w-4" />
                  <h3 className="text-sm font-semibold text-white">Bytewax Processor</h3>
                </div>
                <div className="space-y-1.5 text-xs text-slate-300">
                  <div className="flex justify-between">
                    <span className="text-slate-400">Processed Events:</span>
                    <span className="font-semibold">{Number(health?.processor?.processed_events ?? 0).toLocaleString()}</span>
                  </div>
                  <div className="flex justify-between">
                    <span className="text-slate-400">DLQ Routed:</span>
                    <span className="font-semibold text-rose-400">{Number(health?.processor?.dlq_events ?? 0).toLocaleString()}</span>
                  </div>
                  <div className="flex justify-between">
                    <span className="text-slate-400">Stock Alerts:</span>
                    <span className="font-semibold text-amber-400">{Number(health?.processor?.alerts_emitted ?? 0).toLocaleString()}</span>
                  </div>
                  <div className="flex justify-between">
                    <span className="text-slate-400">Parquet Flushes:</span>
                    <span className="font-semibold">{Number(health?.processor?.parquet_files_written ?? 0).toLocaleString()}</span>
                  </div>
                </div>
              </div>

              {/* Redpanda Info */}
              <div className="rounded-xl border border-slate-800 bg-[#0d1424] p-5">
                <div className="flex items-center gap-2 mb-3 text-emerald-400">
                  <Layers className="h-4 w-4" />
                  <h3 className="text-sm font-semibold text-white">Redpanda Ingestion</h3>
                </div>
                <div className="space-y-1.5 text-xs text-slate-300">
                  <div className="flex justify-between">
                    <span className="text-slate-400">Topic Partitions:</span>
                    <span className="font-semibold">{String(health?.redpanda?.partitions ?? "6")}</span>
                  </div>
                  <div className="flex justify-between">
                    <span className="text-slate-400">Consumer Lag:</span>
                    <span className="font-semibold text-emerald-400">{String(health?.redpanda?.consumer_lag ?? "0")} msgs</span>
                  </div>
                  <div className="flex justify-between">
                    <span className="text-slate-400">DLQ Topic Msgs:</span>
                    <span className="font-semibold text-amber-400">{String(health?.redpanda?.dlq_topic_messages ?? "0")}</span>
                  </div>
                  <div className="flex justify-between">
                    <span className="text-slate-400">Status:</span>
                    <span className="font-semibold text-emerald-400">HEALTHY</span>
                  </div>
                </div>
              </div>
            </div>

            {/* ClickHouse & Lakehouse Storage Stats */}
            <div className="grid grid-cols-1 gap-4 md:grid-cols-2">
              <div className="rounded-xl border border-slate-800 bg-[#0d1424] p-5">
                <h3 className="text-sm font-semibold text-white mb-3">ClickHouse Hot Tables</h3>
                <div className="space-y-2 text-xs">
                  {Object.entries(health?.clickhouse_rows || {}).map(([tbl, cnt]) => (
                    <div key={tbl} className="flex justify-between border-b border-slate-800/60 pb-1.5">
                      <span className="font-mono text-slate-400">{tbl}</span>
                      <span className="font-semibold text-slate-200 tabular-nums">{cnt.toLocaleString()} rows</span>
                    </div>
                  ))}
                </div>
              </div>

              <div className="rounded-xl border border-slate-800 bg-[#0d1424] p-5">
                <h3 className="text-sm font-semibold text-white mb-3">MinIO Lakehouse Parquet Files</h3>
                <div className="space-y-2 text-xs">
                  <div className="flex justify-between border-b border-slate-800/60 pb-1.5">
                    <span className="text-slate-400">Bucket:</span>
                    <span className="font-mono text-amber-300">s3://pulsestream-lakehouse</span>
                  </div>
                  <div className="flex justify-between border-b border-slate-800/60 pb-1.5">
                    <span className="text-slate-400">Total Files:</span>
                    <span className="font-semibold text-slate-200 tabular-nums">{health?.lakehouse?.parquet_files ?? 0}</span>
                  </div>
                  <div className="flex justify-between border-b border-slate-800/60 pb-1.5">
                    <span className="text-slate-400">Total Volume:</span>
                    <span className="font-semibold text-slate-200 tabular-nums">
                      {(((health?.lakehouse?.total_bytes ?? 0) / 1024) / 1024).toFixed(2)} MB
                    </span>
                  </div>
                </div>
              </div>
            </div>
          </div>
        )}
      </main>

      <AlertFeedDrawer isOpen={isAlertsOpen} onClose={() => setIsAlertsOpen(false)} />
    </div>
  );
}

