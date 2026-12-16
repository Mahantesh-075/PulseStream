"use client";

import { Activity, AlertTriangle, DollarSign, Gauge } from "lucide-react";
import { LiveKpis, WindowRange } from "@/lib/types";

interface KpiCardsProps {
  kpis: LiveKpis | null;
  windowRange: WindowRange;
  onOpenAlerts: () => void;
}

function formatCurrency(val: number): string {
  return new Intl.NumberFormat("en-US", {
    style: "currency",
    currency: "USD",
    maximumFractionDigits: 0,
  }).format(val);
}

export function KpiCards({ kpis, windowRange, onOpenAlerts }: KpiCardsProps) {
  const gmv = kpis?.gmv ?? 0;
  const orders = kpis?.order_count ?? 0;
  const aov = kpis?.avg_order_value ?? 0;
  const eps = kpis?.events_per_sec ?? 0;
  const ops = kpis?.orders_per_sec ?? 0;
  const dlq = kpis?.dlq_count ?? 0;
  const alerts = kpis?.active_alerts ?? 0;
  const failRate = kpis?.failure_rate_pct ?? 0;
  const pipeLatency = kpis?.pipeline_latency_ms ?? 0;
  const queryLatency = kpis?.query_latency_ms ?? 0;

  return (
    <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4">
      {/* Card 1: Live Revenue */}
      <div className="h-[132px] rounded-xl border border-slate-800/80 bg-[#0d1424] p-5 shadow-lg shadow-black/20 flex flex-col justify-between">
        <div className="flex items-center justify-between">
          <span className="text-xs font-medium uppercase tracking-wider text-slate-400">
            Live Revenue ({windowRange})
          </span>
          <span className="rounded-lg bg-emerald-500/10 p-2 text-emerald-400">
            <DollarSign className="h-4 w-4" />
          </span>
        </div>
        <div className="text-2xl font-semibold tracking-tight text-white tabular-nums">
          {formatCurrency(gmv)}
        </div>
        <div className="flex items-center justify-between text-xs text-slate-400 tabular-nums">
          <span>{orders.toLocaleString()} orders</span>
          <span>AOV ${aov.toFixed(2)}</span>
        </div>
      </div>

      {/* Card 2: Events / Sec */}
      <div className="h-[132px] rounded-xl border border-slate-800/80 bg-[#0d1424] p-5 shadow-lg shadow-black/20 flex flex-col justify-between">
        <div className="flex items-center justify-between">
          <span className="text-xs font-medium uppercase tracking-wider text-slate-400">
            Throughput (Events/Sec)
          </span>
          <span className="rounded-lg bg-cyan-500/10 p-2 text-cyan-400">
            <Activity className="h-4 w-4" />
          </span>
        </div>
        <div className="flex items-baseline gap-2">
          <span className="text-2xl font-semibold tracking-tight text-white tabular-nums">
            {eps.toFixed(1)}
          </span>
          <span className="text-xs text-cyan-400 tabular-nums">
            ({ops.toFixed(1)} orders/s)
          </span>
        </div>
        <div className="flex items-center justify-between text-xs text-slate-400 tabular-nums">
          <span>{kpis?.total_events.toLocaleString() ?? 0} total events</span>
          <span className={dlq > 0 ? "text-amber-400" : "text-slate-400"}>
            DLQ: {dlq}
          </span>
        </div>
      </div>

      {/* Card 3: Active Stockout Alerts */}
      <button
        type="button"
        onClick={onOpenAlerts}
        className="h-[132px] text-left rounded-xl border border-slate-800/80 bg-[#0d1424] p-5 shadow-lg shadow-black/20 flex flex-col justify-between transition-colors hover:border-amber-500/50"
      >
        <div className="flex items-center justify-between w-full">
          <span className="text-xs font-medium uppercase tracking-wider text-slate-400">
            Active Stockout Alerts
          </span>
          <span
            className={`rounded-lg p-2 ${
              alerts > 0
                ? "bg-amber-500/15 text-amber-400"
                : "bg-slate-800 text-slate-400"
            }`}
          >
            <AlertTriangle className="h-4 w-4" />
          </span>
        </div>
        <div className="flex items-baseline gap-2">
          <span className="text-2xl font-semibold tracking-tight text-white tabular-nums">
            {alerts}
          </span>
          <span className="text-xs text-amber-400">Last 15m</span>
        </div>
        <div className="flex items-center justify-between w-full text-xs text-slate-400 tabular-nums">
          <span>Fail rate: {failRate.toFixed(2)}%</span>
          <span className="text-cyan-400">View Feed →</span>
        </div>
      </button>

      {/* Card 4: End-to-End Pipeline Latency */}
      <div className="h-[132px] rounded-xl border border-slate-800/80 bg-[#0d1424] p-5 shadow-lg shadow-black/20 flex flex-col justify-between">
        <div className="flex items-center justify-between">
          <span className="text-xs font-medium uppercase tracking-wider text-slate-400">
            Pipeline Latency (P95)
          </span>
          <span className="rounded-lg bg-violet-500/10 p-2 text-violet-400">
            <Gauge className="h-4 w-4" />
          </span>
        </div>
        <div className="flex items-baseline gap-2">
          <span
            className={`text-2xl font-semibold tracking-tight tabular-nums ${
              pipeLatency <= 2000 ? "text-emerald-400" : "text-amber-400"
            }`}
          >
            {pipeLatency.toFixed(0)} ms
          </span>
          <span className="text-xs text-slate-400">SLA &lt; 2,000 ms</span>
        </div>
        <div className="flex items-center justify-between text-xs text-slate-400 tabular-nums">
          <span>ClickHouse OLAP: {queryLatency.toFixed(1)} ms</span>
          <span className="text-emerald-400">Sub-second</span>
        </div>
      </div>
    </div>
  );
}

