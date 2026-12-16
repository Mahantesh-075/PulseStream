"use client";

import { useEffect, useState } from "react";
import { AlertCircle, AlertTriangle, RefreshCw, X } from "lucide-react";
import { getStockoutAlerts } from "@/lib/api";
import { AlertsResponse } from "@/lib/types";

interface Props {
  isOpen: boolean;
  onClose: () => void;
}

export function AlertFeedDrawer({ isOpen, onClose }: Props) {
  const [data, setData] = useState<AlertsResponse | null>(null);
  const [loading, setLoading] = useState(false);

  const fetchAlerts = async () => {
    try {
      setLoading(true);
      const res = await getStockoutAlerts(50);
      setData(res);
    } catch {
      // Keep previous data on transient errors
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    if (isOpen) {
      fetchAlerts();
      const interval = setInterval(fetchAlerts, 3000);
      return () => clearInterval(interval);
    }
  }, [isOpen]);

  if (!isOpen) return null;

  return (
    <div className="fixed inset-0 z-50 flex justify-end bg-black/60 backdrop-blur-sm">
      <div className="flex h-full w-full max-w-xl flex-col border-l border-slate-800 bg-[#090f1d] p-6 shadow-2xl">
        <div className="flex items-center justify-between border-b border-slate-800 pb-4">
          <div className="flex items-center gap-2.5">
            <div className="rounded-lg bg-amber-500/10 p-2 text-amber-400">
              <AlertTriangle className="h-5 w-5" />
            </div>
            <div>
              <h2 className="text-base font-semibold text-white">
                Live Inventory & Failure Alerts
              </h2>
              <p className="text-xs text-slate-400">
                Auto-triggered by Bytewax stateful stream tracker
              </p>
            </div>
          </div>
          <div className="flex items-center gap-2">
            <button
              type="button"
              onClick={fetchAlerts}
              className="rounded-lg border border-slate-800 p-2 text-slate-400 hover:bg-slate-800 hover:text-white"
            >
              <RefreshCw className={`h-4 w-4 ${loading ? "animate-spin" : ""}`} />
            </button>
            <button
              type="button"
              onClick={onClose}
              className="rounded-lg border border-slate-800 p-2 text-slate-400 hover:bg-slate-800 hover:text-white"
            >
              <X className="h-4 w-4" />
            </button>
          </div>
        </div>

        {/* Low Stock Watchlist */}
        <div className="mt-4">
          <h3 className="mb-2 text-xs font-semibold uppercase tracking-wider text-slate-400">
            Critical SKU Depletion Watchlist (&lt; 10 units)
          </h3>
          <div className="flex flex-wrap gap-2">
            {(data?.low_stock_skus || []).slice(0, 8).map((sku) => (
              <span
                key={sku.sku_id}
                className="inline-flex items-center gap-1.5 rounded-md border border-rose-500/30 bg-rose-500/10 px-2.5 py-1 text-xs text-rose-300"
              >
                <span className="font-medium">{sku.sku_id}</span>
                <span className="font-semibold text-rose-200">
                  {sku.stock_level} left
                </span>
              </span>
            ))}
            {(!data?.low_stock_skus || data.low_stock_skus.length === 0) && (
              <span className="text-xs text-slate-500">
                All SKUs above safety stock threshold.
              </span>
            )}
          </div>
        </div>

        {/* Stream Alerts Timeline */}
        <div className="mt-6 flex-1 overflow-y-auto">
          <h3 className="mb-3 text-xs font-semibold uppercase tracking-wider text-slate-400">
            Recent Alert Events
          </h3>
          <div className="space-y-3">
            {(!data?.alerts || data.alerts.length === 0) ? (
              <div className="py-12 text-center text-sm text-slate-500">
                No active stockout or failure alerts detected.
              </div>
            ) : (
              data.alerts.map((alert) => (
                <div
                  key={alert.alert_id}
                  className="rounded-lg border border-slate-800/80 bg-slate-900/60 p-3.5 transition-colors hover:border-slate-700"
                >
                  <div className="flex items-center justify-between text-xs">
                    <span
                      className={`inline-flex items-center gap-1 rounded px-2 py-0.5 text-[11px] font-semibold ${
                        alert.severity === "CRITICAL"
                          ? "bg-rose-500/20 text-rose-300"
                          : "bg-amber-500/20 text-amber-300"
                      }`}
                    >
                      <AlertCircle className="h-3 w-3" />
                      {alert.alert_type} ({alert.severity})
                    </span>
                    <span className="text-slate-400 tabular-nums">
                      {new Date(alert.alert_timestamp).toLocaleTimeString()}
                    </span>
                  </div>
                  <p className="mt-2 text-xs font-medium text-slate-200">
                    {alert.message}
                  </p>
                  <div className="mt-2 flex items-center gap-4 text-[11px] text-slate-400 tabular-nums">
                    <span>Store: {alert.store_id}</span>
                    <span>Region: {alert.region}</span>
                    <span>Stock: {alert.current_stock}</span>
                  </div>
                </div>
              ))
            )}
          </div>
        </div>
      </div>
    </div>
  );
}

