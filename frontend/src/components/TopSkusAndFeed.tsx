"use client";

import { RecentEventItem, TopSkuMetric } from "@/lib/types";

interface Props {
  topSkus: TopSkuMetric[];
  recentEvents: RecentEventItem[];
}

export function TopSkusAndFeed({ topSkus, recentEvents }: Props) {
  return (
    <div className="grid grid-cols-1 gap-4 xl:grid-cols-2">
      {/* Top Performing SKUs */}
      <div className="rounded-xl border border-slate-800/80 bg-[#0d1424] p-5 shadow-lg shadow-black/20">
        <div className="mb-3 flex items-center justify-between">
          <h2 className="text-sm font-semibold text-white">Top Performing SKUs</h2>
          <span className="text-xs text-slate-400">ClickHouse 1m Rollup</span>
        </div>
        <div className="overflow-x-auto">
          <table className="w-full text-left text-xs">
            <thead>
              <tr className="border-b border-slate-800 text-slate-400">
                <th className="pb-2 font-medium">SKU</th>
                <th className="pb-2 font-medium">Category</th>
                <th className="pb-2 font-medium text-right">Units</th>
                <th className="pb-2 font-medium text-right">GMV</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/60 tabular-nums">
              {topSkus.length === 0 ? (
                <tr>
                  <td colSpan={4} className="py-8 text-center text-slate-500">
                    No SKU metrics yet...
                  </td>
                </tr>
              ) : (
                topSkus.map((sku) => (
                  <tr key={sku.sku_id} className="hover:bg-slate-900/40">
                    <td className="py-2.5 pr-3">
                      <div className="font-medium text-slate-100">{sku.sku_name}</div>
                      <div className="text-[11px] text-slate-500">{sku.sku_id}</div>
                    </td>
                    <td className="py-2.5 text-slate-300">{sku.category}</td>
                    <td className="py-2.5 text-right text-slate-300">
                      {sku.units_sold.toLocaleString()}
                    </td>
                    <td className="py-2.5 text-right font-semibold text-emerald-400">
                      ${sku.gmv.toLocaleString(undefined, { maximumFractionDigits: 0 })}
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </div>

      {/* Live Event Feed */}
      <div className="rounded-xl border border-slate-800/80 bg-[#0d1424] p-5 shadow-lg shadow-black/20">
        <div className="mb-3 flex items-center justify-between">
          <h2 className="text-sm font-semibold text-white">Live Event Stream</h2>
          <span className="text-xs text-slate-400">Latest 12 ingested events</span>
        </div>
        <div className="overflow-x-auto">
          <table className="w-full text-left text-xs">
            <thead>
              <tr className="border-b border-slate-800 text-slate-400">
                <th className="pb-2 font-medium">Type</th>
                <th className="pb-2 font-medium">Store / SKU</th>
                <th className="pb-2 font-medium">Status</th>
                <th className="pb-2 font-medium text-right">Stock</th>
                <th className="pb-2 font-medium text-right">Amount</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/60 tabular-nums">
              {recentEvents.length === 0 ? (
                <tr>
                  <td colSpan={5} className="py-8 text-center text-slate-500">
                    Waiting for live event stream...
                  </td>
                </tr>
              ) : (
                recentEvents.map((ev) => (
                  <tr key={ev.event_id} className="hover:bg-slate-900/40">
                    <td className="py-2 pr-2">
                      <span
                        className={`inline-block rounded px-1.5 py-0.5 text-[10px] font-medium ${
                          ev.event_type === "ORDER_CREATED"
                            ? "bg-cyan-500/15 text-cyan-300"
                            : ev.event_type === "INVENTORY_RESTOCK"
                            ? "bg-emerald-500/15 text-emerald-300"
                            : "bg-slate-700/60 text-slate-300"
                        }`}
                      >
                        {ev.event_type.replace("_", " ")}
                      </span>
                    </td>
                    <td className="py-2 pr-2">
                      <div className="text-slate-200">{ev.sku_id}</div>
                      <div className="text-[11px] text-slate-500">
                        {ev.store_id} · {ev.channel}
                      </div>
                    </td>
                    <td className="py-2 pr-2">
                      <span
                        className={`text-[11px] font-medium ${
                          ev.payment_status === "SUCCESS"
                            ? "text-emerald-400"
                            : ev.payment_status === "FAILED"
                            ? "text-rose-400"
                            : "text-amber-400"
                        }`}
                      >
                        {ev.payment_status}
                      </span>
                    </td>
                    <td
                      className={`py-2 text-right font-medium ${
                        ev.stock_level < 10 ? "text-amber-400" : "text-slate-300"
                      }`}
                    >
                      {ev.stock_level}
                    </td>
                    <td className="py-2 text-right font-medium text-slate-100">
                      ${ev.gross_amount.toFixed(2)}
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </div>
    </div>
  );
}

