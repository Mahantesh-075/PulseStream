"use client";

import { BreakdownMetric, RegionalMetric } from "@/lib/types";

interface Props {
  regional: RegionalMetric[];
  channels: BreakdownMetric[];
  categories: BreakdownMetric[];
  selectedRegion: string;
  onSelectRegion: (region: string) => void;
}

export function RegionalAndChannelBreakdown({
  regional,
  channels,
  categories,
  selectedRegion,
  onSelectRegion,
}: Props) {
  const totalChannelGmv =
    channels.reduce((acc, c) => acc + c.gmv, 0) || 1;
  const totalCategoryGmv =
    categories.reduce((acc, c) => acc + c.gmv, 0) || 1;

  return (
    <div className="grid grid-cols-1 gap-4 lg:grid-cols-3">
      {/* Regional Sales Breakdown */}
      <div className="lg:col-span-2 rounded-xl border border-slate-800/80 bg-[#0d1424] p-5 shadow-lg shadow-black/20">
        <div className="mb-4 flex items-center justify-between">
          <div>
            <h2 className="text-sm font-semibold text-white">
              Regional Sales Breakdown
            </h2>
            <p className="text-xs text-slate-400">
              Click a region row to filter live metrics
            </p>
          </div>
          {selectedRegion !== "ALL" && (
            <button
              type="button"
              onClick={() => onSelectRegion("ALL")}
              className="rounded-md border border-cyan-500/40 bg-cyan-500/10 px-2.5 py-1 text-xs text-cyan-300 hover:bg-cyan-500/20"
            >
              Clear Filter ({selectedRegion})
            </button>
          )}
        </div>

        <div className="space-y-2.5 min-h-[220px]">
          {regional.length === 0 ? (
            <div className="flex h-[200px] items-center justify-center text-sm text-slate-500">
              Waiting for regional sales data...
            </div>
          ) : (
            regional.map((r) => {
              const active = selectedRegion === r.region;
              return (
                <button
                  key={r.region}
                  type="button"
                  onClick={() =>
                    onSelectRegion(active ? "ALL" : r.region)
                  }
                  className={`w-full rounded-lg border px-3 py-2 text-left transition-colors ${
                    active
                      ? "border-cyan-500/60 bg-cyan-500/10"
                      : "border-slate-800/70 bg-slate-900/40 hover:border-slate-700"
                  }`}
                >
                  <div className="flex items-center justify-between text-xs">
                    <span className="font-medium text-slate-100">
                      {r.region}
                    </span>
                    <div className="flex items-center gap-4 tabular-nums">
                      <span className="text-slate-400">
                        {r.orders.toLocaleString()} orders
                      </span>
                      <span className="font-semibold text-emerald-400">
                        ${r.gmv.toLocaleString(undefined, { maximumFractionDigits: 0 })}
                      </span>
                      <span className="w-10 text-right text-slate-400">
                        {r.share_pct}%
                      </span>
                    </div>
                  </div>
                  <div className="mt-1.5 h-1.5 w-full overflow-hidden rounded-full bg-slate-800">
                    <div
                      className="h-full rounded-full bg-gradient-to-r from-cyan-400 to-emerald-400 transition-all duration-300"
                      style={{ width: `${Math.min(100, r.share_pct)}%` }}
                    />
                  </div>
                </button>
              );
            })
          )}
        </div>
      </div>

      {/* Channel & Category Mix */}
      <div className="rounded-xl border border-slate-800/80 bg-[#0d1424] p-5 shadow-lg shadow-black/20 flex flex-col justify-between gap-5">
        <div>
          <h2 className="text-sm font-semibold text-white mb-3">
            Channel Mix
          </h2>
          <div className="space-y-2.5">
            {channels.map((ch) => {
              const pct = Math.round((ch.gmv / totalChannelGmv) * 100);
              return (
                <div key={ch.channel} className="space-y-1">
                  <div className="flex justify-between text-xs tabular-nums">
                    <span className="text-slate-300 font-medium">{ch.channel}</span>
                    <span className="text-slate-400">
                      ${ch.gmv.toLocaleString(undefined, { maximumFractionDigits: 0 })} ({pct}%)
                    </span>
                  </div>
                  <div className="h-1.5 w-full rounded-full bg-slate-800">
                    <div
                      className="h-full rounded-full bg-violet-500"
                      style={{ width: `${pct}%` }}
                    />
                  </div>
                </div>
              );
            })}
          </div>
        </div>

        <div className="border-t border-slate-800/80 pt-4">
          <h2 className="text-sm font-semibold text-white mb-3">
            Category Share
          </h2>
          <div className="space-y-2.5">
            {categories.map((cat) => {
              const pct = Math.round((cat.gmv / totalCategoryGmv) * 100);
              return (
                <div key={cat.category} className="space-y-1">
                  <div className="flex justify-between text-xs tabular-nums">
                    <span className="text-slate-300 font-medium">{cat.category}</span>
                    <span className="text-slate-400">
                      ${cat.gmv.toLocaleString(undefined, { maximumFractionDigits: 0 })} ({pct}%)
                    </span>
                  </div>
                  <div className="h-1.5 w-full rounded-full bg-slate-800">
                    <div
                      className="h-full rounded-full bg-cyan-400"
                      style={{ width: `${pct}%` }}
                    />
                  </div>
                </div>
              );
            })}
          </div>
        </div>
      </div>
    </div>
  );
}

