"use client";

import { useEffect, useState } from "react";
import { Database, FileText, Play, RefreshCw } from "lucide-react";
import { runLakehouseQuery } from "@/lib/api";
import { LakehouseQueryResponse } from "@/lib/types";

export function LakehouseExplorer() {
  const [selectedPreset, setSelectedPreset] = useState("category_summary");
  const [customSql, setCustomSql] = useState("");
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [result, setResult] = useState<LakehouseQueryResponse | null>(null);

  const execute = async (sql?: string, presetKey?: string) => {
    try {
      setLoading(true);
      setError(null);
      const res = await runLakehouseQuery(sql, presetKey);
      setResult(res);
      if (res.sql && !sql) {
        setCustomSql(res.sql);
      }
    } catch (err: unknown) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    execute(undefined, "category_summary");
  }, []);

  const handlePresetChange = (key: string) => {
    setSelectedPreset(key);
    if (result?.presets?.[key]) {
      setCustomSql(result.presets[key]);
      execute(result.presets[key], key);
    } else {
      execute(undefined, key);
    }
  };

  return (
    <div className="space-y-4 rounded-xl border border-slate-800/80 bg-[#0d1424] p-5 shadow-lg shadow-black/20">
      <div className="flex flex-col justify-between gap-3 sm:flex-row sm:items-center">
        <div>
          <div className="flex items-center gap-2">
            <Database className="h-5 w-5 text-amber-400" />
            <h2 className="text-base font-semibold text-white">
              DuckDB Lakehouse Cold Tier Explorer
            </h2>
          </div>
          <p className="text-xs text-slate-400">
            Ad-hoc SQL querying over partitioned Parquet files flushed to MinIO (<code className="text-amber-300">s3://pulsestream-lakehouse/</code>)
          </p>
        </div>

        <div className="flex items-center gap-2">
          <select
            value={selectedPreset}
            onChange={(e) => handlePresetChange(e.target.value)}
            className="rounded-lg border border-slate-700 bg-slate-900 px-3 py-1.5 text-xs text-slate-200 focus:border-cyan-500 focus:outline-none"
          >
            <option value="category_summary">Preset: Category & Channel Summary</option>
            <option value="regional_performance">Preset: Regional Performance</option>
            <option value="top_skus_historical">Preset: Historical Top SKUs</option>
          </select>
          <button
            type="button"
            onClick={() => execute(customSql)}
            disabled={loading}
            className="flex items-center gap-1.5 rounded-lg bg-cyan-500 px-3 py-1.5 text-xs font-semibold text-slate-950 transition-colors hover:bg-cyan-400 disabled:opacity-50"
          >
            {loading ? (
              <RefreshCw className="h-3.5 w-3.5 animate-spin" />
            ) : (
              <Play className="h-3.5 w-3.5 fill-current" />
            )}
            Run SQL
          </button>
        </div>
      </div>

      {/* SQL Editor Area */}
      <div className="rounded-lg border border-slate-800 bg-slate-950/80 p-3">
        <textarea
          rows={5}
          value={customSql}
          onChange={(e) => setCustomSql(e.target.value)}
          className="w-full resize-y bg-transparent font-mono text-xs text-slate-200 placeholder-slate-600 focus:outline-none"
          placeholder="SELECT * FROM orders_historical LIMIT 20"
        />
      </div>

      {/* Status Bar */}
      <div className="flex items-center justify-between text-xs text-slate-400 tabular-nums">
        <div className="flex items-center gap-4">
          <span className="flex items-center gap-1.5">
            <FileText className="h-3.5 w-3.5 text-cyan-400" />
            Parquet Files: {result?.parquet_files_count ?? 0}
          </span>
          <span>Rows Returned: {result?.row_count ?? 0}</span>
        </div>
        <span>Execution: {result?.execution_ms ?? 0} ms</span>
      </div>

      {error && (
        <div className="rounded-lg border border-rose-500/40 bg-rose-500/10 p-3 text-xs text-rose-300">
          {error}
        </div>
      )}

      {result?.message && (
        <div className="rounded-lg border border-amber-500/40 bg-amber-500/10 p-3 text-xs text-amber-300">
          {result.message}
        </div>
      )}

      {/* Query Results Table */}
      <div className="max-h-[360px] overflow-auto rounded-lg border border-slate-800/80 bg-slate-950/40">
        <table className="w-full text-left text-xs">
          <thead className="sticky top-0 bg-slate-900 border-b border-slate-800 text-slate-300">
            <tr>
              {(result?.columns || []).map((col) => (
                <th key={col} className="px-3 py-2 font-medium">
                  {col}
                </th>
              ))}
            </tr>
          </thead>
          <tbody className="divide-y divide-slate-800/60 tabular-nums">
            {(!result?.rows || result.rows.length === 0) ? (
              <tr>
                <td
                  colSpan={result?.columns.length || 1}
                  className="py-8 text-center text-slate-500"
                >
                  No rows returned.
                </td>
              </tr>
            ) : (
              result.rows.map((row, idx) => (
                <tr key={idx} className="hover:bg-slate-900/40">
                  {result.columns.map((col) => {
                    const val = row[col];
                    return (
                      <td key={col} className="px-3 py-2 text-slate-300 whitespace-nowrap">
                        {val === null || val === undefined ? (
                          <span className="text-slate-600">NULL</span>
                        ) : typeof val === "number" ? (
                          val.toLocaleString()
                        ) : (
                          String(val)
                        )}
                      </td>
                    );
                  })}
                </tr>
              ))
            )}
          </tbody>
        </table>
      </div>
    </div>
  );
}

