import { computeCacheHitPct } from "../Charts";
import { summarizeCacheStats } from "../../lib/cacheSummary";
import { fmtBytes, fmtNum, fmtPct, statePillTone } from "../../lib/format";
import type { CacheStats, CacheStatsResponse } from "../../types";

interface CacheSummaryCardProps {
  cache: CacheStatsResponse | null;
}

export function CacheSummaryCard({ cache }: CacheSummaryCardProps) {
  const coord = cache?.coordinator ?? null;
  const workerEntries = Object.entries(cache?.workers ?? {});
  const summary = summarizeCacheStats(cache);

  return (
    <div id="cluster-cache-card" className="nb-card">
      <div className="nb-card-head flex-wrap">
        <div className="min-w-0">
          <div className="text-[13px] font-bold">Object Cache</div>
          <div className="text-[11.5px]" style={{ color: "var(--ink-3)" }}>
            Two-tier L1 RAM &amp; L2 disk cache counters across coordinator and workers
          </div>
        </div>
        <div className="flex shrink-0 items-center gap-1.5">
          {summary.hitPct != null && <span className="pill ok">{fmtPct(summary.hitPct)} hit</span>}
          <span className={`pill ${statePillTone(coord?.startup_mode ?? "")}`}>
            {summary.activeNodes > 0
              ? `${fmtNum(summary.activeNodes)} active ${summary.activeNodes === 1 ? "node" : "nodes"}`
              : "Disabled"}
          </span>
        </div>
      </div>

      {summary.activeNodes === 0 ? (
        <div className="px-4 py-5 text-[12px]" style={{ color: "var(--ink-3)" }}>
          Object cache is currently disabled. Start nodes with <code>--scratch-dir</code> or{" "}
          <code>--cache-dir</code> to enable L1/L2 remote-object caching.
        </div>
      ) : (
        <div className="flex flex-col gap-3 p-4">
          {/* Aggregate Counters */}
          <div className="grid grid-cols-2 gap-2.5 lg:grid-cols-4">
            <div className="rounded p-2.5" style={{ background: "var(--surface-subtle)" }}>
              <div className="mono text-[10.5px] uppercase" style={{ color: "var(--ink-3)" }}>
                Hit Ratio
              </div>
              <div className="mono mt-0.5 text-[17px] font-extrabold">
                {summary.hitPct != null ? fmtPct(summary.hitPct) : "—"}
              </div>
              <div className="mono text-[11px]" style={{ color: "var(--ink-3)" }}>
                L1 {fmtNum(summary.l1Hits)} · L2 {fmtNum(summary.l2Hits)} · Miss {fmtNum(summary.l2Misses)}
              </div>
            </div>

            <div className="rounded p-2.5" style={{ background: "var(--surface-subtle)" }}>
              <div className="mono text-[10.5px] uppercase" style={{ color: "var(--ink-3)" }}>
                Managed L1 RAM
              </div>
              <div className="mono mt-0.5 text-[17px] font-extrabold">
                {fmtBytes(summary.managedMemoryBytes)}
              </div>
              <div className="mono text-[11px]" style={{ color: "var(--ink-3)" }}>
                Limit {fmtBytes(summary.managedMemoryLimitBytes)} ({summary.memoryPct.toFixed(0)}%)
              </div>
            </div>

            <div className="rounded p-2.5" style={{ background: "var(--surface-subtle)" }}>
              <div className="mono text-[10.5px] uppercase" style={{ color: "var(--ink-3)" }}>
                Peak L2 Disk
              </div>
              <div className="mono mt-0.5 text-[17px] font-extrabold">
                {fmtBytes(summary.peakDiskBytes)}
              </div>
              <div className="mono text-[11px]" style={{ color: "var(--ink-3)" }}>
                {summary.overloads > 0 ? `${fmtNum(summary.overloads)} bypass/ovl` : "0 bypasses"}
              </div>
            </div>

            <div className="rounded p-2.5" style={{ background: "var(--surface-subtle)" }}>
              <div className="mono text-[10.5px] uppercase" style={{ color: "var(--ink-3)" }}>
                Upstream Transfer
              </div>
              <div className="mono mt-0.5 text-[17px] font-extrabold">
                {fmtBytes(summary.upstreamBytes)}
              </div>
              <div className="mono text-[11px]" style={{ color: "var(--ink-3)" }}>
                Coordinator: {coord?.startup_mode ?? "Off"}
              </div>
            </div>
          </div>

          {/* Per-Node Cache Breakdown */}
          <div className="overflow-x-auto rounded" style={{ border: "1px solid var(--border-soft)" }}>
            <table className="goose-table">
              <thead>
                <tr>
                  <th>Node</th>
                  <th>Mode</th>
                  <th className="num">Hit Rate</th>
                  <th className="num">L1 / L2 Hits</th>
                  <th className="num">L2 Miss</th>
                  <th className="num">L1 RAM / Limit</th>
                  <th className="num">Peak Disk</th>
                </tr>
              </thead>
              <tbody>
                {[
                  ...(coord ? ([["Coordinator", coord]] as [string, CacheStats][]) : []),
                  ...workerEntries,
                ].map(([label, stats]) => {
                  const nodeHitPct = computeCacheHitPct(stats);
                  return (
                    <tr key={label}>
                      <td className="mono font-semibold" style={{ color: "var(--ink)" }}>
                        {label}
                      </td>
                      <td>
                        <span className={`pill ${statePillTone(stats.startup_mode)}`}>{stats.startup_mode}</span>
                      </td>
                      <td className="mono num">{nodeHitPct != null ? fmtPct(nodeHitPct) : "—"}</td>
                      <td className="mono num">
                        {fmtNum(stats.l1_hits)} / {fmtNum(stats.l2_hits)}
                      </td>
                      <td className="mono num">{fmtNum(stats.l2_misses)}</td>
                      <td className="mono num">
                        {fmtBytes(stats.managed_memory_bytes)} / {fmtBytes(stats.managed_memory_limit_bytes)}
                      </td>
                      <td className="mono num">{fmtBytes(stats.peak_disk_bytes)}</td>
                    </tr>
                  );
                })}
              </tbody>
            </table>
          </div>
        </div>
      )}
    </div>
  );
}
