import { type ReactNode, useState } from "react";
import { api } from "../api";
import {
  computeCacheHitPct,
  PerWorkerTimeSeriesChart,
  type TimeRangeKey,
  type WorkerSamplePoint,
} from "../components/Charts";
import { AdminRequiredCard, TimeWindowBar } from "../components/PageChrome";
import { WorkerSlotsDrawer } from "../components/WorkerSlotsDrawer";
import { fmtBytes, fmtNum, fmtPct, statePillTone } from "../lib/format";
import { getConsoleCapabilities } from "../lib/posture";
import type {
  ClusterResponse,
  HealthResponse,
  WorkerEntry,
} from "../types";

interface ClusterPageProps {
  cluster: ClusterResponse | null;
  workerHistory: WorkerSamplePoint[];
  healthz: HealthResponse | null;
  readyz: HealthResponse | null;
  timeRange: TimeRangeKey;
  onTimeRangeChange: (next: TimeRangeKey) => void;
  refreshControl: ReactNode;
  adminForbidden: boolean;
  authEpoch: number;
  onReload: () => void;
  onToast: (msg: string, tone?: "ok" | "warn" | "err") => void;
}

export function ClusterPage({
  cluster,
  workerHistory,
  healthz,
  readyz,
  timeRange,
  onTimeRangeChange,
  refreshControl,
  adminForbidden,
  authEpoch,
  onReload,
  onToast,
}: ClusterPageProps) {
  const [inspectWorker, setInspectWorker] = useState<WorkerEntry | null>(null);

  if (adminForbidden) {
    return (
      <AdminRequiredCard
        pageId="page-cluster"
        detail={
          <>
            Worker topology, slot arbitration, and drain controls require <code>cluster:admin</code>.
          </>
        }
      />
    );
  }

  const { canDrainWorkers } = getConsoleCapabilities(cluster?.sandbox);
  const workers = cluster?.workers ?? [];
  const totalCap = workers.reduce((acc, w) => acc + w.slot_capacity, 0);
  const totalTasks = workers.reduce((acc, w) => acc + w.active_tasks, 0);

  async function handleDrain(worker: WorkerEntry) {
    if (!canDrainWorkers) return;
    try {
      await api.drainWorker(worker);
      onToast(`Drain requested for ${worker.worker_id}`, "warn");
    } catch (err) {
      onToast(err instanceof Error ? err.message : "Drain failed", "err");
    } finally {
      onReload();
    }
  }

  return (
    <section id="page-cluster" className="nb-page-scroll">
      <div className="nb-page-inner">
        <TimeWindowBar
          label="Cluster Window"
          ariaLabel="Cluster time range"
          timeRange={timeRange}
          onTimeRangeChange={onTimeRangeChange}
          meta={`Live ${fmtNum(workerHistory.length)} samples · ${fmtNum(workers.length)} workers`}
          refreshControl={refreshControl}
        />

        {/* Top KPI Strip (@container-driven) */}
        <div className="nb-kpi-grid">
          <div className="nb-kpi">
            <div className="flex items-center justify-between text-[11.5px] font-semibold" style={{ color: "var(--ink-3)" }}>
              <span className="mono uppercase">Health / Readiness</span>
              <span className={`pill ${statePillTone(healthz?.status ?? "")}`}>
                {healthz?.status?.toUpperCase() ?? "—"}
              </span>
            </div>
            <div className="mono text-[22px] font-extrabold leading-none">
              {readyz?.draining ? "DRAINING" : readyz?.status?.toUpperCase() ?? "—"}
            </div>
            <div className="text-[11.5px]" style={{ color: "var(--ink-3)" }}>
              /healthz &amp; /readyz live probes
            </div>
          </div>

          <div className="nb-kpi">
            <div className="flex items-center justify-between text-[11.5px] font-semibold" style={{ color: "var(--ink-3)" }}>
              <span className="mono uppercase">Workers</span>
              <span className="pill ok">{cluster?.autoscaler.healthy_workers ?? 0} healthy</span>
            </div>
            <div className="mono text-[22px] font-extrabold leading-none">
              {fmtNum(workers.length)}
              <span className="ml-2 text-[12px] font-medium" style={{ color: "var(--ink-3)" }}>
                {cluster?.autoscaler.draining_workers ?? 0} draining
              </span>
            </div>
            <div className="text-[11.5px]" style={{ color: "var(--ink-3)" }}>
              Desired {cluster?.autoscaler.desired_workers ?? 0} · Idle {fmtNum(cluster?.autoscaler.idle_seconds ?? 0)}s
            </div>
          </div>

          <div className="nb-kpi">
            <div className="flex items-center justify-between text-[11.5px] font-semibold" style={{ color: "var(--ink-3)" }}>
              <span className="mono uppercase">Active Tasks / Slots</span>
              <span className="pill accent">
                {totalCap > 0 ? `${Math.min(100, (totalTasks / totalCap) * 100).toFixed(0)}%` : "0%"}
              </span>
            </div>
            <div className="mono text-[22px] font-extrabold leading-none">
              {fmtNum(totalTasks)}{" "}
              <span className="text-[12px] font-medium" style={{ color: "var(--ink-3)" }}>
                / {fmtNum(totalCap)}
              </span>
            </div>
            <div className="bar-track">
              <div
                className="bar-seg"
                style={{ width: `${totalCap > 0 ? Math.min(100, (totalTasks / totalCap) * 100) : 0}%`, background: "var(--chart-1)" }}
              />
            </div>
          </div>

          <div className="nb-kpi">
            <div className="flex items-center justify-between text-[11.5px] font-semibold" style={{ color: "var(--ink-3)" }}>
              <span className="mono uppercase">Cluster Cores</span>
              <span className="pill">{cluster?.autoscaler.provisioner ?? "manual"}</span>
            </div>
            <div className="mono text-[22px] font-extrabold leading-none">
              {fmtNum(cluster?.autoscaler.total_cluster_cores)}
            </div>
            <div className="text-[11.5px]" style={{ color: "var(--ink-3)" }}>
              Bounds: min {cluster?.autoscaler.min_workers ?? 0} · max {cluster?.autoscaler.max_workers ?? 0}
            </div>
          </div>
        </div>

        {/* Row 2: Per-Worker Multi-Line Live Time Series (+ Snapshot Toggle) */}
        <div className="nb-card">
          <div className="nb-card-head">
            <div className="min-w-0">
              <div className="text-[13px] font-bold">Per-Worker Live Activity</div>
              <div className="text-[11.5px]" style={{ color: "var(--ink-3)" }}>
                Compare active tasks, cache2 RAM, and hit ratio across workers (click legend pill to isolate) or switch to Snapshot
              </div>
            </div>
            <span className="pill shrink-0">{fmtNum(workers.length)} workers</span>
          </div>
          <div className="p-4">
            <PerWorkerTimeSeriesChart
              history={workerHistory}
              currentWorkers={workers}
              range={timeRange}
            />
          </div>
        </div>

        {/* Row 3: Worker Pool Table (Bounded Scroll Container) */}
        <div className="nb-card">
          <div className="nb-card-head">
            <div className="min-w-0">
              <div className="text-[13px] font-bold">Worker Pool</div>
              <div className="text-[11.5px]" style={{ color: "var(--ink-3)" }}>
                Click <strong>Inspect Slots</strong> to fetch on-demand slot arbitration events &amp; CPU drivers from a worker
              </div>
            </div>
            <span className="pill shrink-0">{fmtNum(workers.length)} registered</span>
          </div>

          <div className="nb-scroll-body max-h-[380px]">
            <table className="goose-table">
              <thead>
                <tr>
                  <th>Worker</th>
                  <th>State</th>
                  <th>RPC Endpoint &amp; Fencing</th>
                  <th className="num">Cores</th>
                  <th>Active / Slots</th>
                  <th className="num">Cache L1 RAM</th>
                  <th className="num">Cache Hit</th>
                  <th className="text-right">Actions</th>
                </tr>
              </thead>
              <tbody>
                {workers.length === 0 ? (
                  <tr>
                    <td colSpan={8} className="py-8 text-center" style={{ color: "var(--ink-3)" }}>
                      No remote workers connected. Attach one with{" "}
                      <code>goose worker --join ...</code>
                    </td>
                  </tr>
                ) : (
                  workers.map((w) => {
                    const cap = Math.max(1, w.slot_capacity);
                    const pct = Math.min(100, (w.active_tasks / cap) * 100);
                    const hitPct = computeCacheHitPct(w.cache);
                    return (
                      <tr key={w.worker_id}>
                        <td className="mono whitespace-nowrap font-bold" style={{ color: "var(--ink)" }}>
                          {w.worker_id}
                        </td>
                        <td>
                          <span className={`pill ${statePillTone(w.state)}`}>{w.state}</span>
                        </td>
                        <td>
                          <div className="mono text-[11.5px]" style={{ color: "var(--ink)" }}>
                            {w.rpc_addr}
                          </div>
                          <div className="mono text-[10.5px]" style={{ color: "var(--ink-muted)" }}>
                            direct_tcp · gen={w.generation} · inst={w.instance_id}
                          </div>
                        </td>
                        <td className="mono num">{w.cpu_cores}</td>
                        <td className="min-w-[130px]">
                          <div className="flex items-center gap-2">
                            <div className="bar-track">
                              <div className="bar-seg" style={{ width: `${pct}%`, background: "var(--chart-1)" }} />
                            </div>
                            <span className="mono text-[11.5px]">
                              {w.active_tasks}/{w.slot_capacity}
                            </span>
                          </div>
                        </td>
                        <td className="mono num">
                          {w.cache ? fmtBytes(w.cache.managed_memory_bytes) : "—"}
                        </td>
                        <td className="mono num">
                          {hitPct != null ? fmtPct(hitPct) : "—"}
                        </td>
                        <td className="whitespace-nowrap text-right">
                          <button
                            className="soft-btn soft-btn-outlined !h-6 !px-2 !text-[11px]"
                            onClick={() => setInspectWorker(w)}
                          >
                            Inspect Slots
                          </button>
                          <button
                            className="nb-btn nb-btn-sm nb-btn-danger ml-1.5"
                            disabled={!canDrainWorkers || w.state.toUpperCase() === "DRAINING"}
                            title={canDrainWorkers ? undefined : "Disabled in read-only mode"}
                            onClick={() => void handleDrain(w)}
                          >
                            Drain
                          </button>
                        </td>
                      </tr>
                    );
                  })
                )}
              </tbody>
            </table>
          </div>
        </div>
      </div>

      <WorkerSlotsDrawer
        worker={inspectWorker}
        authEpoch={authEpoch}
        onClose={() => setInspectWorker(null)}
      />
    </section>
  );
}
