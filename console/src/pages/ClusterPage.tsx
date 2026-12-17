import { Copy, RefreshCw, Terminal } from "lucide-react";
import { type ReactNode, useState } from "react";
import { api } from "../api";
import { CacheSummaryCard } from "../components/cluster/CacheSummaryCard";
import {
  computeCacheHitPct,
  PerWorkerTimeSeriesChart,
  type TimeRangeKey,
  type WorkerSamplePoint,
} from "../components/Charts";
import { AdminRequiredCard } from "../components/PageChrome";
import { WorkerSlotsDrawer } from "../components/WorkerSlotsDrawer";
import { fmtBytes, fmtMs, fmtNum, fmtPct, statePillTone } from "../lib/format";
import { canReloadCluster, getConsoleCapabilities } from "../lib/posture";
import { getRuntimeOrigin } from "../lib/sql";
import type { ClusterResponse, HealthResponse, WorkerEntry } from "../types";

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
  onNavigateSql: () => void;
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
  onNavigateSql,
  onToast,
}: ClusterPageProps) {
  const [inspectWorker, setInspectWorker] = useState<WorkerEntry | null>(null);
  const [reloading, setReloading] = useState(false);
  const [qcTab, setQcTab] = useState<"cli" | "python" | "http" | "worker">("cli");

  if (adminForbidden) {
    return (
      <AdminRequiredCard
        pageId="page-cluster"
        detail={
          <>
            Cluster metrics require <code>cluster:admin</code>. You can continue running queries in SQL and inspecting
            your jobs.
          </>
        }
        action={
          <button className="nb-btn nb-btn-run" onClick={onNavigateSql}>
            <Terminal size={13} />
            Open SQL
          </button>
        }
      />
    );
  }

  const sb = cluster?.sandbox ?? null;
  const { canMutate, canDrainWorkers, jobStoreTierLabel } = getConsoleCapabilities(sb);
  const canReload = canReloadCluster(sb, adminForbidden);
  const workers = cluster?.workers ?? [];
  const auto = cluster?.autoscaler;
  const totalCap = workers.reduce((acc, w) => acc + w.slot_capacity, 0);
  const totalTasks = workers.reduce((acc, w) => acc + w.active_tasks, 0);
  const slotPct = totalCap > 0 ? Math.min(100, (totalTasks / totalCap) * 100) : 0;

  const coordinatorStatus = readyz?.draining
    ? "draining"
    : healthz?.status === "ok"
      ? "healthy"
      : healthz?.status ?? "connecting";

  const origin = getRuntimeOrigin();
  const authRequired = Boolean(sb?.auth_required);
  const connectSnippets: Record<typeof qcTab, string> = {
    cli: authRequired
      ? `goose sql --endpoint ${origin} --token "$GOOSE_TOKEN" -c "CALL tpch(6)"`
      : `goose sql --endpoint ${origin} -c "CALL tpch(6)"`,
    python: authRequired
      ? `import goose, os\ncon = goose.connect("${origin}", token=os.environ["GOOSE_TOKEN"])\ndf = con.sql("CALL tpch(6)").to_polars()`
      : `import goose\ncon = goose.connect("${origin}")\ndf = con.sql("CALL tpch(6)").to_polars()`,
    http: authRequired
      ? `curl -X POST ${origin}/api/v1/jobs -H "Authorization: Bearer $GOOSE_TOKEN" -H 'Content-Type: application/json' -d '{"sql":"CALL tpch(6)","wait_ms":5000}'`
      : `curl -X POST ${origin}/api/v1/jobs -H 'Content-Type: application/json' -d '{"sql":"CALL tpch(6)","wait_ms":5000}'`,
    worker: `goose worker --join ${origin} --cluster-token-file /etc/goose/cluster.token`,
  };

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

  async function handleClusterReload() {
    if (!canReload || reloading) return;
    setReloading(true);
    try {
      const res = await api.reloadCluster();
      onToast(`Cluster reloaded (${fmtNum(res.mounts)} mounts)`, "ok");
      onReload();
    } catch (err) {
      onToast(err instanceof Error ? err.message : "Cluster reload failed", "warn");
    } finally {
      setReloading(false);
    }
  }

  return (
    <section id="page-cluster" className="nb-page-scroll">
      <div className="nb-page-inner">
        {/* Top Posture Strip */}
        <div id="cluster-posture-strip" className="nb-toolbar-strip">
          <div className="flex flex-wrap items-center gap-2">
            <span className={`pill ${statePillTone(coordinatorStatus)}`}>
              Coordinator: {coordinatorStatus}
            </span>
            <span className={`pill ${canMutate ? "ok" : "warn"}`}>
              {canMutate ? "Writable" : "Read-Only"}
            </span>
            <span className="pill">Job Store: {jobStoreTierLabel}</span>
            {sb?.memory_limit_bytes != null && (
              <span className="pill">Mem {fmtBytes(sb.memory_limit_bytes)}</span>
            )}
            {sb?.default_max_scan_bytes != null && (
              <span className="pill">Max Scan {fmtBytes(sb.default_max_scan_bytes)}</span>
            )}
            {sb?.default_timeout_ms != null && (
              <span className="pill">Timeout {fmtMs(sb.default_timeout_ms)}</span>
            )}
            {sb && (
              <span className="pill">
                {sb.local_path_confinement ? "Paths Confined" : "Local Paths Open"}
              </span>
            )}
          </div>
          <div className="flex flex-wrap items-center gap-2">
            <button
              id="btn-cluster-reload"
              className="nb-btn nb-btn-sm"
              disabled={!canReload || reloading}
              title={
                canReload
                  ? "Reload workspace mounts and auth configuration (POST /api/v1/cluster/reload)"
                  : "Reload is disabled in read-only mode"
              }
              onClick={() => void handleClusterReload()}
            >
              <RefreshCw size={12} className={reloading ? "animate-spin" : ""} />
              Reload
            </button>
            {refreshControl}
          </div>
        </div>

        {/* KPI Strip */}
        <div className="nb-kpi-grid">
          <div className="nb-kpi">
            <div className="flex items-center justify-between text-[11.5px] font-semibold" style={{ color: "var(--ink-3)" }}>
              <span className="mono uppercase">Workers</span>
              <span className={`pill ${auto?.healthy_workers ? "ok" : ""}`}>
                {auto?.scale_to_zero_ready
                  ? "SCALE-TO-ZERO"
                  : (auto?.healthy_workers ?? 0) > 0
                    ? "CLUSTER"
                    : "LOCAL"}
              </span>
            </div>
            <div className="mono flex items-baseline gap-2 text-[22px] font-extrabold leading-none">
              {fmtNum(auto?.healthy_workers ?? workers.length)}
              <span className="text-[12px] font-medium" style={{ color: "var(--ink-3)" }}>
                / {fmtNum(auto?.desired_workers ?? 0)} desired
              </span>
            </div>
            <div className="text-[11.5px]" style={{ color: "var(--ink-3)" }}>
              Draining {fmtNum(auto?.draining_workers ?? 0)} · Idle {fmtNum(auto?.idle_seconds ?? 0)}s
            </div>
          </div>

          <div className="nb-kpi">
            <div className="flex items-center justify-between text-[11.5px] font-semibold" style={{ color: "var(--ink-3)" }}>
              <span className="mono uppercase">Autoscaler Demand</span>
              <span className="pill info">{auto?.provisioner ?? "manual"}</span>
            </div>
            <div className="mono flex items-baseline gap-2 text-[22px] font-extrabold leading-none">
              {fmtNum(auto?.queued_queries ?? 0)}
              <span className="text-[12px] font-medium" style={{ color: "var(--ink-3)" }}>
                queued · {fmtNum(auto?.active_queries ?? 0)} active
              </span>
            </div>
            <div className="text-[11.5px]" style={{ color: "var(--ink-3)" }}>
              Bounds {auto?.min_workers ?? 0}–{auto?.max_workers ?? 0} · Scale-out {fmtBytes(cluster?.scale_out_threshold_bytes)}
            </div>
          </div>

          <div className="nb-kpi">
            <div className="flex items-center justify-between text-[11.5px] font-semibold" style={{ color: "var(--ink-3)" }}>
              <span className="mono uppercase">Active Tasks / Slots</span>
              <span className="pill accent">
                {totalCap > 0 ? `${slotPct.toFixed(0)}%` : "LOCAL"}
              </span>
            </div>
            <div className="mono text-[22px] font-extrabold leading-none">
              {fmtNum(totalTasks)}{" "}
              <span className="text-[12px] font-medium" style={{ color: "var(--ink-3)" }}>
                / {fmtNum(totalCap)}
              </span>
            </div>
            <div className="bar-track">
              <div className="bar-seg" style={{ width: `${slotPct}%`, background: "var(--chart-1)" }} />
            </div>
          </div>

          <div className="nb-kpi">
            <div className="flex items-center justify-between text-[11.5px] font-semibold" style={{ color: "var(--ink-3)" }}>
              <span className="mono uppercase">Cluster Cores</span>
              <span className="pill">{cluster?.mode ?? "serve"}</span>
            </div>
            <div className="mono text-[22px] font-extrabold leading-none">
              {fmtNum(auto?.total_cluster_cores)}
            </div>
            <div className="text-[11.5px]" style={{ color: "var(--ink-3)" }}>
              {sb?.auth_required ? "Bearer Auth" : "Loopback Mode"} · {sb?.scratch_enabled ? "Scratch On" : "Scratch Off"}
            </div>
          </div>
        </div>

        {/* Workers Pool */}
        <div className="nb-card">
          <div className="nb-card-head">
            <div className="min-w-0">
              <div className="text-[13px] font-bold">Workers &amp; Slot Arbitration</div>
              <div className="text-[11.5px]" style={{ color: "var(--ink-3)" }}>
                Inspect live slot arbitration drivers or drain individual workers
              </div>
            </div>
            <span className="pill shrink-0">{fmtNum(workers.length)} registered</span>
          </div>

          <div className="nb-scroll-body max-h-[360px]">
            <table className="goose-table">
              <thead>
                <tr>
                  <th>Worker</th>
                  <th>State</th>
                  <th>RPC Endpoint &amp; Fencing</th>
                  <th className="num">Cores</th>
                  <th>Active / Slots</th>
                  <th className="num">Managed Memory</th>
                  <th className="num">Cache Hit</th>
                  <th className="text-right">Actions</th>
                </tr>
              </thead>
              <tbody>
                {workers.length === 0 ? (
                  <tr>
                    <td colSpan={8} className="px-4 py-5">
                      <div
                        id="local-engine-status-card"
                        className="flex flex-col gap-2 rounded p-3.5"
                        style={{
                          background: "var(--surface-subtle)",
                          border: "1px solid var(--border-soft)",
                        }}
                      >
                        <div className="flex flex-wrap items-center justify-between gap-2">
                          <div className="flex items-center gap-2">
                            <span className="pill ok">Local Engine Active</span>
                            <span className="text-[12.5px] font-bold" style={{ color: "var(--ink)" }}>
                              In-process analytical execution
                            </span>
                          </div>
                          <div className="flex flex-wrap items-center gap-1.5">
                            {cluster?.local_engine?.threads != null && (
                              <span className="pill">{fmtNum(cluster.local_engine.threads)} threads</span>
                            )}
                            <span className="pill">
                              Mem {sb?.memory_limit_bytes != null ? fmtBytes(sb.memory_limit_bytes) : "Auto"}
                            </span>
                            <span className="pill">
                              {sb?.scratch_enabled ? "Disk Spill Enabled" : "In-Memory"}
                            </span>
                          </div>
                        </div>
                        {cluster?.local_engine?.local_files_root && (
                          <div className="mono text-[11.5px]" style={{ color: "var(--ink-2)" }}>
                            Mounted directory: {cluster.local_engine.local_files_root}
                          </div>
                        )}
                        <div className="text-[11.5px]" style={{ color: "var(--ink-3)" }}>
                          No remote workers attached. Queries execute directly on the local engine and scale out
                          automatically whenever workers join via{" "}
                          <code className="mono">goose worker --join {origin}</code>.
                        </div>
                      </div>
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
                            gen={w.generation} · inst={w.instance_id}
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
                          {w.cache
                            ? `${fmtBytes(w.cache.managed_memory_bytes)} / ${fmtBytes(w.cache.managed_memory_limit_bytes)}`
                            : "—"}
                        </td>
                        <td className="mono num">{hitPct != null ? fmtPct(hitPct) : "—"}</td>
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

        {/* Live Per-Worker Activity Chart */}
        <div className="nb-card">
          <div className="nb-card-head flex-wrap">
            <div className="min-w-0">
              <div className="text-[13px] font-bold">Worker Telemetry</div>
              <div className="text-[11.5px]" style={{ color: "var(--ink-3)" }}>
                Active tasks, managed memory, and cache hit ratio over the selected window
              </div>
            </div>
            <div className="flex items-center gap-2">
              <span className="mono hidden text-[11px] sm:inline" style={{ color: "var(--ink-3)" }}>
                {fmtNum(workerHistory.length)} samples
              </span>
              <div className="nb-seg" role="group" aria-label="Cluster time range">
                {(["1m", "5m", "15m", "1h"] as const).map((k) => (
                  <button
                    key={k}
                    data-time-range={k}
                    className={timeRange === k ? "active" : ""}
                    onClick={() => onTimeRangeChange(k)}
                  >
                    {k}
                  </button>
                ))}
              </div>
            </div>
          </div>
          <div className="p-4">
            <PerWorkerTimeSeriesChart
              history={workerHistory}
              currentWorkers={workers}
              range={timeRange}
            />
          </div>
        </div>

        {/* Merged Object Cache Card */}
        <CacheSummaryCard cache={cluster?.cache ?? null} />

        {/* Compact Collapsible Quick Connect */}
        <details className="nb-card">
          <summary
            className="flex cursor-pointer items-center justify-between px-4 py-2.5 text-[12px] font-semibold"
            style={{ background: "var(--surface-subtle)", color: "var(--ink-2)" }}
          >
            <span>Quick Connect ({origin})</span>
            <span className="mono text-[10.5px]" style={{ color: "var(--ink-3)" }}>
              CLI · Python · HTTP · Worker
            </span>
          </summary>
          <div className="flex flex-col gap-2.5 p-4">
            <div className="flex items-center justify-between gap-2">
              <div className="nb-seg">
                {(["cli", "python", "http", "worker"] as const).map((k) => (
                  <button key={k} className={qcTab === k ? "active" : ""} onClick={() => setQcTab(k)}>
                    {k.toUpperCase()}
                  </button>
                ))}
              </div>
              <button
                className="nb-btn nb-btn-sm shrink-0"
                onClick={() => {
                  navigator.clipboard?.writeText(connectSnippets[qcTab]).catch(() => {});
                  onToast(`Copied ${qcTab.toUpperCase()} connect snippet`);
                }}
              >
                <Copy size={12} />
                Copy
              </button>
            </div>
            <pre className="plan-pre !text-[11.5px]">{connectSnippets[qcTab]}</pre>
          </div>
        </details>
      </div>

      <WorkerSlotsDrawer
        worker={inspectWorker}
        authEpoch={authEpoch}
        onClose={() => setInspectWorker(null)}
      />
    </section>
  );
}
