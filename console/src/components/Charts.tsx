import { type ReactNode, useMemo, useState } from "react";
import { fmtBytes } from "../lib/format";
import type { CacheStats, WorkerEntry, WorkerSlotEvent } from "../types";

export interface WorkerSampleMetric {
  worker_id: string;
  activeTasks: number;
  slotCapacity: number;
  cacheMemBytes: number;
  cacheHitPct: number | null;
}

export interface WorkerSamplePoint {
  tsSec: number;
  workers: Record<string, WorkerSampleMetric>;
}

const WORKER_COLORS = [
  "var(--chart-1)",
  "var(--chart-4)",
  "var(--chart-5)",
  "var(--chart-3)",
  "var(--err)",
  "var(--purple)",
];
const WORKER_DASHES = [undefined, "6 3", "2 2", "8 2 2 2", undefined, "4 3"];

export type TimeRangeKey = "1m" | "5m" | "15m" | "1h";

export const TIME_RANGE_CONFIG: Record<TimeRangeKey, { label: string; secs: number }> = {
  "1m": { label: "1m", secs: 60 },
  "5m": { label: "5m", secs: 300 },
  "15m": { label: "15m", secs: 900 },
  "1h": { label: "1h", secs: 3600 },
};

export function computeCacheHitPct(stats: CacheStats | null | undefined): number | null {
  if (!stats) return null;
  const hits = stats.l1_hits + stats.l2_hits;
  const total = hits + stats.l2_misses;
  if (total <= 0) return null;
  return (hits / total) * 100;
}

interface PlotMetrics {
  w: number;
  h: number;
  padL: number;
  padR: number;
  padT: number;
  padB: number;
  plotW: number;
  plotH: number;
}

function makePlot(w: number, h: number, padL: number, padR = 14, padT = 26, padB = 28): PlotMetrics {
  return { w, h, padL, padR, padT, padB, plotW: w - padL - padR, plotH: h - padT - padB };
}

function fmtClock(sec: number): string {
  return new Date(sec * 1000).toTimeString().slice(0, 8);
}

function clamp(v: number, lo: number, hi: number): number {
  return Math.max(lo, Math.min(hi, v));
}

function sampleTickIndices(len: number, intervals: number): number[] {
  if (len <= 1) return [0];
  const last = len - 1;
  return Array.from({ length: intervals + 1 }, (_, k) => Math.round((last * k) / intervals));
}

/* ============================================================================
 * Shared Swiss Editorial (Style A) SVG Primitives
 * ============================================================================ */

function HatchDefs({ prefix }: { prefix: string }) {
  return (
    <defs>
      <pattern id={`${prefix}-idle`} width="6" height="6" patternUnits="userSpaceOnUse" patternTransform="rotate(45)">
        <line x1="0" y1="0" x2="0" y2="6" stroke="var(--chart-hatch)" strokeWidth="1.6" />
      </pattern>
      <pattern id={`${prefix}-mint`} width="5" height="5" patternUnits="userSpaceOnUse" patternTransform="rotate(-45)">
        <line x1="0" y1="0" x2="0" y2="5" stroke="var(--chart-hatch-mint)" strokeWidth="1.6" />
      </pattern>
    </defs>
  );
}

function PeakCallout({
  plot,
  rawX,
  label,
}: {
  plot: PlotMetrics;
  rawX: number;
  label: string;
}) {
  const badgeW = Math.max(76, label.length * 6.5 + 16);
  const cx = clamp(rawX, plot.padL + badgeW / 2 + 2, plot.w - plot.padR - badgeW / 2 - 2);
  return (
    <g>
      <rect
        x={cx - badgeW / 2}
        y={4}
        width={badgeW}
        height={17}
        rx="3"
        fill="var(--chart-peak-bg)"
        stroke="var(--chart-frame)"
        strokeWidth="1.2"
      />
      <text
        x={cx}
        y={15.5}
        textAnchor="middle"
        fontFamily="var(--font-mono)"
        fontSize="9.5"
        fontWeight="800"
        fill="var(--chart-peak-ink)"
      >
        {label}
      </text>
    </g>
  );
}

function ChartTooltip({
  alignLeft,
  offsetLeft,
  minWidth = 190,
  children,
}: {
  alignLeft: boolean;
  offsetLeft: number;
  minWidth?: number;
  children: ReactNode;
}) {
  return (
    <div
      className="mono pointer-events-none absolute top-7 z-20 rounded px-3 py-2 text-[11px]"
      style={{
        left: alignLeft ? offsetLeft : undefined,
        right: !alignLeft ? 20 : undefined,
        background: "var(--surface)",
        border: "var(--bw) solid var(--border)",
        color: "var(--ink)",
        minWidth,
      }}
    >
      {children}
    </div>
  );
}

function EditorialAxes({
  plot,
  yTicks,
  formatY,
  yScale,
  xTicks,
}: {
  plot: PlotMetrics;
  yTicks: number[];
  formatY: (v: number) => string;
  yScale: (v: number) => number;
  xTicks: { key: string; x: number; label: string; anchor: "start" | "middle" | "end" }[];
}) {
  return (
    <>
      <rect
        x={plot.padL}
        y={plot.padT}
        width={plot.plotW}
        height={plot.plotH}
        fill="var(--chart-canvas)"
        stroke="var(--chart-frame)"
        strokeWidth="1.25"
      />
      {yTicks.map((tick, idx) => {
        const y = yScale(tick);
        return (
          <g key={idx}>
            {idx > 0 && idx < yTicks.length - 1 && (
              <line
                x1={plot.padL}
                y1={y}
                x2={plot.w - plot.padR}
                y2={y}
                stroke="var(--chart-grid)"
                strokeDasharray="3 3"
              />
            )}
            <text
              x={plot.padL - 8}
              y={y + 3.5}
              textAnchor="end"
              fill="var(--ink-3)"
              fontSize="10"
              fontFamily="var(--font-mono)"
            >
              {formatY(tick)}
            </text>
          </g>
        );
      })}
      {xTicks.map((t) => (
        <text
          key={t.key}
          x={t.x}
          y={plot.h - 8}
          textAnchor={t.anchor}
          fill="var(--ink-3)"
          fontSize="10"
          fontFamily="var(--font-mono)"
        >
          {t.label}
        </text>
      ))}
    </>
  );
}

/* ============================================================================
 * 1. Worker Distribution Snapshot
 * ============================================================================ */

export function WorkerDistributionChart({ workers }: { workers: WorkerEntry[] }) {
  if (workers.length === 0) {
    return (
      <div id="svg-node-bubbles" className="py-7 text-center text-[12px]" style={{ color: "var(--ink-3)" }}>
        No workers registered — coordinator running in local scale-up mode.
      </div>
    );
  }

  const maxMem = Math.max(1, ...workers.map((w) => w.cache?.managed_memory_limit_bytes ?? w.cache?.managed_memory_bytes ?? 0));
  const rowH = 56;
  const padT = 26;
  const H = padT + workers.length * rowH + 8;
  const W = 860;

  return (
    <svg id="svg-node-bubbles" viewBox={`0 0 ${W} ${H}`} className="block h-auto w-full">
      <HatchDefs prefix="wd" />
      {[
        [10, "WORKER"],
        [165, "ACTIVE TASKS / SLOTS"],
        [465, "CACHE2 HIT RATIO"],
        [695, "CACHE2 L1 RAM"],
      ].map(([x, label]) => (
        <text key={String(label)} x={x} y="15" fill="var(--ink-3)" fontSize="10" fontWeight="750" fontFamily="var(--font-mono)">
          {label}
        </text>
      ))}
      {workers.map((w, idx) => {
        const y = padT + idx * rowH;
        const slotRatio = Math.min(1, w.active_tasks / Math.max(1, w.slot_capacity));
        const hitPct = computeCacheHitPct(w.cache);
        const memBytes = w.cache?.managed_memory_bytes ?? 0;
        const memLimit = w.cache?.managed_memory_limit_bytes ?? 0;
        const memRatio = memLimit > 0 ? Math.min(1, memBytes / memLimit) : memBytes > 0 ? Math.min(1, memBytes / maxMem) : 0;
        const tracks: [number, number, number, string, string][] = [
          [165, 225, slotRatio, "var(--chart-1)", `${w.active_tasks}/${w.slot_capacity}`],
          [465, 165, hitPct != null ? clamp(hitPct / 100, 0, 1) : 0, "var(--chart-4)", hitPct != null ? `${hitPct.toFixed(0)}%` : "—"],
          [695, 88, memRatio, "var(--chart-5)", w.cache ? fmtBytes(memBytes) : "Off"],
        ];
        return (
          <g key={w.worker_id}>
            <line x1="0" y1={y + rowH - 2} x2={W} y2={y + rowH - 2} stroke="var(--border-faint)" />
            <text x="10" y={y + 23} fill="var(--ink)" fontSize="12.5" fontWeight="750" fontFamily="var(--font-mono)">
              {w.worker_id.slice(0, 18)}
            </text>
            <text x="10" y={y + 39} fill="var(--ink-muted)" fontSize="10" fontFamily="var(--font-mono)">
              {w.cpu_cores} cores · {w.state.toLowerCase()}
            </text>
            {tracks.map(([tx, tw, ratio, fill, text]) => (
              <g key={tx}>
                <rect x={tx} y={y + 14} width={tw} height="17" fill="url(#wd-idle)" stroke="var(--chart-frame)" strokeWidth="1.15" />
                {ratio > 0 && <rect x={tx} y={y + 14} width={Math.max(4, ratio * tw)} height="17" fill={fill} />}
                <text x={tx + tw + 8} y={y + 27} fill="var(--ink)" fontSize="11" fontWeight="700" fontFamily="var(--font-mono)">
                  {text}
                </text>
              </g>
            ))}
          </g>
        );
      })}
    </svg>
  );
}

/* ============================================================================
 * 2. Per-Worker Live Multi-Series Chart (Client-Sampled from /api/v1/cluster)
 * ============================================================================ */

export function PerWorkerTimeSeriesChart({
  history,
  currentWorkers,
  range,
}: {
  history: WorkerSamplePoint[];
  currentWorkers: WorkerEntry[];
  range: TimeRangeKey;
}) {
  const [view, setView] = useState<"series" | "snapshot">("series");
  const [metric, setMetric] = useState<"tasks" | "mem" | "cacheHit">("tasks");
  const [focusedWorker, setFocusedWorker] = useState<string | null>(null);
  const [hoverIdx, setHoverIdx] = useState<number | null>(null);

  const workerIds = useMemo(() => {
    const s = new Set<string>();
    for (const w of currentWorkers) s.add(w.worker_id);
    for (const p of history) for (const id of Object.keys(p.workers)) s.add(id);
    return Array.from(s).sort();
  }, [history, currentWorkers]);

  const cutoffSec = Math.floor(Date.now() / 1000) - TIME_RANGE_CONFIG[range].secs;
  const visible = useMemo(() => {
    const filtered = history.filter((p) => p.tsSec >= cutoffSec);
    return filtered.length > 0 ? filtered : history.slice(-20);
  }, [history, cutoffSec]);

  const plot = makePlot(860, 212, 56, 16, 26, 28);
  const getVal = (m: WorkerSampleMetric | undefined): number =>
    !m ? 0 : metric === "tasks" ? m.activeTasks : metric === "mem" ? m.cacheMemBytes : (m.cacheHitPct ?? 0);

  const maxY = useMemo(() => {
    if (metric === "cacheHit") return 100;
    let peak = metric === "tasks" ? 4 : 16 * 1024 * 1024;
    for (const p of visible) {
      for (const id of workerIds) {
        const m = p.workers[id];
        peak = metric === "tasks" && m ? Math.max(peak, m.slotCapacity, m.activeTasks) : Math.max(peak, getVal(m));
      }
    }
    return metric === "tasks" ? peak : peak * 1.15;
  }, [visible, workerIds, metric]);

  const yScale = (v: number) => plot.padT + plot.plotH - (Math.min(v, maxY) / maxY) * plot.plotH;
  const xAt = (i: number) =>
    visible.length <= 1 ? plot.padL + plot.plotW / 2 : plot.padL + (i / (visible.length - 1)) * plot.plotW;
  const yTicks = [0, 0.25, 0.5, 0.75, 1].map((f) => maxY * f);
  const xTicks =
    visible.length === 0
      ? []
      : Array.from(new Set(sampleTickIndices(visible.length, Math.min(4, Math.max(1, visible.length - 1))))).map(
          (i) => ({
            key: `px-${i}`,
            x: xAt(i),
            label: fmtClock(visible[i].tsSec),
            anchor: (visible.length === 1
              ? "middle"
              : i === 0
                ? "start"
                : i === visible.length - 1
                  ? "end"
                  : "middle") as "start" | "middle" | "end",
          }),
        );

  const hatchWorkerId = focusedWorker ?? workerIds[0] ?? null;
  const hatchArea = useMemo(() => {
    if (!hatchWorkerId || visible.length < 2) return "";
    const pts = visible.map((p, i) => `${xAt(i).toFixed(1)},${yScale(getVal(p.workers[hatchWorkerId])).toFixed(1)}`).join(" L ");
    return `M ${xAt(0).toFixed(1)},${(plot.padT + plot.plotH).toFixed(1)} L ${pts} L ${xAt(visible.length - 1).toFixed(1)},${(plot.padT + plot.plotH).toFixed(1)} Z`;
  }, [hatchWorkerId, visible, metric, maxY]);

  const peakNote = useMemo(() => {
    if (visible.length === 0 || workerIds.length === 0) return null;
    const ids = focusedWorker ? [focusedWorker] : workerIds;
    let best: { idx: number; val: number; wid: string } | null = null;
    for (let idx = 0; idx < visible.length; idx++) {
      const p = visible[idx];
      for (const wid of ids) {
        const val = getVal(p.workers[wid]);
        if (val > 0 && (!best || val >= best.val)) best = { idx, val, wid };
      }
    }
    if (!best) return null;
    const { idx, val, wid } = best;
    const label =
      metric === "tasks"
        ? `${wid}: ${val} TASKS`
        : metric === "mem"
          ? `${wid}: ${fmtBytes(val)}`
          : `${wid}: ${val.toFixed(0)}%`;
    return { idx, val, label };
  }, [visible, workerIds, focusedWorker, metric]);

  const hovered = hoverIdx != null ? visible[hoverIdx] : null;
  const colW = visible.length <= 1 ? plot.plotW : plot.plotW / visible.length;

  return (
    <div className="flex flex-col gap-3">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex flex-wrap items-center gap-2">
          <div className="nb-seg">
            <button className={view === "series" ? "active" : ""} onClick={() => setView("series")}>
              Time Series
            </button>
            <button className={view === "snapshot" ? "active" : ""} onClick={() => setView("snapshot")}>
              Snapshot
            </button>
          </div>
          {view === "series" && (
            <div className="nb-seg">
              <button className={metric === "tasks" ? "active" : ""} onClick={() => setMetric("tasks")}>
                Active Tasks
              </button>
              <button className={metric === "mem" ? "active" : ""} onClick={() => setMetric("mem")}>
                Cache L1 RAM
              </button>
              <button className={metric === "cacheHit" ? "active" : ""} onClick={() => setMetric("cacheHit")}>
                Cache Hit %
              </button>
            </div>
          )}
        </div>

        <div className="flex flex-wrap items-center gap-2">
          {workerIds.map((wid, idx) => {
            const color = WORKER_COLORS[idx % WORKER_COLORS.length];
            const dimmed = focusedWorker != null && focusedWorker !== wid;
            return (
              <button
                key={wid}
                type="button"
                onClick={() => setFocusedWorker((prev) => (prev === wid ? null : wid))}
                className="pill cursor-pointer"
                style={{ opacity: dimmed ? 0.35 : 1, border: focusedWorker === wid ? "1.2px solid var(--chart-frame)" : undefined }}
                title="Click to isolate worker line"
              >
                <span className="inline-block h-2.5 w-2.5" style={{ background: color }} />
                {wid}
              </button>
            );
          })}
        </div>
      </div>

      {view === "snapshot" ? (
        <WorkerDistributionChart workers={currentWorkers} />
      ) : (
        <div className="relative w-full">
          <svg id="svg-node-bubbles" viewBox={`0 0 ${plot.w} ${plot.h}`} className="block h-auto w-full">
            <HatchDefs prefix="pw" />
            <EditorialAxes
              plot={plot}
              yTicks={yTicks}
              formatY={(v) =>
                metric === "tasks" ? String(Math.round(v)) : metric === "mem" ? fmtBytes(v) : `${Math.round(v)}%`
              }
              yScale={yScale}
              xTicks={xTicks}
            />

            {visible.length === 0 || workerIds.length === 0 ? (
              <text x={plot.w / 2} y={plot.h / 2 + 6} textAnchor="middle" fill="var(--ink-3)" fontSize="12" fontFamily="var(--font-mono)">
                No worker samples yet — waiting for live worker heartbeats
              </text>
            ) : (
              <>
                {hatchArea && <path d={hatchArea} fill="url(#pw-mint)" />}
                {workerIds.map((wid, wIdx) => {
                  const color = WORKER_COLORS[wIdx % WORKER_COLORS.length];
                  const dash = WORKER_DASHES[wIdx % WORKER_DASHES.length];
                  const dimmed = focusedWorker != null && focusedWorker !== wid;
                  const pts = visible.map((p, i) => `${xAt(i).toFixed(1)},${yScale(getVal(p.workers[wid])).toFixed(1)}`).join(" ");
                  return (
                    <g key={wid} opacity={dimmed ? 0.16 : 1}>
                      {visible.length > 1 && (
                        <polyline fill="none" stroke={color} strokeWidth={focusedWorker === wid ? 2.8 : 2.3} strokeDasharray={dash} strokeLinejoin="round" points={pts} />
                      )}
                      {visible.length <= 10 &&
                        visible.map((p, i) => (
                          <rect key={`${wid}-${p.tsSec}-${i}`} x={xAt(i) - 3} y={yScale(getVal(p.workers[wid])) - 3} width="6" height="6" fill="var(--surface)" stroke={color} strokeWidth="1.8" />
                        ))}
                    </g>
                  );
                })}
                {peakNote && (
                  <g>
                    <circle cx={xAt(peakNote.idx)} cy={yScale(peakNote.val)} r="4" fill="var(--chart-peak-bg)" stroke="var(--chart-1)" strokeWidth="2" />
                    <PeakCallout plot={plot} rawX={xAt(peakNote.idx)} label={peakNote.label} />
                  </g>
                )}
                {hoverIdx != null && (
                  <g>
                    <line x1={xAt(hoverIdx)} y1={plot.padT} x2={xAt(hoverIdx)} y2={plot.padT + plot.plotH} stroke="var(--chart-frame)" strokeDasharray="3 3" />
                    {workerIds.map((wid, wIdx) => {
                      if (focusedWorker != null && focusedWorker !== wid) return null;
                      return (
                        <circle
                          key={`hv-${wid}`}
                          cx={xAt(hoverIdx)}
                          cy={yScale(getVal(visible[hoverIdx].workers[wid]))}
                          r="4"
                          fill="var(--surface)"
                          stroke={WORKER_COLORS[wIdx % WORKER_COLORS.length]}
                          strokeWidth="2.2"
                        />
                      );
                    })}
                  </g>
                )}
                {visible.map((p, i) => (
                  <rect
                    key={`hit-${p.tsSec}-${i}`}
                    x={Math.max(plot.padL, xAt(i) - colW / 2)}
                    y={plot.padT}
                    width={colW}
                    height={plot.plotH}
                    fill="transparent"
                    onMouseEnter={() => setHoverIdx(i)}
                    onMouseLeave={() => setHoverIdx(null)}
                  />
                ))}
              </>
            )}
            <rect x={plot.padL} y={plot.padT} width={plot.plotW} height={plot.plotH} fill="none" stroke="var(--chart-frame)" strokeWidth="1.25" pointerEvents="none" />
          </svg>

          {hovered && (
            <ChartTooltip alignLeft={hoverIdx != null && hoverIdx > visible.length / 2} offsetLeft={64}>
              <div className="mb-1 font-bold">{fmtClock(hovered.tsSec)}</div>
              {workerIds.map((wid, idx) => {
                const m = hovered.workers[wid];
                if (!m) return null;
                const val =
                  metric === "tasks"
                    ? `${m.activeTasks}/${m.slotCapacity} slots`
                    : metric === "mem"
                      ? fmtBytes(m.cacheMemBytes)
                      : m.cacheHitPct != null
                        ? `${m.cacheHitPct.toFixed(1)}%`
                        : "—";
                return (
                  <div key={wid} className="flex items-center justify-between gap-4 text-[10.5px]">
                    <span className="inline-flex items-center gap-1.5">
                      <span className="inline-block h-2 w-2" style={{ background: WORKER_COLORS[idx % WORKER_COLORS.length] }} />
                      {wid}
                    </span>
                    <strong>{val}</strong>
                  </div>
                );
              })}
            </ChartTooltip>
          )}
        </div>
      )}
    </div>
  );
}

/* ============================================================================
 * 3. Worker Slot Drawer Step-Line Chart
 * ============================================================================ */

export function WorkerSlotEventsChart({
  events,
  capacity,
}: {
  events: WorkerSlotEvent[];
  capacity: number;
}) {
  const recent = events.slice(-40);
  if (recent.length === 0) {
    return (
      <div className="rounded px-3 py-4 text-center text-[11.5px]" style={{ background: "var(--surface-subtle)", color: "var(--ink-3)" }}>
        No slot arbitration transitions recorded yet.
      </div>
    );
  }

  const plot = makePlot(480, 136, 32, 12, 14, 22);
  const maxY = Math.max(capacity, 1, ...recent.map((e) => Math.max(e.occupied, e.pending)));
  const yScale = (v: number) => plot.padT + plot.plotH - (v / maxY) * plot.plotH;
  const xAt = (i: number) => (recent.length <= 1 ? plot.padL + plot.plotW / 2 : plot.padL + (i / (recent.length - 1)) * plot.plotW);

  const stepPath = recent
    .map((e, i) => {
      const x = xAt(i);
      const y = yScale(e.occupied);
      return i === 0
        ? `M ${x.toFixed(1)} ${y.toFixed(1)}`
        : `L ${x.toFixed(1)} ${yScale(recent[i - 1].occupied).toFixed(1)} L ${x.toFixed(1)} ${y.toFixed(1)}`;
    })
    .join(" ");
  const stepArea = `${stepPath} L ${xAt(recent.length - 1).toFixed(1)} ${(plot.padT + plot.plotH).toFixed(1)} L ${xAt(0).toFixed(1)} ${(plot.padT + plot.plotH).toFixed(1)} Z`;

  return (
    <div className="rounded p-2.5" style={{ background: "var(--surface-subtle)", border: "1px solid var(--border-soft)" }}>
      <div className="mb-1.5 flex items-center justify-between text-[11px]" style={{ color: "var(--ink-3)" }}>
        <span className="mono font-bold uppercase">Slot Occupancy Step Timeline</span>
        <span className="mono">cap={capacity} · {recent.length} events</span>
      </div>
      <svg viewBox={`0 0 ${plot.w} ${plot.h}`} className="block h-auto w-full">
        <HatchDefs prefix="ev" />
        <rect x={plot.padL} y={plot.padT} width={plot.plotW} height={plot.plotH} fill="var(--chart-canvas)" stroke="var(--chart-frame)" strokeWidth="1.2" />
        <line x1={plot.padL} y1={yScale(capacity)} x2={plot.w - plot.padR} y2={yScale(capacity)} stroke="var(--chart-4)" strokeWidth="1.6" strokeDasharray="4 3" />
        <text x={plot.padL - 6} y={yScale(capacity) + 3} textAnchor="end" fill="var(--ok-text)" fontSize="9.5" fontFamily="var(--font-mono)">{capacity}</text>
        <text x={plot.padL - 6} y={plot.padT + plot.plotH + 3} textAnchor="end" fill="var(--ink-3)" fontSize="9.5" fontFamily="var(--font-mono)">0</text>
        <path d={stepArea} fill="url(#ev-mint)" />
        <path d={stepPath} fill="none" stroke="var(--chart-1)" strokeWidth="2.2" />
        <rect x={plot.padL} y={plot.padT} width={plot.plotW} height={plot.plotH} fill="none" stroke="var(--chart-frame)" strokeWidth="1.2" pointerEvents="none" />
        <text x={plot.padL} y={plot.h - 5} fill="var(--ink-3)" fontSize="9.5" fontFamily="var(--font-mono)">#{recent[0].sequence}</text>
        <text x={plot.w - plot.padR} y={plot.h - 5} textAnchor="end" fill="var(--ink-3)" fontSize="9.5" fontFamily="var(--font-mono)">#{recent[recent.length - 1].sequence}</text>
      </svg>
    </div>
  );
}
