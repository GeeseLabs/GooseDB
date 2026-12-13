import { SlidersHorizontal } from "lucide-react";
import { fmtBytes, fmtMs } from "../../lib/format";
import type { SandboxPosture } from "../../types";
import { DEFAULT_LIMITS, type TabLimits } from "./types";

interface LimitsPopoverProps {
  open: boolean;
  onToggle: () => void;
  limits: TabLimits;
  activeCount: number;
  sandbox: SandboxPosture | null;
  onChange: (next: TabLimits) => void;
}

export function LimitsPopover({
  open,
  onToggle,
  limits,
  activeCount,
  sandbox,
  onChange,
}: LimitsPopoverProps) {
  return (
    <div className="relative">
      <button
        id="btn-sql-limits"
        className={`soft-btn !h-7 !px-2 !text-[11.5px] ${activeCount > 0 ? "result-btn-active" : ""}`}
        title="Per-query timeout, memory & scan byte limits"
        onClick={(e) => {
          e.stopPropagation();
          onToggle();
        }}
      >
        <SlidersHorizontal size={12} />
        <span className="hidden sm:inline">Limits</span>
        {activeCount > 0 && <span className="pill info !px-1.5 !py-0 !text-[10px]">{activeCount}</span>}
      </button>
      {open && (
        <div
          className="nb-modal absolute top-[calc(100%+6px)] right-0 z-40 flex w-[256px] flex-col gap-2.5 p-3"
          onClick={(e) => e.stopPropagation()}
        >
          <div className="flex items-center justify-between">
            <span className="mono text-[11px] font-bold uppercase">Per-Query Limits</span>
            <button
              className="text-[11px] underline"
              style={{ color: "var(--ink-3)" }}
              onClick={() => onChange({ ...DEFAULT_LIMITS })}
            >
              Reset
            </button>
          </div>
          <label className="flex flex-col gap-1 text-[11.5px]">
            <span style={{ color: "var(--ink-3)" }}>
              Timeout (ms){sandbox?.default_timeout_ms ? ` · ceiling ${fmtMs(sandbox.default_timeout_ms)}` : ""}
            </span>
            <input
              className="nb-input mono !h-7 text-[11.5px]"
              placeholder="e.g. 30000"
              value={limits.timeoutMs}
              onChange={(e) => onChange({ ...limits, timeoutMs: e.target.value })}
            />
          </label>
          <label className="flex flex-col gap-1 text-[11.5px]">
            <span style={{ color: "var(--ink-3)" }}>
              Memory limit{sandbox?.memory_limit_bytes ? ` · ceiling ${fmtBytes(sandbox.memory_limit_bytes)}` : ""}
            </span>
            <input
              className="nb-input mono !h-7 text-[11.5px]"
              placeholder="e.g. 2 GiB"
              value={limits.memoryLimit}
              onChange={(e) => onChange({ ...limits, memoryLimit: e.target.value })}
            />
          </label>
          <label className="flex flex-col gap-1 text-[11.5px]">
            <span style={{ color: "var(--ink-3)" }}>
              Max scan bytes
              {sandbox?.default_max_scan_bytes ? ` · ceiling ${fmtBytes(sandbox.default_max_scan_bytes)}` : ""}
            </span>
            <input
              className="nb-input mono !h-7 text-[11.5px]"
              placeholder="e.g. 10 GiB"
              value={limits.maxScanBytes}
              onChange={(e) => onChange({ ...limits, maxScanBytes: e.target.value })}
            />
          </label>
        </div>
      )}
    </div>
  );
}
