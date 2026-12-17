import { ChevronDown, Cpu, Download, FileSpreadsheet, Play } from "lucide-react";
import { fmtBytes, fmtMs, fmtNum, SQL_SNIPPETS, statePillTone, type SqlSnippet } from "../../lib/format";
import { buildLocalFileSelectSql, summarizeExecutionTelemetry } from "../../lib/localFiles";
import type { JobRecord, LocalFilesResponse, ResultViewQuery, SandboxPosture } from "../../types";
import { ColumnStatsPanel } from "../ColumnStatsPanel";
import { HighlightedPlan, PlansTabs, ProfileDag, RboTraceView } from "../ProfileDag";
import { ResultGrid } from "../ResultGrid";
import type { FailedStatementInfo, SqlDockTab, SucceededStatementResult } from "./types";

interface SqlResultsPaneProps {
  dockTab: SqlDockTab;
  onDockTabChange: (tab: SqlDockTab) => void;
  activeJob: JobRecord | null;
  displayJob: JobRecord | null;
  running: boolean;
  elapsedMs: number;
  runError: string | null;
  inlineIssueVisible: boolean;
  failedStatement: FailedStatementInfo | null;
  lastSucceeded: SucceededStatementResult | null;
  activeTabTitle?: string;
  ranAtMs: number | null;
  resultStale: boolean;
  activeResultView: ResultViewQuery | null;
  onResultViewChange: (view: ResultViewQuery | null) => void;
  exportOpen: boolean;
  onToggleExport: () => void;
  onCloseExport: () => void;
  onExport: (format: "csv" | "tsv" | "jsonl" | "json") => void;
  onJumpToLine: (line: number) => void;
  onRunAllStatements: () => void;
  onApplyQuickTemplate: (snippet: SqlSnippet, runImmediately: boolean) => void;
  localFiles?: LocalFilesResponse | null;
  sandbox?: SandboxPosture | null;
  onLoadAndRunSql?: (sql: string) => void;
  modKey: string;
  onToast: (msg: string, tone?: "ok" | "warn" | "err") => void;
}

const QUICK_START_IDS = ["explain-q6", "tables", "sample-query"];

export function SqlResultsPane({
  dockTab,
  onDockTabChange,
  activeJob,
  displayJob,
  running,
  elapsedMs,
  runError,
  inlineIssueVisible,
  failedStatement,
  lastSucceeded,
  activeTabTitle,
  ranAtMs,
  resultStale,
  activeResultView,
  onResultViewChange,
  exportOpen,
  onToggleExport,
  onCloseExport,
  onExport,
  onJumpToLine,
  onRunAllStatements,
  onApplyQuickTemplate,
  localFiles,
  sandbox,
  onLoadAndRunSql,
  modKey,
  onToast,
}: SqlResultsPaneProps) {
  const prog = activeJob?.progress;
  const splitPct =
    prog && prog.splits_total > 0
      ? Math.min(100, Math.round((prog.splits_done / prog.splits_total) * 100))
      : null;

  const inspectJob = activeJob ?? displayJob;
  const hasVisibleResult = Boolean(displayJob && !displayJob.explain_text && !running && dockTab === "results");
  const isProfileGroup = dockTab === "profile" || dockTab === "plans" || dockTab === "rbo";

  const hasActiveResultView = Boolean(
    activeResultView &&
      (activeResultView.sort || (activeResultView.filters && activeResultView.filters.length > 0)),
  );

  const quickTemplates = SQL_SNIPPETS.filter((s) => QUICK_START_IDS.includes(s.id));
  const quickLocalFiles = (localFiles?.files ?? []).slice(0, 4);
  const telemetry = summarizeExecutionTelemetry(inspectJob, sandbox);

  const dockTabsLeft = (
    <div className="flex h-full items-center gap-1" role="tablist" aria-label="SQL output views">
      <button
        role="tab"
        aria-selected={dockTab === "results"}
        className={`tab-btn ${dockTab === "results" ? "active" : ""}`}
        onClick={() => onDockTabChange("results")}
      >
        Results
      </button>
      <button
        role="tab"
        aria-selected={dockTab === "stats"}
        className={`tab-btn ${dockTab === "stats" ? "active" : ""}`}
        disabled={!displayJob || Boolean(displayJob.explain_text)}
        onClick={() => onDockTabChange("stats")}
      >
        Column Stats
      </button>
      <button
        role="tab"
        aria-selected={isProfileGroup}
        className={`tab-btn ${isProfileGroup ? "active" : ""}`}
        disabled={!inspectJob}
        onClick={() => onDockTabChange("profile")}
      >
        Profile
      </button>
    </div>
  );

  const exportControl = displayJob && !displayJob.explain_text && (
    <div className="flex items-center gap-1">
      {telemetry && (
        <button
          id="btn-inspect-plan-spill"
          className="soft-btn soft-btn-outlined !h-6 !px-2 !text-[11px]"
          title="Inspect physical execution plan, operator timings, and memory/spill diagnostics"
          onClick={() => onDockTabChange("profile")}
        >
          <Cpu size={11} />
          <span className="mono">{fmtMs(telemetry.wallMs)}</span>
          {telemetry.isSpilled ? (
            <span className="pill warn !py-0 !text-[10px]">
              Spill {telemetry.spilledBytes > 0 ? fmtBytes(telemetry.spilledBytes) : "active"}
            </span>
          ) : (
            <span className="hidden sm:inline" style={{ color: "var(--ink-3)" }}>
              · In-Memory
            </span>
          )}
        </button>
      )}
      <button
        id="export-csv"
        className="soft-btn soft-btn-outlined !h-6 !px-2 !text-[11px]"
        title={
          hasActiveResultView
            ? "Export active sorted/filtered full result as CSV"
            : "Export full result as CSV"
        }
        onClick={() => onExport("csv")}
      >
        <Download size={11} />
        {hasActiveResultView ? "Export view CSV" : "Export CSV"}
      </button>
      <div className="relative">
        <button
          className="soft-btn soft-btn-outlined !h-6 !px-1.5 !text-[11px]"
          onClick={(e) => {
            e.stopPropagation();
            onToggleExport();
          }}
        >
          <span className="sr-only">Other export formats</span>
          <ChevronDown size={11} />
        </button>
        {exportOpen && (
          <div
            className="nb-modal absolute top-[calc(100%+4px)] right-0 z-30 flex w-[160px] flex-col gap-0.5 p-1"
            onClick={(e) => e.stopPropagation()}
          >
            <button
              id="export-jsonl"
              className="soft-btn justify-start !h-7 !text-[11.5px]"
              onClick={() => {
                onCloseExport();
                onExport("jsonl");
              }}
            >
              <Download size={11} />
              Download JSONL
            </button>
            <button
              className="soft-btn justify-start !h-7 !text-[11.5px]"
              onClick={() => {
                onCloseExport();
                onExport("tsv");
              }}
            >
              <Download size={11} />
              Download TSV
            </button>
            <button
              className="soft-btn justify-start !h-7 !text-[11.5px]"
              onClick={() => {
                onCloseExport();
                onExport("json");
              }}
            >
              <Download size={11} />
              Download JSON
            </button>
          </div>
        )}
      </div>
    </div>
  );

  return (
    <div className="nb-card min-h-0 flex-1">
      {!hasVisibleResult && (
        <div
          className="flex h-[38px] shrink-0 items-center justify-between gap-3 px-3.5"
          style={{ background: "var(--surface-subtle)", borderBottom: "1px solid var(--border-soft)" }}
        >
          {dockTabsLeft}
          <div className="flex items-center gap-1.5">
            {isProfileGroup && inspectJob && (
              <div className="nb-seg mr-1" role="group" aria-label="Profile subviews">
                <button
                  className={dockTab === "profile" ? "active" : ""}
                  onClick={() => onDockTabChange("profile")}
                >
                  DAG
                </button>
                <button
                  className={dockTab === "plans" ? "active" : ""}
                  onClick={() => onDockTabChange("plans")}
                >
                  Plans
                </button>
                {(inspectJob.rbo_trace?.length ?? 0) > 0 && (
                  <button
                    className={dockTab === "rbo" ? "active" : ""}
                    onClick={() => onDockTabChange("rbo")}
                  >
                    RBO ({inspectJob.rbo_trace!.length})
                  </button>
                )}
              </div>
            )}
            {running ? (
              <span className="pill info">
                {activeJob?.progress?.phase || activeJob?.state || "RUNNING"} · {(elapsedMs / 1000).toFixed(1)}s
                {activeJob?.progress?.bytes_scanned ? ` · ${fmtBytes(activeJob.progress.bytes_scanned)}` : ""}
              </span>
            ) : activeJob ? (
              <>
                {activeJob.state.toUpperCase() !== "SUCCEEDED" && (
                  <span className={`pill ${statePillTone(activeJob.state)}`}>{activeJob.state}</span>
                )}
                {exportControl}
              </>
            ) : null}
          </div>
        </div>
      )}

      <div className="min-h-0 flex-1 overflow-auto">
        {dockTab === "results" && (
          <div className="flex h-full flex-col">
            {running && (
              <div
                className="mx-3 mt-3 flex flex-col gap-2 rounded px-3.5 py-2.5 text-[12px]"
                style={{
                  background: "var(--info-soft)",
                  color: "var(--info-text)",
                  border: "1px solid var(--info)",
                }}
              >
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <div className="flex flex-wrap items-center gap-2 font-bold">
                    <span>{prog?.phase || activeJob?.state || "RUNNING"}</span>
                    <span className="mono">{(elapsedMs / 1000).toFixed(1)}s</span>
                    {prog && prog.total_stages > 0 && (
                      <span className="mono">
                        · Stage {prog.current_stage}/{prog.total_stages}
                      </span>
                    )}
                    {prog && prog.active_workers > 0 && (
                      <span className="mono">· {prog.active_workers} workers</span>
                    )}
                  </div>
                  <div className="mono flex flex-wrap items-center gap-2 text-[11px]">
                    {prog && prog.bytes_scanned > 0 && (
                      <span>
                        Scan {fmtBytes(prog.bytes_scanned)}
                        {prog.estimated_scan_bytes > 0 ? ` / ~${fmtBytes(prog.estimated_scan_bytes)}` : ""}
                      </span>
                    )}
                    {prog && prog.rows_scanned > 0 && <span>· {fmtNum(prog.rows_scanned)} rows</span>}
                    {prog && prog.spilled_bytes > 0 && (
                      <span className="pill warn">Spill {fmtBytes(prog.spilled_bytes)}</span>
                    )}
                  </div>
                </div>
                {splitPct != null && (
                  <div className="flex items-center gap-2">
                    <div className="bar-track flex-1" style={{ height: 6 }}>
                      <div className="bar-seg" style={{ width: `${splitPct}%`, background: "var(--info)" }} />
                    </div>
                    <span className="mono text-[10.5px] font-bold">
                      {prog?.splits_done}/{prog?.splits_total} splits ({splitPct}%)
                    </span>
                  </div>
                )}
              </div>
            )}

            {failedStatement && displayJob && !running && (
              <div className="statement-fail-banner" role="alert">
                <span className="statement-fail-title">
                  {failedStatement.total > 1
                    ? `Statement ${failedStatement.index} of ${failedStatement.total} failed`
                    : "Statement failed"}
                  {inlineIssueVisible ? "" : ":"}
                </span>
                {!inlineIssueVisible && <span className="statement-fail-msg">{failedStatement.message}</span>}
                {lastSucceeded && lastSucceeded.statementTotal > 1 && (
                  <>
                    <span className="statement-fail-sep" aria-hidden="true">
                      ·
                    </span>
                    <span className="statement-fail-note">
                      Showing Statement {lastSucceeded.statementIndex} result below
                    </span>
                  </>
                )}
                {failedStatement.line != null && (
                  <>
                    <span className="statement-fail-sep" aria-hidden="true">
                      ·
                    </span>
                    <button className="statement-fail-jump" onClick={() => onJumpToLine(failedStatement.line!)}>
                      Jump to line {failedStatement.line}
                    </button>
                  </>
                )}
              </div>
            )}

            {activeJob?.sink_summary && (
              <div
                className="mx-3 mt-3 flex flex-wrap items-center gap-3 rounded px-3.5 py-2 text-[12px]"
                style={{ background: "var(--ok-soft)", color: "var(--ok-text)" }}
              >
                <strong>Sink Committed</strong>
                {activeJob.sink_summary.location && (
                  <span className="mono">{activeJob.sink_summary.location}</span>
                )}
                {activeJob.sink_summary.rows_written != null && (
                  <span className="mono">{fmtNum(activeJob.sink_summary.rows_written)} rows</span>
                )}
                {activeJob.sink_summary.bytes_written != null && (
                  <span className="mono">{fmtBytes(activeJob.sink_summary.bytes_written)}</span>
                )}
              </div>
            )}

            {activeJob?.explain_text ? (
              <div className="p-3.5">
                <HighlightedPlan text={activeJob.explain_text} />
              </div>
            ) : displayJob && !running ? (
              <ResultGrid
                key={displayJob.job_id}
                job={displayJob}
                runTitle={
                  lastSucceeded && lastSucceeded.statementTotal > 1
                    ? `${activeTabTitle ?? "Query"} · Statement ${lastSucceeded.statementIndex}`
                    : activeTabTitle
                }
                ranAtMs={lastSucceeded?.ranAtMs ?? ranAtMs}
                stale={resultStale}
                headerLeft={dockTabsLeft}
                headerRight={exportControl}
                onViewChange={onResultViewChange}
                toast={onToast}
              />
            ) : failedStatement && !running ? (
              <div className="statement-fail-card" role="alert">
                <div className="statement-fail-card-title">
                  {failedStatement.total > 1
                    ? `Statement ${failedStatement.index} of ${failedStatement.total} failed`
                    : "Statement failed"}
                </div>
                <div className="statement-fail-card-msg">
                  {inlineIssueVisible
                    ? "Error details are highlighted inline in the SQL editor above."
                    : failedStatement.message}
                </div>
                <div className="flex items-center gap-2 pt-1">
                  {failedStatement.line != null && (
                    <button
                      className="soft-btn soft-btn-outlined !h-7 !text-[12px]"
                      onClick={() => onJumpToLine(failedStatement.line!)}
                    >
                      Jump to line {failedStatement.line}
                    </button>
                  )}
                  {failedStatement.total > 1 && (
                    <button
                      className="soft-btn soft-btn-outlined !h-7 !text-[12px]"
                      onClick={onRunAllStatements}
                    >
                      Run all statements
                    </button>
                  )}
                </div>
              </div>
            ) : !runError && !running ? (
              <div className="flex flex-1 flex-col items-center justify-center gap-3 p-8 text-center">
                <div className="text-[13px] font-semibold" style={{ color: "var(--ink-2)" }}>
                  Ready to run SQL
                </div>
                <div className="text-[12px]" style={{ color: "var(--ink-3)" }}>
                  Press <span className="pill">{modKey} + Enter</span> to run the active statement or selection, or{" "}
                  <span className="pill">Shift + {modKey} + Enter</span> to run all statements.
                </div>
                {quickLocalFiles.length > 0 && onLoadAndRunSql && (
                  <div className="mt-1 flex max-w-[640px] flex-wrap items-center justify-center gap-2">
                    {quickLocalFiles.map((file) => (
                      <button
                        key={file.path}
                        className="soft-btn soft-btn-outlined !h-7 !px-2.5 !text-[11.5px]"
                        title={`Query ${file.rel_path} (${fmtBytes(file.size_bytes)})`}
                        onClick={() => onLoadAndRunSql(buildLocalFileSelectSql(file.path))}
                      >
                        <FileSpreadsheet size={11} />
                        <span className="mono max-w-[180px] truncate">{file.name}</span>
                        <span className="mono text-[10px]" style={{ color: "var(--ink-3)" }}>
                          {file.kind.toUpperCase()}
                        </span>
                      </button>
                    ))}
                  </div>
                )}
                <div className="mt-1 flex flex-wrap items-center justify-center gap-2">
                  {quickTemplates.map((tpl) => (
                    <button
                      key={tpl.id}
                      data-template={tpl.isTemplate ? "true" : undefined}
                      className="soft-btn soft-btn-outlined !h-7 !px-2.5 !text-[11.5px]"
                      title={tpl.description}
                      onClick={() => onApplyQuickTemplate(tpl, true)}
                    >
                      <Play size={10} fill="currentColor" />
                      {tpl.label}
                    </button>
                  ))}
                </div>
              </div>
            ) : null}
          </div>
        )}

        {dockTab === "stats" && displayJob && !displayJob.explain_text && (
          <ColumnStatsPanel
            jobId={displayJob.job_id}
            schema={displayJob.schema}
            rows={[]}
            offset={0}
            totalRows={displayJob.total_rows}
            filters={activeResultView?.filters}
            variant="full"
          />
        )}

        {dockTab === "profile" && (
          <ProfileDag
            profile={inspectJob?.profile}
            job={inspectJob}
            sandbox={sandbox}
            running={running}
          />
        )}
        {dockTab === "rbo" && <RboTraceView trace={inspectJob?.rbo_trace} />}
        {dockTab === "plans" && (
          <PlansTabs
            logical={inspectJob?.logical_plan}
            optimized={inspectJob?.optimized_plan}
            physical={inspectJob?.physical_plan}
          />
        )}
      </div>
    </div>
  );
}
