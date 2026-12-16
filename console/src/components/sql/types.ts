import type { EditorIssue } from "../../lib/editorIssue";
import type { NotebookCell } from "../../lib/notebook";
import type { ParamEntry } from "../../lib/sql";
import type { TableSummaryTarget } from "../../lib/tableSummary";
import type { JobRecord, StageExecutionMode } from "../../types";

export interface SqlWorksheetTab {
  id: string;
  title: string;
  sql: string;
}

export interface SavedQueryItem {
  id: string;
  title: string;
  sql: string;
  updatedAtMs: number;
}

export interface TabLimits {
  timeoutMs: string;
  memoryLimit: string;
  maxScanBytes: string;
}

export interface FailedStatementInfo {
  index: number;
  total: number;
  line: number | null;
  message: string;
}

export interface SucceededStatementResult {
  job: JobRecord;
  statementIndex: number;
  statementTotal: number;
  ranAtMs: number;
}

export type SqlDockTab = "results" | "stats" | "profile" | "rbo" | "plans";
export type ExplorerTab = "catalog" | "notebooks" | "saved" | "history";

export interface TabExecutionState {
  dockTab: SqlDockTab;
  activeJob: JobRecord | null;
  runError: string | null;
  runErrorCode: string | null;
  issue: EditorIssue | null;
  failedStatement: FailedStatementInfo | null;
  lastSucceeded: SucceededStatementResult | null;
  executedSql: string | null;
  ranAtMs: number | null;
  stageMode: StageExecutionMode;
  params: Record<string, ParamEntry>;
  limits: TabLimits;
}

export interface TabNotebookMeta {
  firstCellName?: string;
  title?: string;
  filename?: string;
  forceNotebook?: boolean;
}

export interface CatalogGroup {
  ns: string;
  items: TableSummaryTarget[];
}

export const DEFAULT_LIMITS: TabLimits = { timeoutMs: "", memoryLimit: "", maxScanBytes: "" };

export const SAVED_QUERIES_KEY = "goose_console_saved_queries";
export const TAB_CELLS_KEY = "goose_console_tab_cells";
export const TAB_NOTEBOOK_META_KEY = "goose_console_tab_notebook_meta";

export const WORKSPACE_TEMPLATES: { label: string; dsl: string }[] = [
  { label: "+ Iceberg", dsl: '[catalogs.lake]\ntype = "iceberg"\nuri = "s3://bucket/warehouse"' },
  { label: "+ Directory", dsl: '[catalogs.events]\ntype = "directory"\nuri = "s3://bucket/events"' },
  { label: "+ Sample", dsl: '[catalogs.tpch]\ntype = "sample"\ndataset = "tpch"' },
  { label: "+ View", dsl: '[views.example]\nsql = "SELECT 1 AS id"' },
];

export function defaultTabState(): TabExecutionState {
  return {
    dockTab: "results",
    activeJob: null,
    runError: null,
    runErrorCode: null,
    issue: null,
    failedStatement: null,
    lastSucceeded: null,
    executedSql: null,
    ranAtMs: null,
    stageMode: "auto",
    params: {},
    limits: { ...DEFAULT_LIMITS },
  };
}

/**
 * Determine visible tabs for the collapsible SQL left sidebar.
 * Notebooks tab is hidden when the server explicitly sets notebooks_enabled === false.
 */
export function getVisibleSidebarTabs(notebooksEnabled?: boolean | null): ExplorerTab[] {
  return notebooksEnabled === false
    ? ["catalog", "saved", "history"]
    : ["catalog", "notebooks", "saved", "history"];
}

export function lineNumberAtOffset(doc: string, offset: number | null): number | null {
  if (offset === null || offset < 0) return null;
  let line = 1;
  for (let i = 0; i < offset && i < doc.length; i += 1) {
    if (doc[i] === "\n") line += 1;
  }
  return line;
}

export { storageBadgeForUri } from "../../lib/tableSummary.ts";

function readStoredJson<T>(key: string, fallback: T, parse: (raw: unknown) => T | null): T {
  try {
    const raw = window.localStorage.getItem(key);
    if (!raw) return fallback;
    return parse(JSON.parse(raw)) ?? fallback;
  } catch {
    return fallback;
  }
}

export function readTabNotebookMeta(): Record<string, TabNotebookMeta> {
  return readStoredJson(TAB_NOTEBOOK_META_KEY, {}, (v) =>
    v && typeof v === "object" ? (v as Record<string, TabNotebookMeta>) : null,
  );
}

export function readTabExtraCells(): Record<string, NotebookCell[]> {
  return readStoredJson(TAB_CELLS_KEY, {}, (v) =>
    v && typeof v === "object" ? (v as Record<string, NotebookCell[]>) : null,
  );
}

export function readSavedQueries(): SavedQueryItem[] {
  return readStoredJson(SAVED_QUERIES_KEY, [], (v) =>
    Array.isArray(v)
      ? (v as SavedQueryItem[]).filter(
          (q) => q && typeof q.id === "string" && typeof q.title === "string" && typeof q.sql === "string",
        )
      : null,
  );
}
