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
  { label: "+ Iceberg", dsl: 'mount lake iceberg "s3://bucket/warehouse"' },
  { label: "+ Directory", dsl: 'mount events directory "s3://bucket/events"' },
  { label: "+ Sample", dsl: 'mount tpch sample "tpch"' },
  { label: "+ S3 Secret", dsl: 'secret cred s3 { region = "us-east-1" }' },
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

export function storageBadgeForUri(uri: string | null | undefined): { scheme: string; remote: boolean } | null {
  if (!uri) return null;
  const lower = uri.toLowerCase();
  if (lower.startsWith("s3://") || lower.startsWith("s3a://")) return { scheme: "S3", remote: true };
  if (lower.startsWith("gs://") || lower.startsWith("gcs://")) return { scheme: "GCS", remote: true };
  if (lower.startsWith("az://") || lower.startsWith("abfs://") || lower.startsWith("abfss://")) {
    return { scheme: "Azure", remote: true };
  }
  if (lower.startsWith("http:") || lower.startsWith("https:")) return { scheme: "HTTP", remote: true };
  if (lower.startsWith("file://") || uri.startsWith("/") || uri.includes("/")) {
    return { scheme: "Local", remote: false };
  }
  return null;
}

export function readTabNotebookMeta(): Record<string, TabNotebookMeta> {
  try {
    const raw = window.localStorage.getItem(TAB_NOTEBOOK_META_KEY);
    if (!raw) return {};
    const parsed = JSON.parse(raw) as Record<string, TabNotebookMeta>;
    if (parsed && typeof parsed === "object") return parsed;
  } catch {
    // Ignore.
  }
  return {};
}

export function readTabExtraCells(): Record<string, NotebookCell[]> {
  try {
    const raw = window.localStorage.getItem(TAB_CELLS_KEY);
    if (!raw) return {};
    const parsed = JSON.parse(raw) as Record<string, NotebookCell[]>;
    if (parsed && typeof parsed === "object") return parsed;
  } catch {
    // Ignore.
  }
  return {};
}

export function readSavedQueries(): SavedQueryItem[] {
  try {
    const raw = window.localStorage.getItem(SAVED_QUERIES_KEY);
    if (!raw) return [];
    const parsed = JSON.parse(raw) as SavedQueryItem[];
    if (Array.isArray(parsed)) {
      return parsed.filter(
        (q) => q && typeof q.id === "string" && typeof q.title === "string" && typeof q.sql === "string",
      );
    }
  } catch {
    // Ignore.
  }
  return [];
}
