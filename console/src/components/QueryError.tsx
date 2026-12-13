import { RefreshCw } from "lucide-react";
import type { EditorIssue } from "../lib/editorIssue";
import { formatErrorGuidance } from "../lib/posture";
import type { SandboxPosture } from "../types";

interface QueryErrorProps {
  state: { runError: string | null; runErrorCode?: string | null; issue: EditorIssue | null };
  sql: string;
  sandbox: SandboxPosture | null;
  onRetry?: () => void;
}

export function QueryError({ state, sql, sandbox, onRetry }: QueryErrorProps) {
  const { runError, runErrorCode, issue } = state;
  if (!runError || (issue && issue.document !== sql)) return null;

  // The editor already displays errors with a source location inline.
  const hint = formatErrorGuidance(runErrorCode, sandbox);
  const expired = runErrorCode === "EXPIRED" && !!onRetry;
  return (
    <>
      {issue?.from == null && (
        <details className="query-error" open={expired}>
          <summary>
            <span className="query-error-msg">{runError.split("\n")[0]}</span>
            <span className="query-error-toggle">Details</span>
          </summary>
          <pre>{runError}</pre>
          {expired && (
            <div className="px-3 pb-2">
              <button
                className="soft-btn soft-btn-outlined !h-6 !px-2 !text-[11px]"
                onClick={onRetry}
              >
                <RefreshCw size={11} />
                Re-run upstream & retry
              </button>
            </div>
          )}
        </details>
      )}
      {hint && <div className="query-error-hint">{hint}</div>}
    </>
  );
}
