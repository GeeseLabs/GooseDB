import type { JobRecord } from "../types";

export function jobHistory<T extends Pick<JobRecord, "job_id" | "state" | "sql">>(
  jobs: T[],
  status: string,
  search: string,
  selectedId: string | null,
) {
  const q = search.trim().toLowerCase();
  const filtered = jobs.filter((job) =>
    (status === "ALL" || job.state.toUpperCase() === status) &&
    (!q || job.sql.toLowerCase().includes(q) || job.job_id.toLowerCase().includes(q)),
  );
  const activeJob = filtered.find((job) => job.job_id === selectedId) ?? filtered[0] ?? null;
  return { filtered, activeJob };
}
