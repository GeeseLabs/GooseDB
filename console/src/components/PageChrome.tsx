import type { ReactNode } from "react";

export function AdminRequiredCard({
  pageId,
  detail,
  action,
}: {
  pageId: string;
  detail: ReactNode;
  action?: ReactNode;
}) {
  return (
    <section id={pageId} className="h-full overflow-y-auto p-6">
      <div className="nb-card mx-auto max-w-xl p-6 text-center">
        <div className="text-[14px] font-bold">Cluster Admin Scope Required</div>
        <div className="mt-1.5 text-[12.5px]" style={{ color: "var(--ink-3)" }}>
          {detail}
        </div>
        {action && <div className="mt-4 flex justify-center">{action}</div>}
      </div>
    </section>
  );
}
