import { useState } from "react";
import { useQuery, useMutation, useQueryClient } from "@tanstack/react-query";
import { X, GitBranch, Ban, Play } from "lucide-react";
import { AppShell } from "../components/AppShell";
import { Card, Table, Th, Td, Tr, Button, StatusBadge, Empty, fmtDur, fmtTime } from "../components/ui";
import { api, type Job, type Span } from "../lib/api";
import { clsx } from "clsx";

export function Jobs() {
  const qc = useQueryClient();
  const [selected, setSelected] = useState<Job | null>(null);
  const [filter, setFilter] = useState<string>("");

  const { data: jobs } = useQuery({
    queryKey: ["jobs", filter],
    queryFn: () => api.get<{ jobs: Job[] }>(`/api/v1/jobs?limit=100${filter ? `&status=${filter}` : ""}`),
    refetchInterval: 2000,
  });

  const { data: trace } = useQuery({
    queryKey: ["trace", selected?.id],
    queryFn: () => api.get<{ run_id: string; spans: Span[] }>(`/api/v1/jobs/${selected?.id}/trace`),
    enabled: !!selected,
  });

  const cancelMut = useMutation({
    mutationFn: (id: string) => api.post(`/api/v1/jobs/${id}/cancel`),
    onSuccess: () => qc.invalidateQueries({ queryKey: ["jobs"] }),
  });
  const resumeMut = useMutation({
    mutationFn: (id: string) => api.post(`/api/v1/jobs/${id}/resume`),
    onSuccess: () => qc.invalidateQueries({ queryKey: ["jobs"] }),
  });

  const all = jobs?.jobs ?? [];
  const filters = ["", "queued", "running", "succeeded", "failed"];

  return (
    <AppShell title="Jobs" subtitle="Orchestration queue & execution traces">
      <div className="flex items-center gap-2 mb-4">
        {filters.map((f) => (
          <button
            key={f || "all"}
            onClick={() => setFilter(f)}
            className={clsx(
              "transition-base h-8 px-3 rounded-[4px] text-[13px] font-medium border",
              filter === f
                ? "bg-ink text-surface border-ink"
                : "bg-transparent text-ink-soft border-line-strong hover:bg-surface-alt hover:text-ink",
            )}
          >
            {f || "All"}
          </button>
        ))}
      </div>

      <Card>
        {all.length === 0 ? (
          <Empty text="No jobs match this filter" />
        ) : (
          <Table>
            <thead>
              <tr>
                <Th>Status</Th><Th>Business</Th><Th>Template</Th><Th>Priority</Th>
                <Th>Duration</Th><Th>Created</Th>
              </tr>
            </thead>
            <tbody>
              {all.map((j) => {
                const dur = j.started_at && j.finished_at
                  ? new Date(j.finished_at).getTime() - new Date(j.started_at).getTime()
                  : null;
                return (
                  <Tr key={j.id} onClick={() => setSelected(j)}>
                    <Td><StatusBadge status={j.status} /></Td>
                    <Td className="font-medium">{j.business}</Td>
                    <Td className="mono text-ink-soft">{j.template_code}</Td>
                    <Td className="tabular-nums text-ink-soft">{j.priority}</Td>
                    <Td className="tabular-nums text-ink-soft">{fmtDur(dur)}</Td>
                    <Td className="text-ink-faint">{fmtTime(j.created_at)}</Td>
                  </Tr>
                );
              })}
            </tbody>
          </Table>
        )}
      </Card>

      {/* 右抽屉 */}
      {selected && (
        <>
          <div className="fixed inset-0 bg-ink/10 transition-base" onClick={() => setSelected(null)} />
          <div className="fixed right-0 top-0 h-full w-[440px] bg-surface border-l border-line shadow-sm overflow-y-auto transition-base"
               style={{ animation: "slideIn 200ms ease-out" }}>
            <div className="h-14 px-6 border-b border-line flex items-center justify-between">
              <div className="flex items-center gap-2">
                <GitBranch size={16} strokeWidth={1.5} className="text-ink-faint" />
                <span className="text-[15px] font-semibold">Job Detail</span>
              </div>
              <button onClick={() => setSelected(null)} className="text-ink-faint hover:text-ink transition-base">
                <X size={18} strokeWidth={1.5} />
              </button>
            </div>

            <div className="p-6 space-y-5">
              <div>
                <p className="meta-label mb-1">Job ID</p>
                <p className="mono text-xs text-ink-soft break-all">{selected.id}</p>
              </div>
              <div className="grid grid-cols-2 gap-4">
                <div>
                  <p className="meta-label mb-1">Status</p>
                  <StatusBadge status={selected.status} />
                </div>
                <div>
                  <p className="meta-label mb-1">Business</p>
                  <p className="text-sm font-medium capitalize">{selected.business}</p>
                </div>
                <div>
                  <p className="meta-label mb-1">Template</p>
                  <p className="mono text-xs">{selected.template_code} · v{selected.template_version}</p>
                </div>
                <div>
                  <p className="meta-label mb-1">Trigger</p>
                  <p className="text-sm">{selected.trigger_source}</p>
                </div>
              </div>

              {selected.error && (
                <div className="p-3 bg-err/5 border-l-2 border-err/40 rounded-r-[4px]">
                  <p className="meta-label text-err mb-1">Error</p>
                  <p className="text-xs text-ink-soft break-words">{selected.error}</p>
                </div>
              )}

              {/* 操作 */}
              <div className="flex gap-2 pt-2">
                {selected.status === "running" && (
                  <Button variant="danger" onClick={() => cancelMut.mutate(selected.id)}>
                    <Ban size={14} strokeWidth={1.5} /> Cancel
                  </Button>
                )}
                {["failed", "running"].includes(selected.status) && (
                  <Button variant="ghost" onClick={() => resumeMut.mutate(selected.id)}>
                    <Play size={14} strokeWidth={1.5} /> Resume
                  </Button>
                )}
              </div>

              {/* Span 树 */}
              <div className="pt-2">
                <p className="meta-label mb-3">Execution Trace</p>
                {trace && trace.spans.length > 0 ? (
                  <SpanTree spans={trace.spans} />
                ) : (
                  <p className="text-xs text-ink-faint">No trace data</p>
                )}
              </div>
            </div>
          </div>
          <style>{`@keyframes slideIn { from { transform: translateX(20px); opacity: 0 } to { transform: translateX(0); opacity: 1 } }`}</style>
        </>
      )}
    </AppShell>
  );
}

function SpanTree({ spans }: { spans: Span[] }) {
  const roots = spans.filter((s) => !s.parent_span_id);
  const childrenOf = (id: string) => spans.filter((s) => s.parent_span_id === id);

  const render = (s: Span, depth: number): React.ReactNode => {
    const kids = childrenOf(s.id);
    const isError = s.status === "err" || s.status === "failed";
    return (
      <div key={s.id}>
        <div
          className="flex items-center gap-2 py-1.5 transition-base hover:bg-surface-alt rounded-[3px] px-1"
          style={{ paddingLeft: `${depth * 16 + 4}px` }}
        >
          {depth > 0 && <span className="text-ink-faint" style={{ marginLeft: -10 }}>└</span>}
          <span className={clsx("w-1.5 h-1.5 rounded-full", isError ? "bg-err" : s.status === "ok" || s.status === "succeeded" ? "bg-ok" : "bg-ink-faint")} />
          <span className="mono text-xs text-ink">{s.name}</span>
          <span className="text-[11px] text-ink-faint tabular-nums ml-auto">{fmtDur(s.duration_ms)}</span>
          {s.iteration != null && <span className="text-[10px] text-ink-faint">iter {s.iteration}</span>}
        </div>
        {kids.map((k) => render(k, depth + 1))}
      </div>
    );
  };

  return <div className="border border-line rounded-[4px] p-2 bg-canvas/50">{roots.map((r) => render(r, 0))}</div>;
}
