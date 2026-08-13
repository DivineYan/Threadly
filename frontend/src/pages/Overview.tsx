import { useQuery } from "@tanstack/react-query";
import { Activity, CheckCircle2, XCircle, Loader } from "lucide-react";
import { AppShell } from "../components/AppShell";
import { Card, CardHeader, StatusDot } from "../components/ui";
import { api, type Job } from "../lib/api";

export function Overview() {
  const { data: jobs } = useQuery({
    queryKey: ["jobs", "overview"],
    queryFn: () => api.get<{ jobs: Job[] }>("/api/v1/jobs?limit=200"),
    refetchInterval: 3000,
  });

  const all = jobs?.jobs ?? [];
  const queued = all.filter((j) => j.status === "queued").length;
  const running = all.filter((j) => j.status === "running").length;
  const failed = all.filter((j) => j.status === "failed").length;
  const succeeded = all.filter((j) => j.status === "succeeded").length;

  const cards = [
    { label: "Queued", value: queued, icon: Activity, status: "queued" as const },
    { label: "Running", value: running, icon: Loader, status: "running" as const, pulse: true },
    { label: "Succeeded", value: succeeded, icon: CheckCircle2, status: "ok" as const },
    { label: "Failed", value: failed, icon: XCircle, status: "err" as const },
  ];

  return (
    <AppShell title="Overview" subtitle="System pulse — real-time job orchestration">
      <div className="grid grid-cols-2 md:grid-cols-4 gap-4">
        {cards.map((c) => (
          <Card key={c.label} className="p-6">
            <div className="flex items-center justify-between">
              <span className="meta-label">{c.label}</span>
              <c.icon size={16} strokeWidth={1.5} className="text-ink-faint" />
            </div>
            <div className="mt-3 flex items-baseline gap-2">
              <span className="text-[32px] font-semibold text-ink tabular-nums tracking-tight leading-none">
                {c.value}
              </span>
              <StatusDot status={c.status} pulse={c.pulse} />
            </div>
          </Card>
        ))}
      </div>

      <div className="mt-8 grid grid-cols-1 lg:grid-cols-2 gap-6">
        <Card>
          <CardHeader title="Recent Jobs" meta="Latest 8 across all businesses" />
          <div className="divide-y divide-line">
            {all.slice(0, 8).map((j) => (
              <div key={j.id} className="px-6 py-3 flex items-center justify-between">
                <div className="flex items-center gap-3">
                  <StatusDot
                    status={j.status === "succeeded" ? "ok" : j.status === "failed" ? "err" : j.status === "running" ? "running" : "queued"}
                    pulse={j.status === "running"}
                  />
                  <div>
                    <p className="text-sm font-medium text-ink">{j.business}</p>
                    <p className="text-xs text-ink-faint mono">{j.template_code}</p>
                  </div>
                </div>
                <span className="text-xs text-ink-soft">{j.status}</span>
              </div>
            ))}
            {all.length === 0 && <div className="py-12 text-center text-ink-faint text-sm">No jobs yet</div>}
          </div>
        </Card>

        <Card>
          <CardHeader title="Business Lines" meta="Active orchestration domains" />
          <div className="p-6 space-y-4">
            {["fulfillment", "image", "analysis"].map((b) => {
              const cnt = all.filter((j) => j.business === b).length;
              const ok = all.filter((j) => j.business === b && j.status === "succeeded").length;
              const pct = cnt ? Math.round((ok / cnt) * 100) : 0;
              return (
                <div key={b}>
                  <div className="flex items-center justify-between mb-1.5">
                    <span className="text-sm font-medium text-ink capitalize">{b}</span>
                    <span className="text-xs text-ink-soft tabular-nums">{ok}/{cnt} · {pct}%</span>
                  </div>
                  <div className="h-1 bg-surface-alt rounded-full overflow-hidden">
                    <div className="h-full bg-accent transition-base" style={{ width: `${pct}%` }} />
                  </div>
                </div>
              );
            })}
          </div>
        </Card>
      </div>
    </AppShell>
  );
}
