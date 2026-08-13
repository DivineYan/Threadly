import { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { Columns2, BarChart3 } from "lucide-react";
import { AppShell } from "../components/AppShell";
import { Card, CardHeader, Table, Th, Td, Tr, Empty, StatusBadge } from "../components/ui";
import { api, type AnalysisResult } from "../lib/api";
import { clsx } from "clsx";

export function Analysis() {
  const [selSnapshot, setSelSnapshot] = useState<string | null>(null);

  const { data: results } = useQuery({
    queryKey: ["analysis", "results"],
    queryFn: () => api.get<{ results: AnalysisResult[] }>("/api/v1/analysis/results?limit=50"),
  });
  const { data: compare } = useQuery({
    queryKey: ["analysis", "compare", selSnapshot],
    queryFn: () => api.get<{ snapshot_fingerprint: string; variants: Array<{ version: string | null; main_cause: string; breakdown: Record<string, { count: number; pct: number }> | undefined; confidence: number | undefined; sample_count: number }> }>(`/api/v1/analysis/compare?snapshot=${selSnapshot}`),
    enabled: !!selSnapshot,
  });

  const all = results?.results ?? [];
  const snapshots = [...new Set(all.map((r) => r.snapshot_fingerprint))];

  return (
    <AppShell title="Analysis" subtitle="Attribution results & caliber comparison">
      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        {/* 结果列表 */}
        <Card>
          <CardHeader title="Results" meta="Recent analysis runs" />
          {all.length === 0 ? <Empty text="No analysis results yet" /> : (
            <Table>
              <thead><tr><Th>Snapshot</Th><Th>Caliber</Th><Th>Main Cause</Th><Th>Samples</Th></tr></thead>
              <tbody>
                {all.map((r) => (
                  <Tr key={r.id} onClick={() => setSelSnapshot(r.snapshot_fingerprint)}>
                    <Td className="mono text-xs">{r.snapshot_fingerprint.slice(0, 12)}</Td>
                    <Td className="font-medium">{r.prompt_version || "?"}</Td>
                    <Td><StatusBadge status={r.result?.main_cause === "logistics" ? "running" : "ok"} /></Td>
                    <Td className="tabular-nums text-ink-soft">{r.sample_count}</Td>
                  </Tr>
                ))}
              </tbody>
            </Table>
          )}
        </Card>

        {/* 对比视图 */}
        <Card>
          <CardHeader
            title="Caliber Comparison"
            meta={selSnapshot ? `Snapshot ${selSnapshot.slice(0, 12)}` : "Select a result to compare"}
          />
          {compare && compare.variants.length > 1 ? (
            <div className="p-6 space-y-5">
              {compare.variants.map((v, i) => (
                <div key={i}>
                  <div className="flex items-center justify-between mb-2">
                    <span className="text-sm font-medium text-ink">Caliber {v.version}</span>
                    <span className="text-xs text-ink-soft">main: {v.main_cause}</span>
                  </div>
                  <div className="space-y-1.5">
                    {v.breakdown && Object.entries(v.breakdown).map(([cat, d]) => (
                      <div key={cat} className="flex items-center gap-2">
                        <span className="text-[11px] text-ink-soft w-16 capitalize">{cat}</span>
                        <div className="flex-1 h-2 bg-surface-alt rounded-full overflow-hidden">
                          <div
                            className={clsx("h-full transition-base", cat === v.main_cause ? "bg-accent" : "bg-ink-faint")}
                            style={{ width: `${d.pct}%` }}
                          />
                        </div>
                        <span className="text-[11px] text-ink-faint tabular-nums w-10 text-right">{d.pct}%</span>
                      </div>
                    ))}
                  </div>
                </div>
              ))}
            </div>
          ) : compare ? (
            <Empty text="Need 2+ results on same snapshot to compare" />
          ) : (
            <div className="py-16 flex flex-col items-center text-ink-faint">
              <Columns2 size={32} strokeWidth={1} />
              <p className="text-sm mt-3">Click a result row to view comparison</p>
            </div>
          )}
        </Card>
      </div>
    </AppShell>
  );
}
