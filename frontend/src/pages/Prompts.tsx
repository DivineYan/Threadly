import { useState } from "react";
import { useQuery, useMutation, useQueryClient } from "@tanstack/react-query";
import { Undo2, GitFork, Eye, Scale } from "lucide-react";
import { AppShell } from "../components/AppShell";
import { Card, CardHeader, Button, StatusBadge, Empty, Table, Th, Td, Tr } from "../components/ui";
import { api, type Prompt, type PromptVariant } from "../lib/api";
import { clsx } from "clsx";

export function Prompts() {
  const [selCode, setSelCode] = useState<string | null>(null);
  const { data: prompts } = useQuery({
    queryKey: ["prompts"],
    queryFn: () => api.get<{ prompts: Prompt[] }>("/api/v1/prompts"),
  });
  const list = prompts?.prompts ?? [];

  if (!selCode) {
    return (
      <AppShell title="Prompts" subtitle="Version management & grayscale rollout">
        <Card>
          <CardHeader title="Prompt Catalog" meta="Registered prompt codes" />
          {list.length === 0 ? <Empty text="No prompts configured" /> : (
            <Table>
              <thead><tr><Th>Code</Th><Th>Name</Th><Th>Kind</Th><Th>Market</Th><Th>Status</Th></tr></thead>
              <tbody>
                {list.map((p) => (
                  <Tr key={p.id} onClick={() => setSelCode(p.code)}>
                    <Td className="mono font-medium">{p.code}</Td>
                    <Td>{p.name}</Td>
                    <Td className="text-ink-soft">{p.kind}</Td>
                    <Td className="text-ink-soft">{p.country || p.geo || "—"}</Td>
                    <Td>{p.is_active ? <StatusBadge status="ok" /> : <StatusBadge status="err" />}</Td>
                  </Tr>
                ))}
              </tbody>
            </Table>
          )}
        </Card>
      </AppShell>
    );
  }

  return <PromptDetail code={selCode} onBack={() => setSelCode(null)} />;
}

function PromptDetail({ code, onBack }: { code: string; onBack: () => void }) {
  const qc = useQueryClient();
  const { data } = useQuery({
    queryKey: ["prompt", code],
    queryFn: () => api.get<{ prompt: Prompt; variants: PromptVariant[] }>(`/api/v1/prompts/${code}`),
  });
  const rollbackMut = useMutation({
    mutationFn: () => api.post(`/api/v1/prompts/${code}/rollback`),
    onSuccess: () => qc.invalidateQueries({ queryKey: ["prompt", code] }),
  });

  const variants = data?.variants ?? [];
  const canary = variants.find((v) => v.rollout_status === "canary");
  const full = variants.find((v) => v.rollout_status === "full");
  const shadow = variants.find((v) => v.rollout_status === "shadow");

  return (
    <AppShell title={`Prompts / ${code}`} subtitle="Grayscale rollout & version control">
      <Button variant="text" onClick={onBack} className="mb-4">← Back to catalog</Button>

      {/* 灰度控制面板(核心) */}
      <Card className="mb-6">
        <CardHeader
          title="Rollout Control"
          meta="New-old variant replacement — your core need"
          action={
            <Button variant="danger" onClick={() => rollbackMut.mutate()} disabled={!canary}>
              <Undo2 size={14} strokeWidth={1.5} /> Rollback
            </Button>
          }
        />
        <div className="p-6 grid grid-cols-3 gap-4">
          <RoleCard role="Full (Current)" icon={GitFork} variant={full} />
          <RoleCard role="Canary" icon={Scale} variant={canary} accent />
          <RoleCard role="Shadow" icon={Eye} variant={shadow} />
        </div>
      </Card>

      {/* 版本列表 */}
      <Card>
        <CardHeader title="All Variants" meta="Version history & metrics" />
        <Table>
          <thead><tr><Th>Version</Th><Th>Status</Th><Th>Percent</Th><Th>Description</Th><Th>Metrics</Th></tr></thead>
          <tbody>
            {variants.map((v) => (
              <Tr key={v.id}>
                <Td className="mono font-medium">{v.version}</Td>
                <Td><StatusBadge status={v.rollout_status === "full" ? "ok" : v.rollout_status === "canary" ? "running" : v.rollout_status === "retired" ? "err" : "queued"} /></Td>
                <Td className="tabular-nums text-ink-soft">{v.rollout_percent}%</Td>
                <Td className="text-ink-soft text-xs max-w-[200px] truncate">{v.description || "—"}</Td>
                <Td className="text-xs text-ink-faint">
                  {v.metrics ? Object.entries(v.metrics).map(([k, n]) => `${k}:${n}`).join("  ") : "—"}
                </Td>
              </Tr>
            ))}
          </tbody>
        </Table>
      </Card>
    </AppShell>
  );
}

function RoleCard({ role, icon: Icon, variant, accent }: { role: string; icon: typeof GitFork; variant?: PromptVariant; accent?: boolean }) {
  return (
    <div className={clsx("p-4 rounded-[6px] border transition-base", accent ? "border-accent/40 bg-accent-soft/40" : "border-line bg-surface-alt/50")}>
      <div className="flex items-center gap-2 mb-2">
        <Icon size={14} strokeWidth={1.5} className={accent ? "text-accent" : "text-ink-faint"} />
        <span className="meta-label">{role}</span>
      </div>
      {variant ? (
        <div>
          <p className="mono text-sm font-medium text-ink">{variant.version}</p>
          <p className="text-xs text-ink-soft mt-1">{variant.rollout_percent}% traffic</p>
          {variant.metrics && (
            <p className="text-[11px] text-ink-faint mt-1">
              {Object.entries(variant.metrics).map(([k, n]) => `${k}: ${n}`).join(" · ")}
            </p>
          )}
        </div>
      ) : (
        <p className="text-xs text-ink-faint py-1">Not set</p>
      )}
    </div>
  );
}
