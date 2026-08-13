import { useQuery } from "@tanstack/react-query";
import { GitBranch, Clock, Plug, Settings as SettingsIcon } from "lucide-react";
import { AppShell } from "../components/AppShell";
import { Card, CardHeader, Table, Th, Td, Tr, Empty, StatusBadge, Button } from "../components/ui";
import { api, type Trigger, type Leaf } from "../lib/api";

export function Workflows() {
  const { data } = useQuery({
    queryKey: ["workflows"],
    queryFn: () => api.get<{ prompts: [] }>("/api/v1/prompts").then(() => null).catch(() => null),
  });
  void data;
  return (
    <AppShell title="Workflows" subtitle="DAG templates & node topology">
      <Card>
        <CardHeader title="Templates" meta="Registered workflow DAGs" />
        <div className="py-16 flex flex-col items-center text-ink-faint">
          <GitBranch size={32} strokeWidth={1} />
          <p className="text-sm mt-3">DAG visualization coming soon</p>
          <p className="text-xs mt-1">Templates: fulfillment_v1 · image_gen_v1 · analysis_v1</p>
        </div>
      </Card>
    </AppShell>
  );
}

export function Triggers() {
  const { data } = useQuery({
    queryKey: ["triggers"],
    queryFn: () => api.get<{ triggers: Trigger[] }>("/api/v1/triggers"),
  });
  const list = data?.triggers ?? [];
  return (
    <AppShell title="Triggers" subtitle="Webhook & cron event sources">
      <Card>
        <CardHeader title="Active Triggers" meta="Event-driven job creation" />
        {list.length === 0 ? <Empty text="No triggers configured" /> : (
          <Table>
            <thead><tr><Th>Code</Th><Th>Type</Th><Th>Template</Th><Th>Active</Th></tr></thead>
            <tbody>
              {list.map((t) => (
                <Tr key={t.id}>
                  <Td className="mono font-medium">{t.code}</Td>
                  <Td><StatusBadge status={t.type === "cron" ? "running" : "ok"} /></Td>
                  <Td className="mono text-xs text-ink-soft">{t.template_code}</Td>
                  <Td>{t.is_active ? "Yes" : "No"}</Td>
                </Tr>
              ))}
            </tbody>
          </Table>
        )}
      </Card>
    </AppShell>
  );
}

export function Leaves() {
  const { data } = useQuery({
    queryKey: ["leaves"],
    queryFn: () => api.get<{ leaves: Leaf[] }>("/api/v1/leaves").catch(() => ({ leaves: [] as Leaf[] })),
  });
  void data;
  return (
    <AppShell title="Leaves" subtitle="External API registry & circuit breaker state">
      <Card>
        <CardHeader title="Registered Leaves" meta="Platform / logistics / imagegen / LLM" />
        <div className="py-16 flex flex-col items-center text-ink-faint">
          <Plug size={32} strokeWidth={1} />
          <p className="text-sm mt-3">Leaf registry & circuit breaker panel</p>
        </div>
      </Card>
    </AppShell>
  );
}

export function Settings() {
  return (
    <AppShell title="Settings" subtitle="Permissions & audit (reserved)">
      <Card>
        <div className="py-16 flex flex-col items-center text-ink-faint">
          <SettingsIcon size={32} strokeWidth={1} />
          <p className="text-sm mt-3">ABAC policies & audit log</p>
          <p className="text-xs mt-1">Reserved for post-M4</p>
        </div>
      </Card>
    </AppShell>
  );
}
