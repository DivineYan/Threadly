import { useEffect, useState } from "react";
import { useQuery, useMutation, useQueryClient } from "@tanstack/react-query";
import { ArrowLeft, ChevronDown, ChevronRight, LoaderCircle, Plus, Play, Trash2, X } from "lucide-react";
import { AppShell } from "../components/AppShell";
import { Card, CardHeader, Table, Th, Td, Tr, Empty, StatusBadge, Button, Input, Label } from "../components/ui";
import { api, promptsApi, leavesApi, analysisApi, type AnalysisResult, type Prompt, type PromptVariant } from "../lib/api";

// 数据源 kind → 可读业务类型
const KIND_LABEL: Record<string, string> = {
  review_api: "评论", order_api: "订单", logistics_api: "物流", product_api: "商品",
};
const SOURCE_KINDS = ["review_api", "order_api", "logistics_api", "product_api"];

export function Analysis() {
  const qc = useQueryClient();
  const [selCaliberCode, setSelCaliberCode] = useState<string | null>(null);
  const [showHistory, setShowHistory] = useState(false);

  const { data: results } = useQuery({
    queryKey: ["analysis", "results"],
    queryFn: () => api.get<{ results: AnalysisResult[] }>("/api/v1/analysis/results?limit=50"),
  });
  const all = results?.results ?? [];

  return (
    <AppShell title="Analysis" subtitle="数据源 + 自然语言需求 → LLM 单轮分析">
      {/* 提问 + 即时结果一体卡 */}
      <AskAnalysisCard onRan={() => qc.invalidateQueries({ queryKey: ["analysis", "results"] })} />

      {/* 历史记录(折叠, 默认收起) */}
      <div className="mt-6">
        <button onClick={() => setShowHistory((v) => !v)}
          className="flex items-center gap-1.5 text-sm text-ink-soft hover:text-ink transition-base mb-3">
          {showHistory ? <ChevronDown size={16} strokeWidth={1.5} /> : <ChevronRight size={16} strokeWidth={1.5} />}
          History {all.length > 0 && <span className="text-xs text-ink-faint">({all.length})</span>}
        </button>
        {showHistory && (
          <Card>
            {all.length === 0 ? <Empty text="No history yet" /> : (
              <Table>
                <thead><tr><Th>需求</Th><Th>数据源</Th><Th>结果</Th><Th>样本</Th><Th>时间</Th></tr></thead>
                <tbody>
                  {all.map((r) => {
                    const ans = r.result?.answer as Record<string, unknown> | undefined;
                    const srcs = r.result?.sources ?? [];
                    return (
                      <Tr key={r.id}>
                        <Td className="text-xs max-w-[220px] truncate">{r.result?.query || "—"}</Td>
                        <Td className="text-xs">{srcs.length ? srcs.join(", ") : "—"}</Td>
                        <Td className="text-xs max-w-[240px] truncate">
                          {ans?.summary ? String(ans.summary) : ans ? JSON.stringify(ans).slice(0, 50) : "—"}
                        </Td>
                        <Td className="tabular-nums text-ink-soft">{r.sample_count}</Td>
                        <Td className="text-ink-faint text-xs">{new Date(r.created_at).toLocaleString()}</Td>
                      </Tr>
                    );
                  })}
                </tbody>
              </Table>
            )}
          </Card>
        )}
      </div>

      {/* 口径管理(底部独立区) */}
      <div className="mt-8">
        {selCaliberCode ? (
          <CaliberDetail code={selCaliberCode} onBack={() => setSelCaliberCode(null)} />
        ) : (
          <CaliberList onPick={setSelCaliberCode} />
        )}
      </div>
    </AppShell>
  );
}

// ---- 提问 + 即时结果一体(多选源 + 可选口径 + 写需求 → Run → 卡内显结果) ----
function AskAnalysisCard({ onRan }: { onRan: () => void }) {
  const [selSources, setSelSources] = useState<string[]>([]);
  const [selVariant, setSelVariant] = useState<string>("");
  const [query, setQuery] = useState("");
  const [error, setError] = useState("");
  const [jobId, setJobId] = useState<string | null>(null);

  const { data: leaves } = useQuery({ queryKey: ["leaves", "analysis-sources"], queryFn: () => leavesApi.list() });
  const sourceLeaves = (leaves?.leaves ?? []).filter((l) => SOURCE_KINDS.includes(l.kind));

  // 可选口径(从 review_attribution 取 variant; 纯靠 query 也可不选)
  const { data: promptData } = useQuery({
    queryKey: ["prompt", "review_attribution"],
    queryFn: () => api.get<{ prompt: Prompt; variants: PromptVariant[] }>("/api/v1/prompts/review_attribution"),
  });
  const variants = promptData?.variants ?? [];

  const toggleSource = (code: string) => {
    setSelSources((prev) => prev.includes(code) ? prev.filter((c) => c !== code) : [...prev, code]);
  };

  const mut = useMutation({
    mutationFn: () => analysisApi.run(selSources, query, selVariant || undefined),
    onSuccess: (data) => { setJobId(data.job_id); setError(""); },
    onError: (e: Error) => setError(e.message),
  });

  const selectedLeaves = sourceLeaves.filter((l) => selSources.includes(l.code));

  return (
    <Card>
      <CardHeader title="Ask Analysis" meta="选数据源(+可选口径) + 写需求 → 即时分析" />
      {/* 数据源多选 + 契约 */}
      <div className="p-6">
        <Label>数据源 (Sources)</Label>
        <div className="mt-2 flex flex-wrap gap-2">
          {sourceLeaves.length === 0 && <p className="text-xs text-ink-faint">无可用数据源</p>}
          {sourceLeaves.map((l) => (
            <button key={l.code} onClick={() => toggleSource(l.code)}
              className={`transition-base h-8 px-3 rounded-[4px] text-xs font-medium border ${
                selSources.includes(l.code)
                  ? "bg-ink text-surface border-ink"
                  : "bg-transparent text-ink-soft border-line-strong hover:bg-surface-alt hover:text-ink"
              }`}>
              {l.name} <span className="opacity-60">({KIND_LABEL[l.kind] ?? l.kind})</span>
            </button>
          ))}
        </div>
        {selectedLeaves.length > 0 && (
          <div className="mt-3 space-y-2">
            {selectedLeaves.map((l) => (
              <div key={l.code} className="p-3 rounded-[4px] border border-line bg-canvas/50 text-xs">
                <div className="flex items-baseline gap-2">
                  <span className="font-medium text-ink">{l.name}</span>
                  <span className="text-ink-faint">{l.data_source}</span>
                </div>
                {l.provides && <p className="text-ink-soft mt-1">提供: {l.provides.join(" · ")}</p>}
                {l.range_hint && <p className="text-ink-faint mt-0.5">范围: {l.range_hint}</p>}
              </div>
            ))}
          </div>
        )}
      </div>
      {/* 口径(可选) */}
      <div className="px-6 pb-4">
        <div className="max-w-[260px]">
          <Label>口径 (Caliber, 可选)</Label>
          <select value={selVariant} onChange={(e) => setSelVariant(e.target.value)}
            className="w-full h-8 px-3 rounded-[4px] border border-line-strong bg-surface text-sm text-ink focus:outline-none focus:border-accent">
            <option value="">不指定(纯靠需求)</option>
            {variants.map((v) => <option key={v.id} value={v.id}>{v.version}</option>)}
          </select>
        </div>
      </div>
      {/* 需求 */}
      <div className="px-6 pb-6">
        <Label>分析需求 (Query)</Label>
        <textarea value={query} onChange={(e) => setQuery(e.target.value)} rows={3}
          placeholder="如: 差评里物流相关的占比多少 / 提取用户最关心的卖点 / 给评论情感打分"
          className="w-full mt-2 p-3 rounded-[4px] border border-line-strong bg-canvas text-sm text-ink resize-y focus:outline-none focus:border-accent focus:ring-1 focus:ring-accent/20 transition-base"
        />
      </div>
      <div className="px-6 pb-6 flex items-center gap-3">
        <Button variant="primary" onClick={() => mut.mutate()} disabled={!selSources.length || !query || mut.isPending}>
          <Play size={14} strokeWidth={1.5} /> {mut.isPending ? "Running…" : "Run"}
        </Button>
        {error && <p className="text-xs text-err">{error}</p>}
      </div>

      {/* 即时结果(本次 Job) */}
      {jobId && (
        <div className="px-6 pb-6 border-t border-line pt-4">
          <LiveResult jobId={jobId} onDone={onRan} />
        </div>
      )}
      <p className="px-6 pb-4 text-xs text-ink-faint">
        选的数据源决定拉哪些数据; 需求告诉 LLM 分析什么. 当前 LLM 为 mock(假结果), 接真后出真实分析.
      </p>
    </Card>
  );
}

// ---- 即时结果: 轮询 job → succeeded 显 answer ----
type AnalysisAnswer = {
  summary?: string; main_cause?: string; mock?: boolean;
  breakdown?: Record<string, { count: number; pct: number }>;
};
function LiveResult({ jobId, onDone }: { jobId: string; onDone: () => void }) {
  const { data: job } = useQuery({
    queryKey: ["job", jobId],
    queryFn: () => api.get<{ job: { status: string; error: string | null } }>(`/api/v1/jobs/${jobId}`),
    refetchInterval: (q) => {
      const s = (q.state.data as { job?: { status?: string } } | undefined)?.job?.status;
      return s && ["queued", "running"].includes(s) ? 1500 : false;
    },
  });
  const status = job?.job?.status;

  const { data: latest } = useQuery({
    queryKey: ["analysis", "results", "latest", jobId],
    queryFn: () => api.get<{ results: AnalysisResult[] }>("/api/v1/analysis/results?limit=1"),
    enabled: status === "succeeded",
  });

  // succeeded 时通知父组件刷历史(onRan)
  useEffect(() => {
    if (status === "succeeded" || status === "failed") onDone();
  }, [status, onDone]);

  if (["queued", "running"].includes(status ?? "")) {
    return (
      <div className="flex items-center gap-2 text-sm text-ink-soft py-3">
        <LoaderCircle size={14} strokeWidth={1.5} className="animate-spin" /> 分析中…
      </div>
    );
  }
  if (status === "failed") {
    return <p className="text-sm text-err py-3">分析失败: {job?.job?.error}</p>;
  }
  if (status === "succeeded" && latest?.results[0]) {
    const res = latest.results[0];
    const ans = res.result?.answer as AnalysisAnswer | undefined;
    return (
      <div className="py-2 space-y-2">
        <div className="flex items-center gap-2">
          <span className="meta-label">结果</span>
          <StatusBadge status="ok" />
        </div>
        {ans?.summary && <p className="text-sm text-ink">{ans.summary}</p>}
        {ans?.breakdown && (
          <div className="space-y-1.5 mt-2">
            {Object.entries(ans.breakdown).map(([cat, d]) => (
              <div key={cat} className="flex items-center gap-2">
                <span className="text-[11px] text-ink-soft w-16 capitalize">{cat}</span>
                <div className="flex-1 h-2 bg-surface-alt rounded-full overflow-hidden">
                  <div className={cat === ans.main_cause ? "h-full bg-accent" : "h-full bg-ink-faint"} style={{ width: `${d.pct}%` }} />
                </div>
                <span className="text-[11px] text-ink-faint tabular-nums w-14 text-right">{d.pct}% ({d.count})</span>
              </div>
            ))}
          </div>
        )}
        <p className="text-xs text-ink-faint mt-1">样本 {res.sample_count} · 源 {(res.result?.sources ?? []).join(", ")}</p>
        {ans?.mock && <p className="text-[11px] text-ink-faint mt-1">[mock LLM 假结果 — 接真后消失]</p>}
      </div>
    );
  }
  return <p className="text-xs text-ink-faint py-3">等待结果…</p>;
}

// ---- 口径管理(去灰度: 仅 analysis_* prompt, 建/删 variant) ----
function CaliberList({ onPick }: { onPick: (code: string) => void }) {
  const [showNew, setShowNew] = useState(false);
  const { data } = useQuery({
    queryKey: ["prompts"],
    queryFn: () => api.get<{ prompts: Prompt[] }>("/api/v1/prompts"),
  });
  const list = (data?.prompts ?? []).filter((p) => p.kind.startsWith("analysis_"));
  return (
    <>
      <Card className="mb-6">
        <CardHeader
          title="Analysis Calibers"
          meta="分析口径(prompt 可选, 给 LLM 额外指引)"
          action={<Button variant="primary" onClick={() => setShowNew(true)}><Plus size={14} strokeWidth={1.5} /> New Caliber</Button>}
        />
        {list.length === 0 ? <Empty text="No analysis calibers configured" /> : (
          <Table>
            <thead><tr><Th>Code</Th><Th>Name</Th><Th>Status</Th></tr></thead>
            <tbody>
              {list.map((p) => (
                <Tr key={p.id} onClick={() => onPick(p.code)}>
                  <Td className="mono font-medium">{p.code}</Td>
                  <Td>{p.name}</Td>
                  <Td>{p.is_active ? <StatusBadge status="ok" /> : <StatusBadge status="err" />}</Td>
                </Tr>
              ))}
            </tbody>
          </Table>
        )}
      </Card>
      {showNew && <NewCaliberForm onClose={() => setShowNew(false)} onCreated={(c) => { setShowNew(false); onPick(c); }} />}
    </>
  );
}

function NewCaliberForm({ onClose, onCreated }: { onClose: () => void; onCreated: (code: string) => void }) {
  const [code, setCode] = useState("");
  const [name, setName] = useState("");
  const [error, setError] = useState("");
  const mut = useMutation({
    mutationFn: () => promptsApi.create(code, name, "analysis_attribution"),
    onSuccess: () => onCreated(code),
    onError: (e: Error) => setError(e.message),
  });
  return (
    <>
      <div className="fixed inset-0 z-40 bg-ink/15" onClick={onClose} />
      <section className="fixed z-50 inset-x-4 top-[12vh] mx-auto w-full max-w-md max-h-[76vh] overflow-y-auto bg-surface border border-line rounded-[6px] shadow-sm"
        role="dialog" aria-modal="true">
        <div className="h-14 px-6 border-b border-line flex items-center justify-between">
          <h2 className="text-[15px] font-semibold">New Caliber</h2>
          <button onClick={onClose} className="text-ink-faint hover:text-ink transition-base"><X size={18} strokeWidth={1.5} /></button>
        </div>
        <div className="p-6 space-y-4">
          <div>
            <Label>Code</Label>
            <Input value={code} onChange={(e) => setCode(e.target.value)} placeholder="review_complaint" className="w-full mono" />
          </div>
          <div>
            <Label>Name</Label>
            <Input value={name} onChange={(e) => setName(e.target.value)} placeholder="投诉归因口径" className="w-full" />
          </div>
          {error && <p className="text-xs text-err">{error}</p>}
          <div className="flex gap-2 pt-2">
            <Button variant="primary" onClick={() => mut.mutate()} disabled={!code || !name}>Create</Button>
            <Button variant="text" onClick={onClose}>Cancel</Button>
          </div>
        </div>
      </section>
    </>
  );
}

// 口径详情: 去灰度, 只 variant 列表 + 新建 + 删除
function CaliberDetail({ code, onBack }: { code: string; onBack: () => void }) {
  const [showNewVariant, setShowNewVariant] = useState(false);
  const { data } = useQuery({
    queryKey: ["prompt", code],
    queryFn: () => api.get<{ prompt: Prompt; variants: PromptVariant[] }>(`/api/v1/prompts/${code}`),
  });
  const variants = data?.variants ?? [];

  return (
    <Card className="mb-6">
      <CardHeader
        title={`Caliber / ${code}`}
        meta="口径 variant 管理(无灰度)"
        action={<Button variant="primary" onClick={() => setShowNewVariant(true)}><Plus size={14} strokeWidth={1.5} /> New Variant</Button>}
      />
      <div className="p-4">
        <Button variant="text" onClick={onBack}><ArrowLeft size={14} strokeWidth={1.5} /> Back to calibers</Button>
      </div>
      {variants.length === 0 ? <Empty text="No variants yet" /> : (
        <Table>
          <thead><tr><Th>Version</Th><Th>Body</Th><Th>Description</Th><Th>Action</Th></tr></thead>
          <tbody>
            {variants.map((v) => (
              <Tr key={v.id}>
                <Td className="mono font-medium">{v.version}</Td>
                <Td className="text-xs text-ink-soft max-w-[260px] truncate mono">{v.body.slice(0, 60)}{v.body.length > 60 ? "…" : ""}</Td>
                <Td className="text-ink-soft text-xs max-w-[160px] truncate">{v.description || "—"}</Td>
                <Td><DeleteVariantBtn code={code} variantId={v.id} /></Td>
              </Tr>
            ))}
          </tbody>
        </Table>
      )}
      {showNewVariant && <NewCaliberVariant code={code} onClose={() => setShowNewVariant(false)} />}
    </Card>
  );
}

function DeleteVariantBtn({ code, variantId }: { code: string; variantId: string }) {
  const qc = useQueryClient();
  const mut = useMutation({
    mutationFn: () => api.del<{ status: string }>(`/api/v1/prompts/${code}/variants/${variantId}`),
    onSuccess: () => qc.invalidateQueries({ queryKey: ["prompt", code] }),
  });
  return (
    <button onClick={() => mut.mutate()} disabled={mut.isPending}
      className="transition-base h-7 px-2 rounded-[4px] text-[11px] font-medium text-err border border-err/30 hover:bg-err/5 flex items-center gap-1">
      <Trash2 size={12} strokeWidth={1.5} /> 删除
    </button>
  );
}

function NewCaliberVariant({ code, onClose }: { code: string; onClose: () => void }) {
  const qc = useQueryClient();
  const [version, setVersion] = useState("");
  const [body, setBody] = useState("");
  const [description, setDescription] = useState("");
  const [error, setError] = useState("");
  const mut = useMutation({
    mutationFn: () => promptsApi.createVariant(code, version, body, description || undefined),
    onSuccess: () => { qc.invalidateQueries({ queryKey: ["prompt", code] }); onClose(); },
    onError: (e: Error) => setError(e.message),
  });
  return (
    <>
      <div className="fixed inset-0 bg-ink/10 transition-base z-40" onClick={onClose} />
      <div className="fixed right-0 top-0 h-full w-[520px] bg-surface border-l border-line shadow-sm overflow-y-auto z-50"
           style={{ animation: "slideIn 200ms ease-out" }}>
        <div className="h-14 px-6 border-b border-line flex items-center justify-between">
          <span className="text-[15px] font-semibold">New Variant</span>
          <button onClick={onClose} className="text-ink-faint hover:text-ink transition-base"><X size={18} strokeWidth={1.5} /></button>
        </div>
        <div className="p-6 space-y-5">
          <div>
            <Label>Version</Label>
            <Input value={version} onChange={(e) => setVersion(e.target.value)} placeholder="v3" className="w-full mono" />
          </div>
          <div>
            <Label>Caliber Body</Label>
            <p className="text-xs text-ink-faint mb-2">口径 prompt(可选, 给 LLM 额外指引). 不填也能靠需求跑.</p>
            <textarea value={body} onChange={(e) => setBody(e.target.value)} rows={8}
              placeholder="分析评论的差评主因..."
              className="w-full p-3 rounded-[4px] border border-line-strong bg-canvas text-sm text-ink mono resize-y focus:outline-none focus:border-accent focus:ring-1 focus:ring-accent/20 transition-base"
            />
          </div>
          <div>
            <Label>Description</Label>
            <Input value={description} onChange={(e) => setDescription(e.target.value)} placeholder="What changed" className="w-full" />
          </div>
          {error && <p className="text-xs text-err">{error}</p>}
          <div className="flex gap-2 pt-2">
            <Button variant="primary" onClick={() => mut.mutate()} disabled={!version || !body}>Save</Button>
            <Button variant="text" onClick={onClose}>Cancel</Button>
          </div>
        </div>
        <style>{`@keyframes slideIn { from { transform: translateX(20px); opacity: 0 } to { transform: translateX(0); opacity: 1 } }`}</style>
      </div>
    </>
  );
}
