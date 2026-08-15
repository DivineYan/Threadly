import { useState, useRef } from "react";
import { useQuery, useMutation, useQueryClient } from "@tanstack/react-query";
import { ArrowLeft, Columns2, ExternalLink, Eye, GitFork, Image as ImageIcon, LoaderCircle, Play, Plus, Scale, Send, Sparkles, Undo2, UploadCloud, X } from "lucide-react";
import { AppShell } from "../components/AppShell";
import { Card, CardHeader, Button, StatusBadge, Empty, Table, Th, Td, Tr, Input, Label, fmtTime } from "../components/ui";
import { api, promptsApi, imagesApi, jobsApi, uploadApi, productsApi, experimentsApi, type ExperimentDetail, type Product, type Prompt, type PromptVariant, type VariantImage } from "../lib/api";
import { clsx } from "clsx";

export function Prompts() {
  const [selCode, setSelCode] = useState<string | null>(null);
  const [showNewPrompt, setShowNewPrompt] = useState(false);
  const { data: prompts } = useQuery({
    queryKey: ["prompts"],
    queryFn: () => api.get<{ prompts: Prompt[] }>("/api/v1/prompts"),
  });
  // 本页专管生图 prompt(kind 以 image_ 开头), 分析口径挪到 Analysis 页
  const list = (prompts?.prompts ?? []).filter((p) => p.kind.startsWith("image_"));

  if (!selCode) {
    return (
      <AppShell title="Prompts" subtitle="Image prompt versioning & grayscale rollout">
        <div className="flex justify-end mb-4">
          <Button variant="primary" onClick={() => setShowNewPrompt(true)}>
            <Plus size={14} strokeWidth={1.5} /> New Prompt
          </Button>
        </div>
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
                    <Td className="text-ink-soft text-xs">{p.kind}</Td>
                    <Td className="text-ink-soft">{p.country || p.geo || "—"}</Td>
                    <Td>{p.is_active ? <StatusBadge status="ok" /> : <StatusBadge status="err" />}</Td>
                  </Tr>
                ))}
              </tbody>
            </Table>
          )}
        </Card>
        {showNewPrompt && (
          <NewPromptForm
            onClose={() => setShowNewPrompt(false)}
            onCreated={(code) => { setShowNewPrompt(false); setSelCode(code); }}
          />
        )}
      </AppShell>
    );
  }

  return <PromptDetail code={selCode} onBack={() => setSelCode(null)} />;
}

// ---- 新建 Prompt 表单 ----
function NewPromptForm({ onClose, onCreated }: { onClose: () => void; onCreated: (code: string) => void }) {
  const [code, setCode] = useState("");
  const [name, setName] = useState("");
  const [kind, setKind] = useState("image_positive");
  const [country, setCountry] = useState("");
  const [error, setError] = useState("");
  const mut = useMutation({
    mutationFn: () => promptsApi.create(code, name, kind, country ? { country } : undefined),
    onSuccess: () => onCreated(code),
    onError: (e: Error) => setError(e.message),
  });

  return (
    <>
      <div className="fixed inset-0 z-40 bg-ink/15" onClick={onClose} />
      <section className="fixed z-50 inset-x-4 top-[8vh] mx-auto w-full max-w-xl max-h-[84vh] overflow-y-auto bg-surface border border-line rounded-[6px] shadow-sm"
        role="dialog" aria-modal="true" aria-labelledby="new-prompt-title">
        <div className="h-14 px-6 border-b border-line flex items-center justify-between">
          <div>
            <h2 id="new-prompt-title" className="text-[15px] font-semibold">New Prompt</h2>
            <p className="text-xs text-ink-soft mt-0.5">Register a prompt code</p>
          </div>
          <button onClick={onClose} aria-label="Close new prompt form" className="text-ink-faint hover:text-ink transition-base"><X size={18} strokeWidth={1.5} /></button>
        </div>
        <div className="p-6 space-y-4">
          <div>
            <Label>Code</Label>
            <Input value={code} onChange={(e) => setCode(e.target.value)} placeholder="product_image_banner" className="w-full mono" />
            <p className="text-xs text-ink-faint mt-1">Unique identifier, lowercase with underscores</p>
          </div>
          <div>
            <Label>Name</Label>
            <Input value={name} onChange={(e) => setName(e.target.value)} placeholder="商品 Banner 图" className="w-full" />
          </div>
          <div>
            <Label>Kind</Label>
            <select value={kind} onChange={(e) => setKind(e.target.value)} className="w-full h-8 px-3 rounded-[4px] border border-line-strong bg-surface text-sm">
              <option value="image_positive">image_positive (生图正向)</option>
              <option value="image_negative">image_negative (生图负向)</option>
              <option value="analysis_attribution">analysis_attribution (分析口径)</option>
            </select>
          </div>
          <div>
            <Label>Market (optional)</Label>
            <Input value={country} onChange={(e) => setCountry(e.target.value)} placeholder="US / CN / ..." className="w-full" />
          </div>
          {error && <p className="text-xs text-err">{error}</p>}
          <div className="flex gap-2 pt-2">
            <Button variant="primary" onClick={() => mut.mutate()} disabled={!code || !name}>
              <Send size={14} strokeWidth={1.5} /> Create
            </Button>
            <Button variant="text" onClick={onClose}>Cancel</Button>
          </div>
        </div>
      </section>
    </>
  );
}

// ---- Prompt 详情 + 灰度控制 + 版本管理 ----
function PromptDetail({ code, onBack }: { code: string; onBack: () => void }) {
  const qc = useQueryClient();
  const [showNewVariant, setShowNewVariant] = useState(false);
  const [viewImagesFor, setViewImagesFor] = useState<PromptVariant | null>(null);
  const [tryGenFor, setTryGenFor] = useState<PromptVariant | null>(null);
  const [showExperiment, setShowExperiment] = useState(false);
  const [experiment, setExperiment] = useState<ExperimentDetail | null>(null);
  const { data } = useQuery({
    queryKey: ["prompt", code],
    queryFn: () => api.get<{ prompt: Prompt; variants: PromptVariant[] }>(`/api/v1/prompts/${code}`),
  });
  const rollbackMut = useMutation({
    mutationFn: () => promptsApi.rollback(code),
    onSuccess: () => qc.invalidateQueries({ queryKey: ["prompt", code] }),
  });

  const variants = data?.variants ?? [];
  const canary = variants.find((v) => v.rollout_status === "canary");
  const full = variants.find((v) => v.rollout_status === "full");
  const shadow = variants.find((v) => v.rollout_status === "shadow");

  return (
    <AppShell title={`Prompts / ${code}`} subtitle="Grayscale rollout & version control">
      <div className="flex items-center justify-between mb-4">
        <Button variant="text" onClick={onBack}><ArrowLeft size={14} strokeWidth={1.5} /> Back to catalog</Button>
        <div className="flex gap-2"><Button variant="ghost" onClick={() => setShowExperiment(true)}><Play size={14} strokeWidth={1.5} /> Start experiment</Button><Button variant="primary" onClick={() => setShowNewVariant(true)}><Plus size={14} strokeWidth={1.5} /> New Variant</Button></div>
      </div>

      {/* 灰度控制面板 */}
      <Card className="mb-6">
        <CardHeader
          title="Rollout Control"
          meta="New-old variant replacement"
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

      {experiment && <ExperimentSummary experiment={experiment} />}

      {/* 版本列表 + 发布操作 */}
      <Card>
        <CardHeader title="All Variants" meta="Version history, rollout actions & metrics" />
        {variants.length === 0 ? <Empty text="No variants yet — create one" /> : (
          <Table>
            <thead>
              <tr><Th>Version</Th><Th>Status</Th><Th>Traffic</Th><Th>Description</Th><Th>Metrics</Th><Th>Actions</Th><Th>Try / Images</Th></tr>
            </thead>
            <tbody>
              {variants.map((v) => (
                <Tr key={v.id}>
                  <Td className="mono font-medium">{v.version}</Td>
                  <Td><StatusBadge status={v.rollout_status === "full" ? "ok" : v.rollout_status === "canary" ? "running" : v.rollout_status === "retired" ? "info" : "queued"} /></Td>
                  <Td className="tabular-nums text-ink-soft">{v.rollout_percent}%</Td>
                  <Td className="text-ink-soft text-xs max-w-[200px] truncate">{v.description || "—"}</Td>
                  <Td className="text-xs text-ink-faint">
                    {v.metrics ? Object.entries(v.metrics).map(([k, n]) => `${k}:${n}`).join("  ") : "—"}
                  </Td>
                  <Td>
                    <VariantActions code={code} variant={v} />
                  </Td>
                  <Td>
                    <div className="flex items-center gap-1.5">
                      <button
                        onClick={() => setTryGenFor(v)}
                        className="transition-base h-7 px-2 rounded-[4px] text-[11px] font-medium text-accent border border-accent/40 hover:bg-accent-soft flex items-center gap-1"
                        title="试生图: 用该 variant 发起一次生图"
                      >
                        <Sparkles size={12} strokeWidth={1.5} /> Try Gen
                      </button>
                      <button
                        onClick={() => setViewImagesFor(v)}
                        className="transition-base h-7 px-2 rounded-[4px] text-[11px] font-medium text-ink-soft border border-line hover:bg-surface-alt hover:text-ink flex items-center gap-1"
                      >
                        <ImageIcon size={12} strokeWidth={1.5} /> Images
                      </button>
                    </div>
                  </Td>
                </Tr>
              ))}
            </tbody>
          </Table>
        )}
      </Card>

      {showNewVariant && (
        <NewVariantDrawer code={code} onClose={() => setShowNewVariant(false)} />
      )}
      {viewImagesFor && (
        <ImageGalleryDrawer
          code={code}
          primary={viewImagesFor}
          variants={variants}
          onClose={() => setViewImagesFor(null)}
        />
      )}
      {tryGenFor && (
        <TryGenDrawer variant={tryGenFor} onClose={() => setTryGenFor(null)} />
      )}
      {showExperiment && <ExperimentDrawer code={code} variants={variants} onClose={() => setShowExperiment(false)} onCreated={(value) => { setExperiment(value); setShowExperiment(false); }} />}
    </AppShell>
  );
}

// ---- 版本发布操作按钮 ----
function VariantActions({ code, variant }: { code: string; variant: PromptVariant }) {
  const qc = useQueryClient();
  const [percent, setPercent] = useState(5);
  const rolMut = useMutation({
    mutationFn: (args: { status: string; percent?: number }) => promptsApi.rollout(code, variant.id, args.status, args.percent),
    onSuccess: () => qc.invalidateQueries({ queryKey: ["prompt", code] }),
  });

  if (variant.rollout_status === "full") {
    return <span className="text-xs text-ink-faint">— Active —</span>;
  }
  if (variant.rollout_status === "retired") {
    return <span className="text-xs text-ink-faint">— Retired —</span>;
  }

  return (
    <div className="flex items-center gap-1.5">
      <input
        type="number"
        min={1}
        max={100}
        value={percent}
        onChange={(event) => setPercent(Math.min(100, Math.max(1, Number(event.target.value) || 1)))}
        aria-label="Canary traffic percentage"
        className="h-7 w-12 px-1.5 rounded-[4px] border border-line text-right text-[11px] tabular-nums text-ink focus:outline-none focus:border-accent"
      />
      <span className="text-[11px] text-ink-faint -ml-1">%</span>
      <button
        onClick={() => rolMut.mutate({ status: "canary", percent })}
        className="transition-base h-7 px-2 rounded-[4px] text-[11px] font-medium text-accent border border-accent/40 hover:bg-accent-soft"
        title={`Canary ${percent}%`}
      >
        Canary
      </button>
      <button
        onClick={() => rolMut.mutate({ status: "full" })}
        className="transition-base h-7 px-2 rounded-[4px] text-[11px] font-medium text-ink border border-line-strong hover:bg-surface-alt"
      >
        Full
      </button>
      <button
        onClick={() => rolMut.mutate({ status: "shadow" })}
        className="transition-base h-7 px-2 rounded-[4px] text-[11px] font-medium text-ink-soft border border-line hover:bg-surface-alt"
      >
        Shadow
      </button>
    </div>
  );
}

// ---- 图产物画廊: 只消费 Artefact, 不改变工作流或发布语义 ----
function ImageGalleryDrawer({
  code, primary, variants, onClose,
}: {
  code: string; primary: PromptVariant; variants: PromptVariant[]; onClose: () => void;
}) {
  const [compareId, setCompareId] = useState("");
  const [selected, setSelected] = useState<VariantImage | null>(null);
  const { data: primaryData, isLoading: primaryLoading } = useQuery({
    queryKey: ["variant-images", code, primary.id],
    queryFn: () => imagesApi.forVariant(code, primary.id),
  });
  const { data: compareData, isLoading: compareLoading } = useQuery({
    queryKey: ["variant-images", code, compareId],
    queryFn: () => imagesApi.forVariant(code, compareId),
    enabled: Boolean(compareId),
  });
  const comparable = variants.filter((v) => v.id !== primary.id);

  return (
    <>
      <div className="fixed inset-0 bg-ink/10 transition-base z-40" onClick={onClose} />
      <aside className="fixed right-0 top-0 z-50 h-full w-full max-w-[920px] bg-surface border-l border-line shadow-sm overflow-y-auto"
        style={{ animation: "slideIn 200ms ease-out" }}>
        <div className="min-h-14 px-6 py-3 border-b border-line flex items-center justify-between gap-4">
          <div>
            <p className="text-[15px] font-semibold">Generated images</p>
            <p className="text-xs text-ink-soft mt-0.5"><span className="mono">{primary.version}</span> · persisted workflow artefacts</p>
          </div>
          <button onClick={onClose} aria-label="Close image gallery" className="text-ink-faint hover:text-ink transition-base"><X size={18} strokeWidth={1.5} /></button>
        </div>
        <div className="p-6 space-y-6">
          {comparable.length > 0 && (
            <div className="flex flex-wrap items-center gap-3 border-b border-line pb-5">
              <Columns2 size={15} strokeWidth={1.5} className="text-ink-faint" />
              <span className="text-xs text-ink-soft">Compare with</span>
              <select value={compareId} onChange={(e) => setCompareId(e.target.value)} className="h-8 px-2 rounded-[4px] border border-line-strong bg-surface text-sm text-ink focus:outline-none focus:border-accent">
                <option value="">Single version</option>
                {comparable.map((v) => <option key={v.id} value={v.id}>{v.version} · {v.rollout_status}</option>)}
              </select>
              {compareId && <span className="text-xs text-ink-faint">Each column shows the latest 12 outputs.</span>}
            </div>
          )}
          <div className={clsx("grid gap-6", compareId ? "grid-cols-1 lg:grid-cols-2" : "grid-cols-1")}>
            <ImageColumn title={primary.version} status={primary.rollout_status} images={primaryData?.images} loading={primaryLoading} onSelect={setSelected} />
            {compareId && <ImageColumn title={variants.find((v) => v.id === compareId)?.version ?? "Comparison"} status={variants.find((v) => v.id === compareId)?.rollout_status ?? ""} images={compareData?.images} loading={compareLoading} onSelect={setSelected} />}
          </div>
        </div>
      </aside>
      {selected && <ImageLightbox image={selected} onClose={() => setSelected(null)} />}
      <style>{`@keyframes slideIn { from { transform: translateX(20px); opacity: 0 } to { transform: translateX(0); opacity: 1 } }`}</style>
    </>
  );
}

function ImageColumn({ title, status, images, loading, onSelect }: { title: string; status: string; images?: VariantImage[]; loading: boolean; onSelect: (image: VariantImage) => void }) {
  return (
    <section>
      <div className="flex items-baseline justify-between mb-3">
        <div className="flex items-center gap-2"><span className="mono text-sm font-medium">{title}</span><span className="text-[11px] text-ink-faint">{status}</span></div>
        <span className="text-xs text-ink-faint">{images?.length ?? 0} outputs</span>
      </div>
      {loading ? <div className="h-48 flex items-center justify-center border border-line rounded-[6px] text-ink-faint"><LoaderCircle size={16} strokeWidth={1.5} className="animate-spin" /></div>
        : !images?.length ? <div className="h-48 flex flex-col items-center justify-center border border-dashed border-line-strong rounded-[6px] text-center px-6"><ImageIcon size={18} strokeWidth={1.5} className="text-ink-faint mb-2" /><p className="text-sm text-ink-soft">No generated images yet</p><p className="text-xs text-ink-faint mt-1">Run an image workflow using this version to create persisted outputs.</p></div>
          : <div className="grid grid-cols-2 gap-3">{images.map((image) => <button key={image.ref} onClick={() => onSelect(image)} className="group text-left border border-line rounded-[6px] overflow-hidden bg-canvas hover:border-line-strong transition-base"><div className="aspect-square bg-surface-alt overflow-hidden"><img src={image.url} alt="Generated product visual" className="w-full h-full object-cover transition-base group-hover:scale-[1.02]" /></div><div className="px-3 py-2"><div className="flex items-center justify-between gap-2"><span className="text-[11px] text-ink-faint">{fmtTime(image.created_at)}</span>{image.shadow && <span className="text-[10px] text-ink-soft border border-line px-1.5 py-0.5 rounded-[3px]">Shadow</span>}</div><p className="text-xs text-ink-soft truncate mt-1">{image.prompt_actual || "Prompt unavailable"}</p></div></button>)}</div>}
    </section>
  );
}

function ImageLightbox({ image, onClose }: { image: VariantImage; onClose: () => void }) {
  return (
    <div className="fixed inset-0 z-[60] bg-ink/70 p-5 md:p-10 flex items-center justify-center" onClick={onClose}>
      <article className="max-w-5xl w-full max-h-full bg-surface rounded-[6px] overflow-auto" onClick={(e) => e.stopPropagation()}>
        <div className="px-5 py-3 border-b border-line flex justify-between items-center"><span className="meta-label">Generated artefact</span><button onClick={onClose} aria-label="Close image preview" className="text-ink-faint hover:text-ink"><X size={18} strokeWidth={1.5} /></button></div>
        <div className="grid md:grid-cols-[minmax(0,1fr)_260px]"><div className="bg-canvas flex items-center justify-center"><img src={image.url} alt="Generated product visual" className="max-h-[70vh] w-auto object-contain" /></div><div className="p-5 border-t md:border-t-0 md:border-l border-line space-y-4"><div><p className="meta-label mb-1">Created</p><p className="text-sm text-ink">{fmtTime(image.created_at)}</p></div><div><p className="meta-label mb-1">Prompt</p><p className="text-xs text-ink-soft leading-relaxed break-words">{image.prompt_actual || "Unavailable"}</p></div><div><p className="meta-label mb-1">Workflow</p><p className="mono text-xs text-ink-soft break-all">{image.job_id}</p></div>{image.shadow && <p className="text-xs text-ink-soft border border-line rounded-[4px] p-2">Shadow output: recorded for comparison and not published.</p>}<a href={image.url} target="_blank" rel="noreferrer" className="inline-flex items-center gap-1.5 text-xs font-medium text-accent hover:text-ink transition-base"><ExternalLink size={13} strokeWidth={1.5} /> Open original</a></div></div>
      </article>
    </div>
  );
}

// ---- 图片上传(拖拽/选择 → 上传 → 回填 base64 data_url). 图随生图请求内嵌传大模型 ----
function ImageUpload({ value, onChange, optional }: { value: string; onChange: (v: string) => void; optional?: boolean }) {
  const [uploading, setUploading] = useState(false);
  const [err, setErr] = useState("");
  const inputRef = useRef<HTMLInputElement>(null);

  const handleFile = async (file: File) => {
    setErr("");
    setUploading(true);
    try {
      const res = await uploadApi.image(file);
      onChange(res.data_url);
    } catch (e) {
      setErr(e instanceof Error ? e.message : String(e));
    } finally {
      setUploading(false);
    }
  };

  if (value) {
    return (
      <div className="flex items-center gap-3">
        <img src={value} alt="preview" className="w-16 h-16 rounded-[4px] object-cover border border-line" />
        <div className="flex-1 min-w-0">
          <p className="text-xs text-ink-soft truncate">已就绪</p>
          <button onClick={() => onChange("")} className="text-[11px] text-err hover:underline mt-1">移除</button>
        </div>
      </div>
    );
  }

  return (
    <div>
      <button
        type="button"
        onClick={() => inputRef.current?.click()}
        onDragOver={(e) => e.preventDefault()}
        onDrop={(e) => { e.preventDefault(); const f = e.dataTransfer.files[0]; if (f) handleFile(f); }}
        className="w-full h-20 rounded-[4px] border border-dashed border-line-strong bg-canvas hover:bg-surface-alt transition-base flex flex-col items-center justify-center text-ink-faint"
      >
        {uploading ? <LoaderCircle size={16} strokeWidth={1.5} className="animate-spin" /> : <UploadCloud size={16} strokeWidth={1.5} />}
        <span className="text-xs mt-1">{uploading ? "上传中..." : optional ? "点击或拖拽上传(可选)" : "点击或拖拽上传"}</span>
      </button>
      <input ref={inputRef} type="file" accept="image/jpeg,image/png,image/webp" className="hidden"
        onChange={(e) => { const f = e.target.files?.[0]; if (f) handleFile(f); e.target.value = ""; }} />
      {err && <p className="text-xs text-err mt-1">{err}</p>}
    </div>
  );
}

// ---- 试生图抽屉(运营基于某 variant 发起一次生图 Job, 显式指定 variant 不走灰度) ----
function TryGenDrawer({ variant, onClose }: { variant: PromptVariant; onClose: () => void }) {
  const [productName, setProductName] = useState("");
  const [category, setCategory] = useState("");
  const [country, setCountry] = useState("US");
  const [productImage, setProductImage] = useState(""); // base64 data_url(上传后填)
  const [styleImage, setStyleImage] = useState("");
  const [error, setError] = useState("");
  const [jobId, setJobId] = useState<string | null>(null);
  const mut = useMutation({
    mutationFn: () => jobsApi.create(
      "image_gen_v1",
      {
        product_name: productName,
        category,
        country,
        ...(productImage ? { product_image_url: productImage } : {}),
        ...(styleImage ? { style_image_url: styleImage } : {}),
      },
      { prompt_variant_id: variant.id },
    ),
    onSuccess: (data) => setJobId(data.job.id),
    onError: (e: Error) => setError(e.message),
  });

  return (
    <>
      <div className="fixed inset-0 bg-ink/10 transition-base" onClick={onClose} />
      <div className="fixed right-0 top-0 h-full w-[520px] bg-surface border-l border-line shadow-sm overflow-y-auto"
           style={{ animation: "slideIn 200ms ease-out" }}>
        <div className="h-14 px-6 border-b border-line flex items-center justify-between">
          <div>
            <span className="text-[15px] font-semibold">Try Generate</span>
            <p className="text-xs text-ink-soft mt-0.5">用 variant <span className="mono">{variant.version}</span> 发起一次生图</p>
          </div>
          <button onClick={onClose} className="text-ink-faint hover:text-ink transition-base"><X size={18} strokeWidth={1.5} /></button>
        </div>
        <div className="p-6 space-y-5">
          {/* prompt 模板预览(只读) */}
          <div>
            <Label>Prompt Template (this variant)</Label>
            <pre className="w-full p-3 rounded-[4px] border border-line bg-canvas text-xs text-ink-soft mono whitespace-pre-wrap break-words max-h-32 overflow-y-auto">{variant.body}</pre>
          </div>
          <div className="grid grid-cols-2 gap-4">
            <div>
              <Label>Product Name</Label>
              <Input value={productName} onChange={(e) => setProductName(e.target.value)} placeholder="Wireless Earbuds" className="w-full" />
            </div>
            <div>
              <Label>Category</Label>
              <Input value={category} onChange={(e) => setCategory(e.target.value)} placeholder="electronics" className="w-full" />
            </div>
            <div>
              <Label>Country</Label>
              <Input value={country} onChange={(e) => setCountry(e.target.value)} placeholder="US" className="w-full" />
            </div>
          </div>
          <div>
            <Label>Product Image</Label>
            <ImageUpload value={productImage} onChange={setProductImage} />
            <p className="text-xs text-ink-faint mt-1">产品参考图(白底/原图). 留空则纯文本生图.</p>
          </div>
          <div>
            <Label>Style Image</Label>
            <ImageUpload value={styleImage} onChange={setStyleImage} optional />
            <p className="text-xs text-ink-faint mt-1">风格/场景参考图. 可选.</p>
          </div>
          {error && <p className="text-xs text-err">{error}</p>}
          {jobId && (
            <div className="p-3 bg-ok/5 border-l-2 border-ok/40 rounded-r-[4px]">
              <p className="meta-label text-ok mb-1">Job created</p>
              <p className="mono text-xs text-ink-soft break-all">{jobId}</p>
              <p className="text-xs text-ink-faint mt-1">到 Jobs 页查看执行轨迹, 完成后回 Images 看生成结果.</p>
            </div>
          )}
          <div className="flex gap-2 pt-2">
            <Button variant="primary" onClick={() => mut.mutate()} disabled={!productName || mut.isPending}>
              {mut.isPending ? <LoaderCircle size={14} strokeWidth={1.5} className="animate-spin" /> : <Send size={14} strokeWidth={1.5} />}
              {jobId ? "Regenerate" : "Generate"}
            </Button>
            <Button variant="text" onClick={onClose}>Close</Button>
          </div>
        </div>
        <style>{`@keyframes slideIn { from { transform: translateX(20px); opacity: 0 } to { transform: translateX(0); opacity: 1 } }`}</style>
      </div>
    </>
  );
}

// ---- 新建 Variant 抽屉(写 prompt body) ----
function NewVariantDrawer({ code, onClose }: { code: string; onClose: () => void }) {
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
      <div className="fixed inset-0 bg-ink/10 transition-base" onClick={onClose} />
      <div className="fixed right-0 top-0 h-full w-[520px] bg-surface border-l border-line shadow-sm overflow-y-auto"
           style={{ animation: "slideIn 200ms ease-out" }}>
        <div className="h-14 px-6 border-b border-line flex items-center justify-between">
          <span className="text-[15px] font-semibold">New Variant</span>
          <button onClick={onClose} className="text-ink-faint hover:text-ink transition-base">
            <X size={18} strokeWidth={1.5} />
          </button>
        </div>
        <div className="p-6 space-y-5">
          <div>
            <Label>Version</Label>
            <Input value={version} onChange={(e) => setVersion(e.target.value)} placeholder="v3" className="w-full mono" />
          </div>
          <div>
            <Label>Prompt Body</Label>
            <p className="text-xs text-ink-faint mb-2">Use {"{product_name}"}, {"{category}"}, {"{country}"} as variables. This is a template — variables fill at generation time.</p>
            <textarea
              value={body}
              onChange={(e) => setBody(e.target.value)}
              rows={10}
              placeholder="product photo of {product_name}, {category} category, studio lighting, 4K detail..."
              className="w-full p-3 rounded-[4px] border border-line-strong bg-canvas text-sm text-ink mono resize-y focus:outline-none focus:border-accent focus:ring-1 focus:ring-accent/20 transition-base"
            />
          </div>
          <div>
            <Label>Description</Label>
            <Input value={description} onChange={(e) => setDescription(e.target.value)} placeholder="What changed in this version" className="w-full" />
          </div>
          {error && <p className="text-xs text-err">{error}</p>}
          <div className="flex gap-2 pt-2">
            <Button variant="primary" onClick={() => mut.mutate()} disabled={!version || !body}>
              <Send size={14} strokeWidth={1.5} /> Save as Draft
            </Button>
            <Button variant="text" onClick={onClose}>Cancel</Button>
          </div>
          <div className="border-t border-line pt-4 mt-4">
            <p className="meta-label mb-2">After saving</p>
            <p className="text-xs text-ink-soft leading-relaxed">
              Variant is saved as <span className="font-medium">draft</span>. Use the action buttons in the variants table to publish —
              <span className="text-accent"> Canary</span> (small traffic),
              <span className="text-ink"> Full</span> (all traffic),
              or <span className="text-ink-soft">Shadow</span> (background, not published).
            </p>
          </div>
        </div>
        <style>{`@keyframes slideIn { from { transform: translateX(20px); opacity: 0 } to { transform: translateX(0); opacity: 1 } }`}</style>
      </div>
    </>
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

function ExperimentSummary({ experiment }: { experiment: ExperimentDetail }) {
  const progress = Object.entries(experiment.progress);
  return <Card className="mt-6"><CardHeader title="Experiment run" meta={experiment.name} action={<StatusBadge status={experiment.status} />} /><div className="p-6 grid gap-5 md:grid-cols-[1fr_280px]"><div><p className="meta-label mb-3">Split</p><div className="flex gap-2">{experiment.arms.map((arm) => <span key={arm.name} className="border border-line rounded-[4px] px-3 py-2 text-sm"><span className="mono font-medium">{arm.name}</span><span className="text-ink-soft"> · {arm.percent}%</span></span>)}</div></div><div><p className="meta-label mb-3">Generation progress</p><div className="flex flex-wrap gap-x-4 gap-y-2 text-sm">{progress.map(([state, count]) => <span key={state} className="text-ink-soft"><b className="text-ink tabular-nums">{count}</b> {state}</span>)}</div></div></div></Card>;
}

function ExperimentDrawer({ code, variants, onClose, onCreated }: { code: string; variants: PromptVariant[]; onClose: () => void; onCreated: (experiment: ExperimentDetail) => void }) {
  const [name, setName] = useState("");
  const [mode, setMode] = useState<"ab" | "full">("ab");
  const [firstId, setFirstId] = useState(variants[0]?.id ?? "");
  const [secondId, setSecondId] = useState(variants[1]?.id ?? "");
  const [firstWeight, setFirstWeight] = useState(50);
  const [selected, setSelected] = useState<string[]>([]);
  const [error, setError] = useState("");
  const { data } = useQuery({ queryKey: ["products", "experiment"], queryFn: productsApi.list });
  const products = data?.products ?? [];
  const validSplit = mode === "full" || firstWeight > 0 && firstWeight < 100 && firstId !== secondId;
  const mutation = useMutation({ mutationFn: () => experimentsApi.create(code, { name, mode, product_ids: selected, arms: mode === "full" ? [{ name: "Full", variant_id: firstId, percent: 100 }] : [{ name: "V1", variant_id: firstId, percent: firstWeight }, { name: "V2", variant_id: secondId, percent: 100 - firstWeight }] }), onSuccess: ({ experiment }) => onCreated(experiment), onError: (e: Error) => setError(e.message) });
  const toggle = (id: string) => setSelected((current) => current.includes(id) ? current.filter((value) => value !== id) : [...current, id]);
  return <><div className="fixed inset-0 z-40 bg-ink/15" onClick={onClose} /><aside className="fixed z-50 right-0 top-0 h-full w-full max-w-[560px] bg-surface border-l border-line shadow-sm overflow-y-auto"><div className="h-14 px-6 border-b border-line flex items-center justify-between"><div><p className="text-[15px] font-semibold">Start experiment</p><p className="text-xs text-ink-soft mt-0.5">Freeze products, split variants, then create jobs.</p></div><button onClick={onClose} aria-label="Close experiment" className="text-ink-faint hover:text-ink"><X size={18} /></button></div><div className="p-6 space-y-5"><div><Label>Experiment name</Label><Input value={name} onChange={(e) => setName(e.target.value)} placeholder="US accessory image test" className="w-full" /></div><div><Label>Mode</Label><div className="flex gap-2"><Button variant={mode === "ab" ? "primary" : "ghost"} onClick={() => setMode("ab")}>A/B split</Button><Button variant={mode === "full" ? "primary" : "ghost"} onClick={() => setMode("full")}>Full rollout</Button></div></div><div className="grid grid-cols-2 gap-3"><div><Label>{mode === "ab" ? "V1" : "Variant"}</Label><select value={firstId} onChange={(e) => setFirstId(e.target.value)} className="w-full h-8 px-2 border border-line-strong rounded-[4px] bg-surface text-sm">{variants.map((v) => <option key={v.id} value={v.id}>{v.version}</option>)}</select></div>{mode === "ab" && <div><Label>V1 traffic</Label><Input type="number" min={1} max={99} value={firstWeight} onChange={(e) => setFirstWeight(Number(e.target.value))} className="w-full" /></div>}</div>{mode === "ab" && <div className="grid grid-cols-2 gap-3"><div><Label>V2</Label><select value={secondId} onChange={(e) => setSecondId(e.target.value)} className="w-full h-8 px-2 border border-line-strong rounded-[4px] bg-surface text-sm">{variants.map((v) => <option key={v.id} value={v.id}>{v.version}</option>)}</select></div><div><Label>V2 traffic</Label><div className="h-8 px-3 flex items-center border border-line rounded-[4px] text-sm text-ink-soft">{100 - firstWeight}%</div></div></div>}<div><Label>Products ({selected.length} selected)</Label><div className="max-h-52 overflow-y-auto border border-line rounded-[4px]">{products.length === 0 ? <p className="p-4 text-sm text-ink-faint">Import products first.</p> : products.map((product: Product) => <label key={product.id} className="flex items-center gap-3 px-3 h-10 border-b border-line last:border-0 cursor-pointer hover:bg-surface-alt"><input type="checkbox" checked={selected.includes(product.id)} onChange={() => toggle(product.id)} /><span className="mono text-xs">{product.sku}</span><span className="text-sm truncate">{product.name}</span></label>)}</div></div>{!validSplit && <p className="text-xs text-err">A/B traffic must total 100% and use two different variants.</p>}{error && <p className="text-xs text-err">{error}</p>}<div className="flex gap-2 pt-2"><Button variant="primary" disabled={!name || !selected.length || !validSplit || mutation.isPending} onClick={() => mutation.mutate()}>{mutation.isPending ? <LoaderCircle size={14} className="animate-spin" /> : <Play size={14} />}Start experiment</Button><Button variant="text" onClick={onClose}>Cancel</Button></div></div></aside></>;
}
