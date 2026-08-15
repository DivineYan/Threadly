/* API 客户端: 统一前缀, 错误处理, 类型定义. */

const BASE = import.meta.env.VITE_API_BASE ?? "";

async function req<T>(path: string, init?: RequestInit): Promise<T> {
  const r = await fetch(`${BASE}${path}`, {
    headers: { "Content-Type": "application/json" },
    ...init,
  });
  if (!r.ok) {
    let detail = r.statusText;
    try { const j = await r.json(); detail = JSON.stringify(j.detail ?? j); } catch { /* noop */ }
    throw new Error(`${r.status}: ${detail}`);
  }
  if (r.status === 204) return undefined as T;
  return r.json() as Promise<T>;
}

export const api = {
  get: <T>(p: string) => req<T>(p),
  post: <T>(p: string, body?: unknown) => req<T>(p, { method: "POST", body: JSON.stringify(body ?? {}) }),
  del: <T>(p: string) => req<T>(p, { method: "DELETE" }),
  // 上传文件: 不设 Content-Type, 让浏览器自带 multipart boundary
  upload: <T>(p: string, formData: FormData) => req<T>(p, { method: "POST", body: formData, headers: {} }),
};

// ---- Prompt 操作 ----
export const promptsApi = {
  list: (kind?: string) =>
    api.get<{ prompts: Prompt[]}>(`/api/v1/prompts${kind ? `?kind=${kind}` : ""}`),
  create: (code: string, name: string, kind: string, extra?: { geo?: string; country?: string }) =>
    api.post<{ prompt: Prompt }>("/api/v1/prompts", { code, name, kind, created_by: "ops", ...extra }),
  createVariant: (code: string, version: string, body: string, description?: string) =>
    api.post<{ variant: PromptVariant }>(`/api/v1/prompts/${code}/variants`, { version, body, description }),
  rollout: (code: string, variantId: string, status: string, percent?: number) =>
    api.post<{ variant: PromptVariant }>(`/api/v1/prompts/${code}/variants/${variantId}/rollout`, { status, percent }),
  rollback: (code: string) =>
    api.post<{ status: string }>(`/api/v1/prompts/${code}/rollback`),
};

export interface VariantImage {
  ref: string; url: string; prompt_actual: string;
  shadow: boolean; job_id: string; created_at: string | null;
}

export const imagesApi = {
  forVariant: (code: string, variantId: string) =>
    api.get<{ variant_id: string; images: VariantImage[]; count: number }>(`/api/v1/prompts/${code}/variants/${variantId}/images`),
};

// ---- Job 操作(试生图: 在 Prompts 详情页发起一次生图 Job, 显式指定 variant) ----
export const jobsApi = {
  create: (
    template_code: string,
    payload: Record<string, unknown>,
    opts?: { priority?: number; prompt_variant_id?: string },
  ) =>
    api.post<{ job: Job; idempotent_hit: boolean }>("/api/v1/jobs", {
      template_code,
      payload,
      ...opts,
    }),
};

// ---- 图片上传(返 base64 data_url, 供生图 leaf 内嵌传大模型) ----
export const uploadApi = {
  image: (file: File) => {
    const fd = new FormData();
    fd.append("file", file);
    return api.upload<{ data_url: string; mime: string; size: number; filename: string }>(
      "/api/v1/upload/image",
      fd,
    );
  },
};

export interface Product {
  id: string; sku: string; name: string; category: string | null; market: string | null;
  source_image_data_url: string | null; import_id: string | null; is_active: boolean;
}

export interface ExperimentDetail {
  id: string; name: string; status: string;
  arms: { name: string; variant_id: string; percent: number }[];
  progress: Record<string, number>;
  assignments: { sku: string; arm: string; variant_id: string; job_id: string | null; status: string; error: string | null }[];
}

export const productsApi = {
  list: () => api.get<{ products: Product[]; count: number }>("/api/v1/products"),
  import: (file: File) => {
    const form = new FormData();
    form.append("file", file);
    return api.upload<{ import_id: string; imported_count: number; products: Product[] }>("/api/v1/products/import", form);
  },
};

export const experimentsApi = {
  create: (code: string, body: { name: string; mode: "ab" | "full"; arms: { name: string; variant_id: string; percent: number }[]; product_ids: string[]; channel_ref?: string }) =>
    api.post<{ experiment: ExperimentDetail }>(`/api/v1/prompts/${code}/experiments`, body),
  get: (id: string) => api.get<{ experiment: ExperimentDetail }>(`/api/v1/experiments/${id}`),
};

// ---- 类型(对齐后端) ----
export type JobStatus = "queued" | "running" | "succeeded" | "failed" | "cancelled" | "timeout";
export type NodeStatus = "pending" | "running" | "succeeded" | "failed" | "skipped" | "blocked";

export interface Job {
  id: string; run_id: string; business: string; template_code: string;
  template_version: number; status: JobStatus; priority: number;
  trigger_source: string; idempotency_key: string | null;
  current_node_instance_id: string | null;
  started_at: string | null; finished_at: string | null;
  error: string | null; created_at: string;
}

export interface Span {
  id: string; parent_span_id: string | null; node_instance_id: string | null;
  kind: string; name: string; status: string;
  started_at: string | null; finished_at: string | null;
  duration_ms: number | null; iteration: number | null;
  node_snapshot: Record<string, unknown> | null; error: string | null;
}

export interface Prompt {
  id: string; code: string; name: string; kind: string;
  current_variant_id: string | null;
  geo: string | null; country: string | null; is_active: boolean;
}
export interface PromptVariant {
  id: string; prompt_id: string; version: string; body: string;
  description: string | null; rollout_status: string; rollout_percent: number;
  metrics: Record<string, number> | null;
}

export interface Trigger {
  id: string; code: string; type: string; template_code: string; is_active: boolean;
}

export interface Leaf {
  id: number; code: string; kind: string; name: string;
  data_source: string | null; provides: string[] | null; range_hint: string | null; content_type: string | null;
  base_url: string; enabled: boolean;
  circuit_state: string; failure_count: number; timeout_ms: number; retry: number;
  fallback_leaf_code: string | null; meta: Record<string, unknown> | null;
}

export interface AnalysisResult {
  id: string; run_id: string; snapshot_fingerprint: string;
  prompt_variant_id: string; prompt_version: string | null;
  dag_template_code: string; dag_version: number | null;
  result_type: string;
  result: { query?: string; answer?: Record<string, unknown>; sources?: string[] };
  sample_count: number; created_at: string;
}

export const leavesApi = {
  list: (kind?: string) =>
    api.get<{ leaves: Leaf[]; count: number }>(`/api/v1/leaves${kind ? `?kind=${kind}` : ""}`),
};

export const analysisApi = {
  run: (sources: string[], query: string, prompt_variant_id?: string) =>
    api.post<{ job_id: string; prompt_variant_id: string }>("/api/v1/analysis/run", { sources, query, prompt_variant_id }),
};
