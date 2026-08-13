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
};

// ---- Prompt 操作 ----
export const promptsApi = {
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
  id: number; code: string; kind: string; base_url: string; enabled: boolean;
  circuit_state: string; failure_count: number; timeout_ms: number; retry: number;
  fallback_leaf_code: string | null;
}

export interface AnalysisResult {
  id: string; run_id: string; snapshot_fingerprint: string;
  prompt_variant_id: string; prompt_version: string | null;
  dag_template_code: string; dag_version: number | null;
  result_type: string; result: { main_cause?: string; breakdown?: Record<string, {count: number; pct: number}>; confidence?: number };
  sample_count: number; created_at: string;
}
