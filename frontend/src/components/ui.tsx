/* 极简 UI 组件库(Swiss spa). 无 emoji, lucide 线性图标, 克制色板. */
import { clsx } from "clsx";
import type { ReactNode } from "react";

// ---- Card ----
export function Card({ children, className }: { children: ReactNode; className?: string }) {
  return (
    <div className={clsx("bg-surface border border-line rounded-[6px]", className)}>
      {children}
    </div>
  );
}

export function CardHeader({ title, meta, action }: { title: ReactNode; meta?: ReactNode; action?: ReactNode }) {
  return (
    <div className="flex items-center justify-between px-6 py-4 border-b border-line">
      <div>
        <h3 className="text-[15px] font-semibold text-ink tracking-[-0.01em]">{title}</h3>
        {meta && <p className="text-xs text-ink-soft mt-0.5">{meta}</p>}
      </div>
      {action}
    </div>
  );
}

// ---- Button ----
type BtnVariant = "primary" | "ghost" | "text" | "danger";
export function Button({
  children, variant = "ghost", onClick, disabled, className,
}: {
  children: ReactNode; variant?: BtnVariant; onClick?: () => void; disabled?: boolean; className?: string;
}) {
  const variants: Record<BtnVariant, string> = {
    primary: "bg-ink text-surface hover:bg-ink/90 border border-ink",
    ghost: "bg-transparent text-ink border border-line-strong hover:bg-surface-alt",
    text: "bg-transparent text-ink-soft border border-transparent hover:text-ink hover:bg-surface-alt",
    danger: "bg-transparent text-err border border-err/40 hover:bg-err/5",
  };
  return (
    <button
      onClick={onClick}
      disabled={disabled}
      className={clsx(
        "transition-base inline-flex items-center gap-1.5 px-3 h-8 rounded-[4px]",
        "text-[13px] font-medium disabled:opacity-40 disabled:cursor-not-allowed",
        variants[variant], className,
      )}
    >
      {children}
    </button>
  );
}

// ---- StatusDot ----
type Status = "ok" | "warn" | "err" | "info" | "running" | "queued";
const dotColor: Record<Status, string> = {
  ok: "bg-ok", warn: "bg-warn", err: "bg-err", info: "bg-info",
  running: "bg-accent", queued: "bg-ink-faint",
};
export function StatusDot({ status, pulse = false }: { status: Status; pulse?: boolean }) {
  return (
    <span className="inline-flex items-center gap-2">
      <span className={clsx("w-1.5 h-1.5 rounded-full", dotColor[status], pulse && "animate-pulse")} />
    </span>
  );
}

export function StatusBadge({ status }: { status: string }) {
  const map: Record<string, Status> = {
    succeeded: "ok", failed: "err", running: "running", queued: "queued",
    cancelled: "info", timeout: "err", blocked: "warn", skipped: "info",
    pending: "queued", closed: "ok", open: "err", half_open: "warn",
  };
  const s = map[status] ?? "info";
  return (
    <span className="inline-flex items-center gap-1.5 text-[12px] font-medium">
      <StatusDot status={s} pulse={status === "running"} />
      <span className="text-ink-soft">{status}</span>
    </span>
  );
}

// ---- Table ----
export function Table({ children }: { children: ReactNode }) {
  return (
    <div className="overflow-x-auto">
      <table className="w-full text-sm">{children}</table>
    </div>
  );
}
export function Th({ children, className }: { children?: ReactNode; className?: string }) {
  return (
    <th className={clsx("text-left meta-label font-medium px-4 h-10 border-b border-line", className)}>
      {children}
    </th>
  );
}
export function Td({ children, className }: { children?: ReactNode; className?: string }) {
  return <td className={clsx("px-4 h-12 border-b border-line text-ink", className)}>{children}</td>;
}
export function Tr({ children, onClick, className }: { children: ReactNode; onClick?: () => void; className?: string }) {
  return (
    <tr
      onClick={onClick}
      className={clsx(
        "transition-base",
        onClick && "cursor-pointer hover:bg-surface-alt",
        className,
      )}
    >
      {children}
    </tr>
  );
}

// ---- Input ----
export function Input(props: React.InputHTMLAttributes<HTMLInputElement>) {
  return (
    <input
      {...props}
      className={clsx(
        "transition-base h-8 px-3 rounded-[4px] border border-line-strong bg-surface",
        "text-sm text-ink placeholder:text-ink-faint",
        "focus:outline-none focus:border-accent focus:ring-1 focus:ring-accent/20",
        props.className,
      )}
    />
  );
}

export function Label({ children }: { children: ReactNode }) {
  return <label className="meta-label block mb-1.5">{children}</label>;
}

// ---- 空状态 ----
export function Empty({ text }: { text: string }) {
  return (
    <div className="py-16 text-center text-ink-faint text-sm">{text}</div>
  );
}

// ---- 耗时格式化 ----
export function fmtDur(ms: number | null | undefined): string {
  if (ms == null) return "—";
  if (ms < 1000) return `${ms}ms`;
  if (ms < 60000) return `${(ms / 1000).toFixed(1)}s`;
  return `${Math.floor(ms / 60000)}m${Math.floor((ms % 60000) / 1000)}s`;
}

export function fmtTime(s: string | null | undefined): string {
  if (!s) return "—";
  try {
    const d = new Date(s);
    return d.toLocaleString("zh-CN", { month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", second: "2-digit" });
  } catch { return s; }
}
