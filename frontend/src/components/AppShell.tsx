/* AppShell: 240 sidebar + content. Swiss 极简, lucide 图标, 无 emoji. */
import { NavLink } from "react-router-dom";
import {
  LayoutGrid, Workflow, GitBranch, GitFork, BarChart3,
  Clock, Plug, Settings,
} from "lucide-react";
import { clsx } from "clsx";
import type { ReactNode } from "react";

const NAV = [
  { to: "/", label: "Overview", icon: LayoutGrid, end: true },
  { to: "/jobs", label: "Jobs", icon: Workflow },
  { to: "/workflows", label: "Workflows", icon: GitBranch },
  { to: "/prompts", label: "Prompts", icon: GitFork },
  { to: "/analysis", label: "Analysis", icon: BarChart3 },
  { to: "/triggers", label: "Triggers", icon: Clock },
  { to: "/leaves", label: "Leaves", icon: Plug },
  { to: "/settings", label: "Settings", icon: Settings },
];

function Sidebar() {
  return (
    <aside className="w-60 shrink-0 border-r border-line bg-surface flex flex-col">
      {/* 品牌 */}
      <div className="h-14 flex items-center px-6 border-b border-line">
        <span className="text-[15px] font-semibold tracking-[-0.02em] text-ink">Cogniflow</span>
        <span className="ml-2 text-[11px] text-ink-faint mono">v0.3</span>
      </div>

      {/* 导航 */}
      <nav className="flex-1 py-4 px-3 space-y-0.5">
        {NAV.map(({ to, label, icon: Icon, end }) => (
          <NavLink
            key={to}
            to={to}
            end={end}
            className={({ isActive }) =>
              clsx(
                "transition-base relative flex items-center gap-2.5 px-3 h-9 rounded-[4px]",
                "text-[13px] font-medium",
                isActive
                  ? "text-ink bg-surface-alt"
                  : "text-ink-soft hover:text-ink hover:bg-surface-alt/60",
              )
            }
          >
            {({ isActive }) => (
              <>
                {isActive && (
                  <span className="absolute left-0 top-1/2 -translate-y-1/2 w-[2px] h-4 bg-accent rounded-r" />
                )}
                <Icon size={16} strokeWidth={1.5} className={isActive ? "text-accent" : ""} />
                <span>{label}</span>
              </>
            )}
          </NavLink>
        ))}
      </nav>

      {/* 底部状态 */}
      <div className="border-t border-line px-6 py-3">
        <p className="meta-label">System</p>
        <div className="mt-1.5 flex items-center gap-1.5">
          <span className="w-1.5 h-1.5 rounded-full bg-ok" />
          <span className="text-xs text-ink-soft">Operational</span>
        </div>
      </div>
    </aside>
  );
}

function Topbar({ title, subtitle }: { title: string; subtitle?: string }) {
  return (
    <header className="h-14 border-b border-line bg-surface/80 backdrop-blur-sm flex items-center justify-between px-8 sticky top-0 z-10">
      <div>
        <h1 className="text-[18px] font-semibold tracking-[-0.01em] text-ink leading-none">{title}</h1>
        {subtitle && <p className="text-xs text-ink-soft mt-1">{subtitle}</p>}
      </div>
    </header>
  );
}

export function AppShell({ title, subtitle, children }: { title: string; subtitle?: string; children: ReactNode }) {
  return (
    <div className="flex h-screen overflow-hidden">
      <Sidebar />
      <div className="flex-1 flex flex-col overflow-hidden">
        <Topbar title={title} subtitle={subtitle} />
        <main className="flex-1 overflow-auto">
          <div className="max-w-[1200px] mx-auto px-8 py-8">
            {children}
          </div>
        </main>
      </div>
    </div>
  );
}
