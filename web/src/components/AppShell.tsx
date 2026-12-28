// Muah: Persistent AppShell with sidebar navigation and top status bar
import { NavLink, Outlet } from 'react-router-dom'
import { ApiError } from '../api/client'
import type { HealthResponse } from '../api/health'
import type { SocketStatus } from '../hooks/useEventSocket'

interface AppShellProps {
  health?: HealthResponse
  healthError: unknown
  healthLoading: boolean
  healthFetching: boolean
  onRefreshHealth: () => void
  wsStatus: SocketStatus
  // Muah: Auth user and logout handler (Milestone 6)
  user: string | null
  onLogout: () => void
}

const NAV_ITEMS = [
  { to: '/', label: 'Overview', end: true },
  { to: '/ledger', label: 'Transfers & Ledger', end: false },
  { to: '/feed', label: 'Live Feed', end: false },
  { to: '/streams', label: 'Streams & DLQ', end: false },
]

export default function AppShell({
  health,
  healthError,
  healthLoading,
  healthFetching,
  onRefreshHealth,
  wsStatus,
  user,
  onLogout,
}: AppShellProps) {
  const apiHealthError = healthError instanceof ApiError ? healthError : null

  return (
    <div className="min-h-screen bg-slate-950 text-slate-100 flex">
      {/* Left Sidebar Navigation */}
      <aside className="w-56 shrink-0 border-r border-slate-800 bg-slate-900/90 flex flex-col">
        <div className="border-b border-slate-800 px-5 py-4">
          <h1 className="text-sm font-semibold tracking-tight text-slate-100">
            Distributed Event Hub
          </h1>
          <p className="text-[11px] text-slate-400">Operational Console</p>
        </div>
        <nav className="flex-1 space-y-1 p-3">
          {NAV_ITEMS.map((item) => (
            <NavLink
              key={item.to}
              to={item.to}
              end={item.end}
              className={({ isActive }) =>
                `block rounded-lg px-3 py-2 text-xs font-medium transition-colors ${
                  isActive
                    ? 'bg-sky-600/20 text-sky-300 border border-sky-500/30'
                    : 'text-slate-300 hover:bg-slate-800 hover:text-slate-100 border border-transparent'
                }`
              }
            >
              {item.label}
            </NavLink>
          ))}
        </nav>

        {/* Muah: Sidebar operator identity and Logout button (Milestone 6) */}
        <div className="border-t border-slate-800 p-3 space-y-2">
          {user && (
            <div className="px-2 text-[11px] text-slate-400 truncate">
              Signed in as <span className="font-mono text-slate-200">{user}</span>
            </div>
          )}
          <button
            type="button"
            onClick={onLogout}
            className="w-full rounded-md border border-slate-700 bg-slate-800 px-3 py-1.5 text-xs font-medium text-slate-200 hover:bg-slate-700"
          >
            Logout
          </button>
        </div>
      </aside>

      {/* Main Content Area */}
      <div className="flex-1 flex flex-col min-w-0">
        <header className="border-b border-slate-800 bg-slate-900/70 backdrop-blur px-6 py-3 flex flex-wrap items-center justify-between gap-3">
          <div className="text-xs font-medium text-slate-400">
            DEH · Cluster Telemetry &amp; Ledger
          </div>

          <div className="flex items-center gap-2.5 text-xs">
            {/* WebSocket Status Pill */}
            <div className="flex items-center gap-1.5 rounded-full border border-slate-700 bg-slate-900 px-3 py-1">
              <span
                className={`h-2 w-2 rounded-full ${
                  wsStatus === 'connected'
                    ? 'bg-emerald-400'
                    : wsStatus === 'reconnecting'
                      ? 'bg-amber-400 animate-pulse'
                      : wsStatus === 'connecting'
                        ? 'bg-sky-400 animate-pulse'
                        : 'bg-rose-400'
                }`}
              />
              <span className="font-medium text-slate-300 capitalize">ws: {wsStatus}</span>
            </div>

            {/* /healthz Badge */}
            {healthLoading ? (
              <span className="text-slate-400">Checking /healthz…</span>
            ) : health ? (
              <div className="flex items-center gap-1.5 rounded-full border border-slate-700 bg-slate-900 px-3 py-1">
                <span
                  className={`h-2 w-2 rounded-full ${
                    health.status === 'ok' ? 'bg-emerald-400' : 'bg-amber-400'
                  }`}
                />
                <span className="font-medium text-slate-200">{health.status}</span>
                <span className="text-slate-500">·</span>
                <span className="font-mono text-slate-400">{health.service}</span>
              </div>
            ) : (
              <span className="rounded-full border border-rose-500/30 bg-rose-500/10 px-3 py-1 text-rose-300">
                {apiHealthError ? `healthz ${apiHealthError.status}` : 'healthz unreachable'}
              </span>
            )}

            <button
              type="button"
              onClick={onRefreshHealth}
              disabled={healthFetching}
              className="rounded-md border border-slate-700 bg-slate-800 px-2.5 py-1 text-xs font-medium text-slate-200 hover:bg-slate-700 disabled:opacity-50"
            >
              {healthFetching ? 'Checking…' : 'Refresh'}
            </button>
          </div>
        </header>

        <main className="flex-1 p-6 mx-auto w-full max-w-6xl">
          <Outlet />
        </main>
      </div>
    </div>
  )
}
