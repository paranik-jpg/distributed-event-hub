// Muah: OverviewPage showing /healthz summary, KPI sparklines, recent events preview, and link to /ledger
import { useEffect, useState } from 'react'
import { Link } from 'react-router-dom'
import { useQuery } from '@tanstack/react-query'
import type { HealthResponse } from '../api/health'
import { fetchTelemetry, type TelemetrySnapshot } from '../api/telemetry'
import MetricSparklineCard from '../components/MetricSparklineCard'
import type { StreamEventItem } from '../hooks/useEventSocket'

interface OverviewPageProps {
  health?: HealthResponse
  events: StreamEventItem[]
}

const MAX_HISTORY = 30

export default function OverviewPage({ health, events }: OverviewPageProps) {
  const [history, setHistory] = useState<TelemetrySnapshot[]>([])

  const telemetryQuery = useQuery({
    queryKey: ['telemetry'],
    queryFn: fetchTelemetry,
    refetchInterval: 4000,
  })

  useEffect(() => {
    if (!telemetryQuery.data) return
    const sample = telemetryQuery.data
    setHistory((prev) => {
      if (prev.length > 0 && prev[prev.length - 1].timestamp === sample.timestamp) {
        return prev
      }
      return [...prev, sample].slice(-MAX_HISTORY)
    })
  }, [telemetryQuery.data])

  const latest = telemetryQuery.data
  const recentEvents = events.slice(0, 5)

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h2 className="text-xl font-semibold text-slate-100">Overview</h2>
          <p className="text-xs text-slate-400">
            Real-time health, streaming KPIs, and recent events.
          </p>
        </div>
        <Link
          to="/ledger"
          className="rounded-md bg-sky-600 px-3.5 py-2 text-xs font-medium text-white hover:bg-sky-500"
        >
          Open Transfers &amp; Ledger →
        </Link>
      </div>

      {/* /healthz summary card */}
      <section className="rounded-xl border border-slate-800 bg-slate-900 p-4 flex flex-wrap items-center justify-between gap-4 text-xs">
        <div className="flex items-center gap-3">
          <span
            className={`h-2.5 w-2.5 rounded-full ${
              health?.status === 'ok'
                ? 'bg-emerald-400'
                : health?.status === 'degraded'
                  ? 'bg-amber-400'
                  : 'bg-rose-400'
            }`}
          />
          <div>
            <div className="font-semibold text-slate-100">
              System Status: {health ? health.status.toUpperCase() : 'UNAVAILABLE'}
            </div>
            <div className="text-slate-400">
              Service: <span className="font-mono text-slate-300">{health?.service ?? '—'}</span>
            </div>
          </div>
        </div>
        <div className="font-mono text-slate-400">{health?.timestamp ?? '—'}</div>
      </section>

      {/* 4 KPI sparkline cards */}
      <div className="grid grid-cols-1 gap-3 sm:grid-cols-2 lg:grid-cols-4">
        <MetricSparklineCard
          label="Consumer Lag"
          value={latest ? latest.consumerLag.toFixed(0) : '—'}
          unit="msgs"
          history={history.map((h) => h.consumerLag)}
          strokeClass="stroke-amber-400"
        />
        <MetricSparklineCard
          label="Dispatch Latency"
          value={latest ? latest.dispatchLatencyMs.toFixed(1) : '—'}
          unit="ms avg"
          history={history.map((h) => h.dispatchLatencyMs)}
          strokeClass="stroke-sky-400"
        />
        <MetricSparklineCard
          label="Batch Size"
          value={latest ? latest.avgBatchSize.toFixed(1) : '—'}
          unit="items avg"
          history={history.map((h) => h.avgBatchSize)}
          strokeClass="stroke-emerald-400"
        />
        <MetricSparklineCard
          label="DLQ Total"
          value={latest ? latest.dlqTotal.toFixed(0) : '—'}
          unit="msgs"
          history={history.map((h) => h.dlqTotal)}
          strokeClass="stroke-rose-400"
        />
      </div>

      {/* Compact recent events preview */}
      <section className="rounded-xl border border-slate-800 bg-slate-900 p-5">
        <div className="flex items-center justify-between mb-3">
          <h3 className="text-sm font-semibold text-slate-100">Recent Events</h3>
          <Link to="/feed" className="text-xs text-sky-400 hover:underline">
            View full feed →
          </Link>
        </div>
        {recentEvents.length === 0 ? (
          <p className="text-xs text-slate-400">No events received yet on /ws.</p>
        ) : (
          <ul className="divide-y divide-slate-800/70 text-xs">
            {recentEvents.map((evt) => (
              <li key={evt.id} className="flex items-center justify-between gap-3 py-2">
                <span className="font-medium text-sky-300 truncate">{evt.summary}</span>
                <span className="shrink-0 font-mono text-[11px] text-slate-500">
                  {new Date(evt.receivedAt).toLocaleTimeString()}
                </span>
              </li>
            ))}
          </ul>
        )}
      </section>
    </div>
  )
}
