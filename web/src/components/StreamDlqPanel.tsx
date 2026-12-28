// Muah: StreamDlqPanel polling Prometheus /metrics and /api/v1/streams/dlq (Milestone 4)
import { useEffect, useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { fetchDlqEntries, fetchTelemetry, type TelemetrySnapshot } from '../api/telemetry'
import MetricSparklineCard from './MetricSparklineCard'

const MAX_HISTORY = 30
const POLL_INTERVAL_MS = 4000

export default function StreamDlqPanel() {
  const [paused, setPaused] = useState(false)
  const [history, setHistory] = useState<TelemetrySnapshot[]>([])

  const telemetryQuery = useQuery({
    queryKey: ['telemetry'],
    queryFn: fetchTelemetry,
    refetchInterval: paused ? false : POLL_INTERVAL_MS,
  })

  const dlqQuery = useQuery({
    queryKey: ['dlq-entries'],
    queryFn: fetchDlqEntries,
    refetchInterval: paused ? false : POLL_INTERVAL_MS,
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
  const dlqEntries = dlqQuery.data ?? []

  const handleRefresh = () => {
    telemetryQuery.refetch()
    dlqQuery.refetch()
  }

  return (
    <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 shadow-lg space-y-5">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h2 className="text-base font-semibold text-slate-100">Stream Telemetry &amp; DLQ</h2>
          <p className="text-xs text-slate-400">
            Polled from <code className="text-slate-300">/metrics</code> and{' '}
            <code className="text-slate-300">/api/v1/streams/dlq</code> every 4s (rolling {history.length}/{MAX_HISTORY} samples).
          </p>
        </div>

        <div className="flex gap-2">
          <button
            type="button"
            onClick={() => setPaused((p) => !p)}
            className="rounded-md border border-slate-700 bg-slate-800 px-3 py-1.5 text-xs font-medium text-slate-200 hover:bg-slate-700"
          >
            {paused ? 'Resume' : 'Pause'}
          </button>
          <button
            type="button"
            onClick={handleRefresh}
            disabled={telemetryQuery.isFetching || dlqQuery.isFetching}
            className="rounded-md border border-slate-700 bg-slate-800 px-3 py-1.5 text-xs font-medium text-slate-200 hover:bg-slate-700 disabled:opacity-50"
          >
            Refresh
          </button>
        </div>
      </div>

      {telemetryQuery.isError && (
        <div className="rounded-md border border-rose-500/30 bg-rose-500/10 px-3 py-2 text-xs text-rose-300">
          {telemetryQuery.error instanceof Error
            ? telemetryQuery.error.message
            : 'Unable to fetch /metrics.'}
        </div>
      )}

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

      <div>
        <div className="flex items-center justify-between mb-2">
          <h3 className="text-xs font-semibold uppercase tracking-wide text-slate-300">
            Dead-Letter Queue Entries ({dlqEntries.length})
          </h3>
        </div>

        {dlqQuery.isError ? (
          <div className="rounded-md border border-amber-500/30 bg-amber-500/10 px-3 py-2 text-xs text-amber-300">
            DLQ endpoint unavailable — rely on the DLQ Total counter above.
          </div>
        ) : dlqEntries.length === 0 ? (
          <div className="rounded-lg border border-dashed border-slate-700 p-4 text-center text-xs text-slate-400">
            No poison-pill messages in <code className="text-slate-300">events:dlq:*</code>.
          </div>
        ) : (
          <div className="max-h-60 space-y-2 overflow-y-auto pr-1">
            {dlqEntries.map((entry) => (
              <details
                key={`${entry.stream}-${entry.id}`}
                className="rounded-lg border border-rose-500/20 bg-slate-950/70 px-3 py-2 text-xs"
              >
                <summary className="flex cursor-pointer items-center justify-between gap-2 list-none">
                  <span className="font-mono text-rose-300 truncate">{entry.stream}</span>
                  <span className="shrink-0 font-mono text-[11px] text-slate-400">{entry.id}</span>
                </summary>
                <pre className="mt-2 overflow-x-auto rounded border border-slate-800 bg-slate-900 p-2 font-mono text-[11px] text-slate-300">
                  {JSON.stringify(entry.values, null, 2)}
                </pre>
              </details>
            ))}
          </div>
        )}
      </div>
    </section>
  )
}
