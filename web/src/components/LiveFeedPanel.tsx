// Muah: LiveFeedPanel rendering WebSocket connection state and scrollable JSON events (Milestone 3)
import type { SocketStatus, StreamEventItem } from '../hooks/useEventSocket'

interface LiveFeedPanelProps {
  status: SocketStatus
  reconnectAttempt: number
  events: StreamEventItem[]
  onReconnect: () => void
  onClear: () => void
}

const STATUS_BADGE: Record<SocketStatus, { label: string; className: string; dot: string }> = {
  connected: {
    label: 'Connected',
    className: 'bg-emerald-500/15 text-emerald-400 border-emerald-500/30',
    dot: 'bg-emerald-400',
  },
  connecting: {
    label: 'Connecting',
    className: 'bg-sky-500/15 text-sky-400 border-sky-500/30',
    dot: 'bg-sky-400 animate-pulse',
  },
  reconnecting: {
    label: 'Reconnecting',
    className: 'bg-amber-500/15 text-amber-400 border-amber-500/30',
    dot: 'bg-amber-400 animate-pulse',
  },
  disconnected: {
    label: 'Disconnected',
    className: 'bg-rose-500/15 text-rose-400 border-rose-500/30',
    dot: 'bg-rose-400',
  },
}

export default function LiveFeedPanel({
  status,
  reconnectAttempt,
  events,
  onReconnect,
  onClear,
}: LiveFeedPanelProps) {
  const badge = STATUS_BADGE[status]

  return (
    <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 shadow-lg">
      <div className="flex flex-wrap items-center justify-between gap-3 mb-4">
        <div className="flex items-center gap-3">
          <div>
            <h2 className="text-base font-semibold text-slate-100">Live Event Feed</h2>
            <p className="text-xs text-slate-400">
              Real-time events streamed from <code className="text-slate-300">/ws</code> (latest {events.length}/200).
            </p>
          </div>
          <span
            className={`inline-flex items-center gap-1.5 rounded-full border px-2.5 py-0.5 text-xs font-medium ${badge.className}`}
          >
            <span className={`h-1.5 w-1.5 rounded-full ${badge.dot}`} />
            {badge.label}
            {status === 'reconnecting' && reconnectAttempt > 0 ? ` (#${reconnectAttempt})` : ''}
          </span>
        </div>

        <div className="flex gap-2">
          <button
            type="button"
            onClick={onReconnect}
            className="rounded-md border border-slate-700 bg-slate-800 px-3 py-1.5 text-xs font-medium text-slate-200 hover:bg-slate-700"
          >
            Reconnect
          </button>
          <button
            type="button"
            onClick={onClear}
            disabled={events.length === 0}
            className="rounded-md border border-slate-700 bg-slate-800 px-3 py-1.5 text-xs font-medium text-slate-200 hover:bg-slate-700 disabled:opacity-40"
          >
            Clear
          </button>
        </div>
      </div>

      {events.length === 0 ? (
        <div className="rounded-lg border border-dashed border-slate-700 p-6 text-center text-sm text-slate-400">
          Waiting for events on <code className="text-slate-300">/ws</code>…
        </div>
      ) : (
        <div className="max-h-96 space-y-2 overflow-y-auto pr-1">
          {events.map((evt) => (
            <details
              key={evt.id}
              className="group rounded-lg border border-slate-800 bg-slate-950/70 px-3 py-2 text-xs"
            >
              <summary className="flex cursor-pointer items-center justify-between gap-3 list-none">
                <span className="font-medium text-sky-300 truncate">{evt.summary}</span>
                <span className="shrink-0 font-mono text-[11px] text-slate-500">
                  {new Date(evt.receivedAt).toLocaleTimeString()}
                </span>
              </summary>
              <pre className="mt-2 overflow-x-auto rounded border border-slate-800/80 bg-slate-900 p-2 font-mono text-[11px] text-slate-300">
                {evt.parsed !== null ? JSON.stringify(evt.parsed, null, 2) : evt.raw}
              </pre>
            </details>
          ))}
        </div>
      )}
    </section>
  )
}
