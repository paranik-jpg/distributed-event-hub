// Muah: StreamsDlqPage full operational view of StreamDlqPanel
import StreamDlqPanel from '../components/StreamDlqPanel'

export default function StreamsDlqPage() {
  return (
    <div className="space-y-4">
      <div>
        <h2 className="text-xl font-semibold text-slate-100">Streams &amp; DLQ</h2>
        <p className="text-xs text-slate-400">
          Consumer lag, latency, adaptive batch size, and dead-letter queue inspection.
        </p>
      </div>
      <StreamDlqPanel />
    </div>
  )
}
