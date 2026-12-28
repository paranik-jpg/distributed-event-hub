// Muah: LiveFeedPage full operational view of LiveFeedPanel
import LiveFeedPanel from '../components/LiveFeedPanel'
import type { SocketStatus, StreamEventItem } from '../hooks/useEventSocket'

interface LiveFeedPageProps {
  status: SocketStatus
  reconnectAttempt: number
  events: StreamEventItem[]
  onReconnect: () => void
  onClear: () => void
}

export default function LiveFeedPage(props: LiveFeedPageProps) {
  return (
    <div className="space-y-4">
      <div>
        <h2 className="text-xl font-semibold text-slate-100">Live Feed</h2>
        <p className="text-xs text-slate-400">
          Real-time WebSocket stream from Redis Streams consumer groups.
        </p>
      </div>
      <LiveFeedPanel {...props} />
    </div>
  )
}
