// Muah: Prometheus /metrics parser and DLQ stream fetcher (Milestone 4)
import { apiFetch } from './client'

export interface TelemetrySnapshot {
  timestamp: number
  consumerLag: number
  dispatchLatencyMs: number
  avgBatchSize: number
  dlqTotal: number
}

export interface DlqEntry {
  stream: string
  id: string
  values: Record<string, unknown>
}

const API_BASE_URL = (import.meta.env.VITE_API_BASE_URL as string | undefined) ?? ''

function parseMetricSamples(text: string, metricName: string): number {
  let sum = 0
  const lines = text.split('\n')
  for (const line of lines) {
    if (!line || line.startsWith('#')) continue
    if (line.startsWith(`${metricName}{`) || line.startsWith(`${metricName} `)) {
      const parts = line.trim().split(/\s+/)
      const value = Number(parts[parts.length - 1])
      if (Number.isFinite(value)) {
        sum += value
      }
    }
  }
  return sum
}

export async function fetchTelemetry(): Promise<TelemetrySnapshot> {
  const response = await fetch(`${API_BASE_URL}/metrics`)
  if (!response.ok) {
    throw new Error(`Failed to fetch /metrics (HTTP ${response.status})`)
  }
  const text = await response.text()

  const consumerLag = parseMetricSamples(text, 'eventhub_streaming_consumer_lag')

  const latencySum = parseMetricSamples(text, 'eventhub_streaming_dispatch_latency_seconds_sum')
  const latencyCount = parseMetricSamples(text, 'eventhub_streaming_dispatch_latency_seconds_count')
  const dispatchLatencyMs = latencyCount > 0 ? (latencySum / latencyCount) * 1000 : 0

  const batchSum = parseMetricSamples(text, 'eventhub_streaming_pipeline_batch_size_sum')
  const batchCount = parseMetricSamples(text, 'eventhub_streaming_pipeline_batch_size_count')
  const avgBatchSize = batchCount > 0 ? batchSum / batchCount : 0

  const dlqTotal = parseMetricSamples(text, 'eventhub_streaming_dlq_messages_total')

  return {
    timestamp: Date.now(),
    consumerLag,
    dispatchLatencyMs,
    avgBatchSize,
    dlqTotal,
  }
}

export function fetchDlqEntries(): Promise<DlqEntry[]> {
  return apiFetch<DlqEntry[]>('/api/v1/streams/dlq')
}
