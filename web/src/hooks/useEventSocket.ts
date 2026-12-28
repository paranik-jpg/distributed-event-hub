// Muah: WebSocket hook with exponential backoff, jitter, bounded buffer, and query invalidation (Milestone 3)
import { useCallback, useEffect, useRef, useState } from 'react'
import { useQueryClient } from '@tanstack/react-query'

export type SocketStatus = 'connecting' | 'connected' | 'reconnecting' | 'disconnected'

export interface StreamEventItem {
  id: string
  receivedAt: string
  raw: string
  parsed: unknown | null
  summary: string
}

const MAX_EVENTS = 200
const BASE_BACKOFF_MS = 500
const MAX_BACKOFF_MS = 10_000

function resolveWsUrl(): string {
  const configured = import.meta.env.VITE_WS_URL as string | undefined
  if (configured && configured.trim() !== '') {
    return configured.trim()
  }
  const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:'
  return `${protocol}//${window.location.host}/ws`
}

function summarizeEvent(raw: string, parsed: unknown | null): string {
  if (parsed && typeof parsed === 'object') {
    const obj = parsed as Record<string, unknown>
    if (typeof obj.event_type === 'string') return obj.event_type
    if (typeof obj.type === 'string') return obj.type
    if (obj.transfer && typeof obj.transfer === 'object') return 'TRANSFER_CREATED'
    if ('from_account_id' in obj && 'to_account_id' in obj) return 'TRANSFER_EVENT'
  }
  return raw.length > 60 ? `${raw.slice(0, 60)}…` : raw
}

function looksLikeTransferEvent(parsed: unknown | null): boolean {
  if (!parsed || typeof parsed !== 'object') return false
  const obj = parsed as Record<string, unknown>
  const text = `${String(obj.event_type ?? '')} ${String(obj.type ?? '')} ${String(obj.aggregate_type ?? '')}`.toLowerCase()
  return (
    text.includes('transfer') ||
    text.includes('ledger') ||
    'transfer_id' in obj ||
    'from_account_id' in obj ||
    'to_account_id' in obj ||
    'transfer' in obj
  )
}

export function useEventSocket() {
  const queryClient = useQueryClient()
  const [status, setStatus] = useState<SocketStatus>('disconnected')
  const [reconnectAttempt, setReconnectAttempt] = useState(0)
  const [events, setEvents] = useState<StreamEventItem[]>([])

  const socketRef = useRef<WebSocket | null>(null)
  const reconnectTimerRef = useRef<number | null>(null)
  const manualCloseRef = useRef(false)
  const mountedRef = useRef(true)
  const attemptRef = useRef(0)

  const clearReconnectTimer = useCallback(() => {
    if (reconnectTimerRef.current !== null) {
      window.clearTimeout(reconnectTimerRef.current)
      reconnectTimerRef.current = null
    }
  }, [])

  const scheduleReconnect = useCallback(
    (connectFn: () => void) => {
      if (!mountedRef.current || manualCloseRef.current) return
      clearReconnectTimer()

      const nextAttempt = attemptRef.current + 1
      attemptRef.current = nextAttempt
      setReconnectAttempt(nextAttempt)
      setStatus('reconnecting')

      const expDelay = Math.min(BASE_BACKOFF_MS * 2 ** (nextAttempt - 1), MAX_BACKOFF_MS)
      const jitter = Math.floor(Math.random() * 250)
      reconnectTimerRef.current = window.setTimeout(() => {
        connectFn()
      }, expDelay + jitter)
    },
    [clearReconnectTimer],
  )

  const connect = useCallback(() => {
    if (!mountedRef.current) return
    clearReconnectTimer()
    manualCloseRef.current = false

    if (socketRef.current) {
      socketRef.current.onclose = null
      socketRef.current.onerror = null
      socketRef.current.onmessage = null
      socketRef.current.onopen = null
      socketRef.current.close()
      socketRef.current = null
    }

    setStatus(attemptRef.current > 0 ? 'reconnecting' : 'connecting')

    const ws = new WebSocket(resolveWsUrl())
    socketRef.current = ws

    ws.onopen = () => {
      if (!mountedRef.current) {
        ws.close()
        return
      }
      attemptRef.current = 0
      setReconnectAttempt(0)
      setStatus('connected')
    }

    ws.onmessage = (event) => {
      if (!mountedRef.current) return
      const payload = typeof event.data === 'string' ? event.data : String(event.data)
      // Muah: backend writePump batches queued messages separated by newlines.
      const lines = payload
        .split('\n')
        .map((line) => line.trim())
        .filter(Boolean)

      let shouldInvalidate = false
      const newItems: StreamEventItem[] = lines.map((line, idx) => {
        let parsed: unknown | null = null
        try {
          parsed = JSON.parse(line)
        } catch {
          parsed = null
        }
        if (looksLikeTransferEvent(parsed)) {
          shouldInvalidate = true
        }
        return {
          id: `${Date.now()}-${idx}-${Math.random().toString(16).slice(2, 8)}`,
          receivedAt: new Date().toISOString(),
          raw: line,
          parsed,
          summary: summarizeEvent(line, parsed),
        }
      })

      if (newItems.length > 0) {
        setEvents((prev) => [...newItems.reverse(), ...prev].slice(0, MAX_EVENTS))
      }

      if (shouldInvalidate) {
        queryClient.invalidateQueries({ queryKey: ['accounts'] })
        queryClient.invalidateQueries({ queryKey: ['entries'] })
      }
    }

    ws.onerror = () => {
      // onclose handles reconnect scheduling consistently.
    }

    ws.onclose = () => {
      socketRef.current = null
      if (!mountedRef.current || manualCloseRef.current) {
        setStatus('disconnected')
        return
      }
      scheduleReconnect(connect)
    }
  }, [clearReconnectTimer, queryClient, scheduleReconnect])

  const disconnect = useCallback(() => {
    manualCloseRef.current = true
    clearReconnectTimer()
    if (socketRef.current) {
      socketRef.current.close()
      socketRef.current = null
    }
    setStatus('disconnected')
  }, [clearReconnectTimer])

  const clearEvents = useCallback(() => {
    setEvents([])
  }, [])

  useEffect(() => {
    mountedRef.current = true
    connect()
    return () => {
      mountedRef.current = false
      manualCloseRef.current = true
      clearReconnectTimer()
      if (socketRef.current) {
        socketRef.current.onclose = null
        socketRef.current.close()
        socketRef.current = null
      }
    }
  }, [clearReconnectTimer, connect])

  return {
    status,
    reconnectAttempt,
    events,
    connect,
    disconnect,
    clearEvents,
  }
}
