// Muah: Health API types and fetcher for GET /healthz
import { apiFetch, type APIErrorResponse } from './client'

export type { APIErrorResponse }

export interface HealthResponse {
  status: 'ok' | 'degraded'
  service: string
  timestamp: string
}

export function fetchHealth(): Promise<HealthResponse> {
  return apiFetch<HealthResponse>('/healthz')
}
