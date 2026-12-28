// Muah: Typed fetch wrapper with Bearer token, cookie support, and 401 unauthorized handler (Milestone 6)

export interface APIErrorResponse {
  code: string
  message: string
  retry_after?: number
}

export class ApiError extends Error {
  public readonly status: number
  public readonly error: APIErrorResponse

  constructor(status: number, error: APIErrorResponse) {
    super(error.message || `HTTP ${status}`)
    this.name = 'ApiError'
    this.status = status
    this.error = error
  }
}

const API_BASE_URL = (import.meta.env.VITE_API_BASE_URL as string | undefined) ?? ''
const TOKEN_STORAGE_KEY = 'deh_auth_token'

let inMemoryToken: string | null = null
let onUnauthorizedHandler: (() => void) | null = null

export function setAuthToken(token: string | null) {
  inMemoryToken = token
  try {
    if (token) {
      sessionStorage.setItem(TOKEN_STORAGE_KEY, token)
    } else {
      sessionStorage.removeItem(TOKEN_STORAGE_KEY)
    }
  } catch {
    // Ignore storage errors in restricted environments.
  }
}

export function getAuthToken(): string | null {
  if (inMemoryToken) return inMemoryToken
  try {
    const stored = sessionStorage.getItem(TOKEN_STORAGE_KEY)
    if (stored) {
      inMemoryToken = stored
      return stored
    }
  } catch {
    // Ignore storage errors.
  }
  return null
}

export function setOnUnauthorized(handler: (() => void) | null) {
  onUnauthorizedHandler = handler
}

export async function apiFetch<T>(path: string, init?: RequestInit): Promise<T> {
  const url = `${API_BASE_URL}${path}`
  const token = getAuthToken()
  const headers: Record<string, string> = {
    'Content-Type': 'application/json',
    ...((init?.headers as Record<string, string> | undefined) ?? {}),
  }
  if (token) {
    headers.Authorization = `Bearer ${token}`
  }

  const response = await fetch(url, {
    ...init,
    credentials: 'include',
    headers,
  })

  if (!response.ok) {
    let parsedError: APIErrorResponse = {
      code: `HTTP_${response.status}`,
      message: response.statusText || 'Request failed',
    }

    try {
      const body = await response.json()
      if (body && typeof body === 'object') {
        parsedError = {
          code: typeof body.code === 'string' ? body.code : `HTTP_${response.status}`,
          message:
            typeof body.message === 'string'
              ? body.message
              : typeof body.error === 'string'
                ? body.error
                : response.statusText || 'Request failed',
          ...(typeof body.retry_after === 'number' ? { retry_after: body.retry_after } : {}),
        }
      }
    } catch {
      // Fallback already set when response body is not JSON.
    }

    // Muah: Clear local token and notify auth layer on 401 from non-auth endpoints.
    if (response.status === 401 && !path.startsWith('/api/v1/auth/')) {
      setAuthToken(null)
      onUnauthorizedHandler?.()
    }

    throw new ApiError(response.status, parsedError)
  }

  if (response.status === 204) {
    return undefined as T
  }

  return (await response.json()) as T
}
