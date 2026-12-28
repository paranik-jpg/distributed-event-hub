// Muah: AuthContext managing JWT/user session state and 401 logout hook (Milestone 6)
import { createContext, useCallback, useContext, useEffect, useState, type ReactNode } from 'react'
import { loginRequest, logoutRequest, type LoginRequest } from '../api/auth'
import { getAuthToken, setAuthToken, setOnUnauthorized } from '../api/client'

interface AuthContextValue {
  isAuthenticated: boolean
  user: string | null
  login: (creds: LoginRequest) => Promise<void>
  logout: () => Promise<void>
}

const USER_STORAGE_KEY = 'deh_auth_user'

const AuthContext = createContext<AuthContextValue | null>(null)

function loadStoredUser(): string | null {
  try {
    return sessionStorage.getItem(USER_STORAGE_KEY)
  } catch {
    return null
  }
}

export function AuthProvider({ children }: { children: ReactNode }) {
  const [token, setToken] = useState<string | null>(() => getAuthToken())
  const [user, setUser] = useState<string | null>(() => (getAuthToken() ? loadStoredUser() : null))

  const clearSession = useCallback(() => {
    setAuthToken(null)
    setToken(null)
    setUser(null)
    try {
      sessionStorage.removeItem(USER_STORAGE_KEY)
    } catch {
      // Ignore storage errors.
    }
  }, [])

  useEffect(() => {
    setOnUnauthorized(clearSession)
    return () => setOnUnauthorized(null)
  }, [clearSession])

  const login = useCallback(async (creds: LoginRequest) => {
    const res = await loginRequest(creds)
    setAuthToken(res.token)
    setToken(res.token)
    setUser(res.username)
    try {
      sessionStorage.setItem(USER_STORAGE_KEY, res.username)
    } catch {
      // Ignore storage errors.
    }
  }, [])

  const logout = useCallback(async () => {
    try {
      await logoutRequest()
    } catch {
      // Clear client state even if server logout fails.
    } finally {
      clearSession()
    }
  }, [clearSession])

  return (
    <AuthContext.Provider
      value={{
        isAuthenticated: Boolean(token),
        user,
        login,
        logout,
      }}
    >
      {children}
    </AuthContext.Provider>
  )
}

export function useAuth() {
  const ctx = useContext(AuthContext)
  if (!ctx) {
    throw new Error('useAuth must be used inside AuthProvider')
  }
  return ctx
}
