// Muah: App router with AuthProvider, /login route, and protected console shell (Milestone 6)
import { Navigate, Route, Routes, useLocation } from 'react-router-dom'
import { useQuery } from '@tanstack/react-query'
import { fetchHealth } from './api/health'
import AppShell from './components/AppShell'
import { AuthProvider, useAuth } from './context/AuthContext'
import { useEventSocket } from './hooks/useEventSocket'
import LedgerPage from './pages/LedgerPage'
import LiveFeedPage from './pages/LiveFeedPage'
import LoginPage from './pages/LoginPage'
import OverviewPage from './pages/OverviewPage'
import StreamsDlqPage from './pages/StreamsDlqPage'

function ProtectedConsole() {
  const { user, logout } = useAuth()

  const healthQuery = useQuery({
    queryKey: ['healthz'],
    queryFn: fetchHealth,
    refetchInterval: 10000,
  })

  // Muah: Only mounts and opens /ws while authenticated inside ProtectedConsole.
  const eventSocket = useEventSocket()

  return (
    <Routes>
      <Route
        element={
          <AppShell
            health={healthQuery.data}
            healthError={healthQuery.error}
            healthLoading={healthQuery.isLoading}
            healthFetching={healthQuery.isFetching}
            onRefreshHealth={() => healthQuery.refetch()}
            wsStatus={eventSocket.status}
            user={user}
            onLogout={logout}
          />
        }
      >
        <Route
          path="/"
          element={<OverviewPage health={healthQuery.data} events={eventSocket.events} />}
        />
        <Route path="/ledger" element={<LedgerPage />} />
        <Route
          path="/feed"
          element={
            <LiveFeedPage
              status={eventSocket.status}
              reconnectAttempt={eventSocket.reconnectAttempt}
              events={eventSocket.events}
              onReconnect={eventSocket.connect}
              onClear={eventSocket.clearEvents}
            />
          }
        />
        <Route path="/streams" element={<StreamsDlqPage />} />
        <Route path="*" element={<Navigate to="/" replace />} />
      </Route>
    </Routes>
  )
}

function RequireAuth() {
  const { isAuthenticated } = useAuth()
  const location = useLocation()
  if (!isAuthenticated) {
    return <Navigate to="/login" state={{ from: location }} replace />
  }
  return <ProtectedConsole />
}

export default function App() {
  return (
    <AuthProvider>
      <Routes>
        <Route path="/login" element={<LoginPage />} />
        <Route path="/*" element={<RequireAuth />} />
      </Routes>
    </AuthProvider>
  )
}
