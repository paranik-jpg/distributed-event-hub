// Muah: LedgerPage hosting TransferForm, AccountsTable, LedgerDrawer, and toast notifications
import { useState } from 'react'
import { useQuery } from '@tanstack/react-query'
import { ApiError } from '../api/client'
import { fetchAccounts, type Account } from '../api/ledger'
import AccountsTable from '../components/AccountsTable'
import LedgerDrawer from '../components/LedgerDrawer'
import TransferForm from '../components/TransferForm'

export default function LedgerPage() {
  const [selectedAccount, setSelectedAccount] = useState<Account | null>(null)
  const [toast, setToast] = useState<string | null>(null)

  const accountsQuery = useQuery({
    queryKey: ['accounts'],
    queryFn: fetchAccounts,
  })

  const showToast = (message: string) => {
    setToast(message)
    window.setTimeout(() => setToast(null), 4000)
  }

  const accountsError = accountsQuery.error instanceof ApiError ? accountsQuery.error : null

  return (
    <div className="space-y-6">
      <div>
        <h2 className="text-xl font-semibold text-slate-100">Transfers &amp; Ledger</h2>
        <p className="text-xs text-slate-400">
          Submit atomic double-entry transfers and inspect immutable ledger entries.
        </p>
      </div>

      <div className="grid grid-cols-1 gap-6 lg:grid-cols-5">
        <div className="lg:col-span-2">
          <TransferForm accounts={accountsQuery.data ?? []} onSuccessToast={showToast} />
        </div>
        <div className="lg:col-span-3">
          <AccountsTable
            accounts={accountsQuery.data ?? []}
            isLoading={accountsQuery.isLoading}
            isError={accountsQuery.isError}
            errorMessage={
              accountsError
                ? `${accountsError.status} (${accountsError.error.code}): ${accountsError.error.message}`
                : undefined
            }
            selectedAccountId={selectedAccount?.id ?? null}
            onSelectAccount={setSelectedAccount}
            onRefresh={() => accountsQuery.refetch()}
            isFetching={accountsQuery.isFetching}
          />
        </div>
      </div>

      <LedgerDrawer account={selectedAccount} onClose={() => setSelectedAccount(null)} />

      {toast && (
        <div className="fixed bottom-5 right-5 z-50 rounded-lg border border-emerald-500/40 bg-emerald-950/95 px-4 py-2.5 text-xs font-medium text-emerald-200 shadow-xl">
          {toast}
        </div>
      )}
    </div>
  )
}
