// Muah: AccountsTable displaying balances with loading skeleton and empty state (Milestone 2)
import type { Account } from '../api/ledger'

interface AccountsTableProps {
  accounts: Account[]
  isLoading: boolean
  isError: boolean
  errorMessage?: string
  selectedAccountId: string | null
  onSelectAccount: (account: Account) => void
  onRefresh: () => void
  isFetching: boolean
}

export default function AccountsTable({
  accounts,
  isLoading,
  isError,
  errorMessage,
  selectedAccountId,
  onSelectAccount,
  onRefresh,
  isFetching,
}: AccountsTableProps) {
  return (
    <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 shadow-lg">
      <div className="flex items-center justify-between mb-4">
        <div>
          <h2 className="text-base font-semibold text-slate-100">Accounts</h2>
          <p className="text-xs text-slate-400">Click an account row to inspect ledger entries.</p>
        </div>
        <button
          type="button"
          onClick={onRefresh}
          disabled={isFetching}
          className="rounded-md border border-slate-700 bg-slate-800 px-3 py-1.5 text-xs font-medium text-slate-200 hover:bg-slate-700 disabled:opacity-50"
        >
          {isFetching ? 'Refreshing…' : 'Refresh'}
        </button>
      </div>

      {isLoading ? (
        <div className="space-y-2 animate-pulse">
          <div className="h-9 rounded bg-slate-800" />
          <div className="h-9 rounded bg-slate-800/80" />
          <div className="h-9 rounded bg-slate-800/60" />
        </div>
      ) : isError ? (
        <div className="rounded-md border border-rose-500/30 bg-rose-500/10 p-3 text-xs text-rose-300">
          {errorMessage || 'Failed to load accounts.'}
        </div>
      ) : accounts.length === 0 ? (
        <div className="rounded-lg border border-dashed border-slate-700 p-6 text-center text-sm text-slate-400">
          No accounts found in the ledger yet.
        </div>
      ) : (
        <div className="overflow-x-auto">
          <table className="w-full text-left text-xs">
            <thead>
              <tr className="border-b border-slate-800 text-slate-400">
                <th className="py-2 pr-3 font-medium">Account ID</th>
                <th className="py-2 px-3 font-medium">Currency</th>
                <th className="py-2 px-3 font-medium text-right">Balance</th>
                <th className="py-2 pl-3 font-medium text-right">Created</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/70">
              {accounts.map((acc) => {
                const isSelected = acc.id === selectedAccountId
                return (
                  <tr
                    key={acc.id}
                    onClick={() => onSelectAccount(acc)}
                    className={`cursor-pointer transition-colors hover:bg-slate-800/70 ${
                      isSelected ? 'bg-sky-500/10' : ''
                    }`}
                  >
                    <td className="py-2.5 pr-3 font-mono text-slate-200">{acc.id}</td>
                    <td className="py-2.5 px-3 text-slate-300">{acc.currency}</td>
                    <td className="py-2.5 px-3 text-right font-mono font-medium text-emerald-400">
                      {acc.balance.toLocaleString()}
                    </td>
                    <td className="py-2.5 pl-3 text-right text-slate-400">
                      {new Date(acc.created_at).toLocaleString()}
                    </td>
                  </tr>
                )
              })}
            </tbody>
          </table>
        </div>
      )}
    </section>
  )
}
