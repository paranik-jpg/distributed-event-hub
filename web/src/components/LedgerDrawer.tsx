// Muah: LedgerDrawer displaying debit/credit entries and client-side CSV export (Milestone 2)
import { useQuery } from '@tanstack/react-query'
import { ApiError } from '../api/client'
import { fetchAccountEntries, type Account, type LedgerEntry } from '../api/ledger'

interface LedgerDrawerProps {
  account: Account | null
  onClose: () => void
}

function downloadEntriesCsv(account: Account, entries: LedgerEntry[]) {
  const header = ['id', 'account_id', 'transfer_id', 'type', 'txn', 'created_at']
  const rows = entries.map((e) => [
    e.id,
    e.account_id,
    e.transfer_id ?? '',
    e.txn < 0 ? 'debit' : 'credit',
    String(e.txn),
    e.created_at,
  ])
  const csv = [header, ...rows]
    .map((row) => row.map((cell) => `"${cell.replace(/"/g, '""')}"`).join(','))
    .join('\n')

  const blob = new Blob([csv], { type: 'text/csv;charset=utf-8;' })
  const url = URL.createObjectURL(blob)
  const link = document.createElement('a')
  link.href = url
  link.download = `ledger-${account.id}.csv`
  link.click()
  URL.revokeObjectURL(url)
}

export default function LedgerDrawer({ account, onClose }: LedgerDrawerProps) {
  const { data: entries = [], isLoading, error } = useQuery({
    queryKey: ['entries', account?.id],
    queryFn: () => fetchAccountEntries(account!.id),
    enabled: Boolean(account),
  })

  if (!account) return null

  const apiError = error instanceof ApiError ? error : null

  return (
    <div className="fixed inset-0 z-40 flex justify-end bg-slate-950/70 backdrop-blur-sm">
      <div className="flex h-full w-full max-w-xl flex-col border-l border-slate-800 bg-slate-900 shadow-2xl">
        <div className="flex items-start justify-between border-b border-slate-800 p-5">
          <div>
            <h3 className="text-base font-semibold text-slate-100">Ledger Entries</h3>
            <p className="mt-0.5 font-mono text-xs text-slate-400 break-all">{account.id}</p>
            <p className="mt-1 text-xs text-slate-300">
              Balance:{' '}
              <span className="font-mono font-medium text-emerald-400">
                {account.balance.toLocaleString()} {account.currency}
              </span>
            </p>
          </div>
          <div className="flex gap-2">
            <button
              type="button"
              onClick={() => downloadEntriesCsv(account, entries)}
              disabled={entries.length === 0}
              className="rounded-md border border-slate-700 bg-slate-800 px-3 py-1.5 text-xs font-medium text-slate-200 hover:bg-slate-700 disabled:opacity-40"
            >
              Download CSV
            </button>
            <button
              type="button"
              onClick={onClose}
              className="rounded-md border border-slate-700 bg-slate-800 px-3 py-1.5 text-xs text-slate-300 hover:bg-slate-700"
            >
              Close
            </button>
          </div>
        </div>

        <div className="flex-1 overflow-y-auto p-5">
          {isLoading ? (
            <div className="space-y-2 animate-pulse">
              <div className="h-10 rounded bg-slate-800" />
              <div className="h-10 rounded bg-slate-800/80" />
              <div className="h-10 rounded bg-slate-800/60" />
            </div>
          ) : error ? (
            <div className="rounded-md border border-rose-500/30 bg-rose-500/10 p-3 text-xs text-rose-300">
              {apiError ? `${apiError.status} (${apiError.error.code}): ${apiError.error.message}` : 'Failed to load entries.'}
            </div>
          ) : entries.length === 0 ? (
            <div className="rounded-lg border border-dashed border-slate-700 p-6 text-center text-sm text-slate-400">
              No ledger entries recorded for this account.
            </div>
          ) : (
            <table className="w-full text-left text-xs">
              <thead>
                <tr className="border-b border-slate-800 text-slate-400">
                  <th className="py-2 pr-2 font-medium">Type</th>
                  <th className="py-2 px-2 font-medium text-right">Amount</th>
                  <th className="py-2 px-2 font-medium">Transfer</th>
                  <th className="py-2 pl-2 font-medium text-right">Timestamp</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-800/70">
                {entries.map((entry) => {
                  const isDebit = entry.txn < 0
                  return (
                    <tr key={entry.id}>
                      <td className="py-2.5 pr-2">
                        <span
                          className={`inline-flex rounded-full px-2 py-0.5 text-[10px] font-medium uppercase ${
                            isDebit
                              ? 'bg-rose-500/15 text-rose-400 border border-rose-500/30'
                              : 'bg-emerald-500/15 text-emerald-400 border border-emerald-500/30'
                          }`}
                        >
                          {isDebit ? 'debit' : 'credit'}
                        </span>
                      </td>
                      <td
                        className={`py-2.5 px-2 text-right font-mono font-medium ${
                          isDebit ? 'text-rose-400' : 'text-emerald-400'
                        }`}
                      >
                        {entry.txn > 0 ? `+${entry.txn.toLocaleString()}` : entry.txn.toLocaleString()}
                      </td>
                      <td className="py-2.5 px-2 font-mono text-slate-400">
                        {entry.transfer_id ? `${entry.transfer_id.slice(0, 8)}…` : '—'}
                      </td>
                      <td className="py-2.5 pl-2 text-right text-slate-400">
                        {new Date(entry.created_at).toLocaleString()}
                      </td>
                    </tr>
                  )
                })}
              </tbody>
            </table>
          )}
        </div>
      </div>
    </div>
  )
}
