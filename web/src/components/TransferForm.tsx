// Muah: TransferForm with client-side validation, idempotency key, and 429 countdown (Milestone 2)
import { useEffect, useState } from 'react'
import { useMutation, useQueryClient } from '@tanstack/react-query'
import { ApiError } from '../api/client'
import { postTransfer, type Account } from '../api/ledger'

interface TransferFormProps {
  accounts: Account[]
  onSuccessToast: (message: string) => void
}

function generateIdempotencyKey(): string {
  if (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function') {
    return crypto.randomUUID()
  }
  return `tx-${Date.now()}-${Math.random().toString(16).slice(2, 10)}`
}

export default function TransferForm({ accounts, onSuccessToast }: TransferFormProps) {
  const queryClient = useQueryClient()
  const [fromAccountId, setFromAccountId] = useState('')
  const [toAccountId, setToAccountId] = useState('')
  const [amount, setAmount] = useState('')
  const [currency, setCurrency] = useState('USD')
  const [transferId, setTransferId] = useState(() => generateIdempotencyKey())
  const [validationError, setValidationError] = useState<string | null>(null)
  const [copied, setCopied] = useState(false)
  const [retryCountdown, setRetryCountdown] = useState(0)

  useEffect(() => {
    if (retryCountdown <= 0) return
    const timer = window.setInterval(() => {
      setRetryCountdown((prev) => (prev <= 1 ? 0 : prev - 1))
    }, 1000)
    return () => window.clearInterval(timer)
  }, [retryCountdown])

  const mutation = useMutation({
    mutationFn: postTransfer,
    onSuccess: (result) => {
      setValidationError(null)
      setAmount('')
      setTransferId(generateIdempotencyKey())
      queryClient.invalidateQueries({ queryKey: ['accounts'] })
      queryClient.invalidateQueries({ queryKey: ['entries'] })
      onSuccessToast(`Transfer ${result.transfer.id.slice(0, 8)}… submitted (${result.transfer.amount} ${currency})`)
    },
    onError: (err) => {
      if (err instanceof ApiError && err.status === 429) {
        const waitSec = err.error.retry_after && err.error.retry_after > 0 ? err.error.retry_after : 5
        setRetryCountdown(waitSec)
      }
    },
  })

  const handleCopyKey = async () => {
    try {
      await navigator.clipboard.writeText(transferId)
      setCopied(true)
      window.setTimeout(() => setCopied(false), 1500)
    } catch {
      // Clipboard API may be unavailable in non-HTTPS contexts.
    }
  }

  const handleSubmit = (e: React.FormEvent) => {
    e.preventDefault()
    if (retryCountdown > 0) return

    const trimmedFrom = fromAccountId.trim()
    const trimmedTo = toAccountId.trim()
    const parsedAmount = Number(amount)

    if (!trimmedFrom || !trimmedTo) {
      setValidationError('Both source and destination account IDs are required.')
      return
    }
    if (trimmedFrom === trimmedTo) {
      setValidationError('Source and destination accounts must be different.')
      return
    }
    if (!Number.isFinite(parsedAmount) || parsedAmount <= 0 || !Number.isInteger(parsedAmount)) {
      setValidationError('Amount must be a strictly positive integer (smallest currency unit).')
      return
    }

    setValidationError(null)
    mutation.mutate({
      from_account_id: trimmedFrom,
      to_account_id: trimmedTo,
      amount: parsedAmount,
      currency: currency.trim().toUpperCase() || 'USD',
      transfer_id: transferId,
    })
  }

  const apiError = mutation.error instanceof ApiError ? mutation.error : null

  return (
    <section className="rounded-xl border border-slate-800 bg-slate-900 p-5 shadow-lg">
      <h2 className="text-base font-semibold text-slate-100 mb-1">New Transfer</h2>
      <p className="text-xs text-slate-400 mb-4">
        Atomic double-entry transfer staged via transactional outbox.
      </p>

      <form onSubmit={handleSubmit} className="space-y-4">
        <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
          <div>
            <label htmlFor="from-account" className="block text-xs font-medium text-slate-300 mb-1">
              From Account ID
            </label>
            <input
              id="from-account"
              list="deh-account-ids"
              value={fromAccountId}
              onChange={(e) => setFromAccountId(e.target.value)}
              placeholder="UUID"
              className="w-full rounded-md border border-slate-700 bg-slate-950 px-3 py-2 text-xs font-mono text-slate-100 placeholder:text-slate-600 focus:border-sky-500 focus:outline-none"
            />
          </div>

          <div>
            <label htmlFor="to-account" className="block text-xs font-medium text-slate-300 mb-1">
              To Account ID
            </label>
            <input
              id="to-account"
              list="deh-account-ids"
              value={toAccountId}
              onChange={(e) => setToAccountId(e.target.value)}
              placeholder="UUID"
              className="w-full rounded-md border border-slate-700 bg-slate-950 px-3 py-2 text-xs font-mono text-slate-100 placeholder:text-slate-600 focus:border-sky-500 focus:outline-none"
            />
          </div>
        </div>

        <datalist id="deh-account-ids">
          {accounts.map((acc) => (
            <option key={acc.id} value={acc.id}>
              {acc.currency} — {acc.balance}
            </option>
          ))}
        </datalist>

        <div className="grid grid-cols-1 gap-3 sm:grid-cols-3">
          <div className="sm:col-span-2">
            <label htmlFor="amount" className="block text-xs font-medium text-slate-300 mb-1">
              Amount (cents / minor units)
            </label>
            <input
              id="amount"
              type="number"
              min={1}
              step={1}
              value={amount}
              onChange={(e) => setAmount(e.target.value)}
              placeholder="1000"
              className="w-full rounded-md border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-slate-100 placeholder:text-slate-600 focus:border-sky-500 focus:outline-none"
            />
          </div>

          <div>
            <label htmlFor="currency" className="block text-xs font-medium text-slate-300 mb-1">
              Currency
            </label>
            <input
              id="currency"
              value={currency}
              onChange={(e) => setCurrency(e.target.value)}
              maxLength={3}
              className="w-full rounded-md border border-slate-700 bg-slate-950 px-3 py-2 text-sm uppercase text-slate-100 focus:border-sky-500 focus:outline-none"
            />
          </div>
        </div>

        <div>
          <label htmlFor="transfer-id" className="block text-xs font-medium text-slate-300 mb-1">
            Transfer ID (Idempotency Key)
          </label>
          <div className="flex gap-2">
            <input
              id="transfer-id"
              readOnly
              value={transferId}
              className="flex-1 rounded-md border border-slate-800 bg-slate-950 px-3 py-1.5 text-xs font-mono text-slate-300"
            />
            <button
              type="button"
              onClick={handleCopyKey}
              className="rounded-md border border-slate-700 bg-slate-800 px-2.5 py-1.5 text-xs text-slate-200 hover:bg-slate-700"
            >
              {copied ? 'Copied' : 'Copy'}
            </button>
            <button
              type="button"
              onClick={() => setTransferId(generateIdempotencyKey())}
              className="rounded-md border border-slate-700 bg-slate-800 px-2.5 py-1.5 text-xs text-slate-200 hover:bg-slate-700"
            >
              Regenerate
            </button>
          </div>
        </div>

        {validationError && (
          <div className="rounded-md border border-amber-500/30 bg-amber-500/10 px-3 py-2 text-xs text-amber-300">
            {validationError}
          </div>
        )}

        {mutation.isError && (
          <div className="rounded-md border border-rose-500/30 bg-rose-500/10 px-3 py-2 text-xs text-rose-300 space-y-0.5">
            <div className="font-medium">
              {apiError ? `Error ${apiError.status} (${apiError.error.code})` : 'Transfer failed'}
            </div>
            <div>
              {apiError
                ? apiError.error.message
                : mutation.error instanceof Error
                  ? mutation.error.message
                  : 'Unexpected error'}
            </div>
            {retryCountdown > 0 && (
              <div className="text-rose-200/80">
                Rate limited — retry available in {retryCountdown}s.
              </div>
            )}
          </div>
        )}

        <button
          type="submit"
          disabled={mutation.isPending || retryCountdown > 0}
          className="w-full rounded-md bg-sky-600 px-4 py-2 text-sm font-medium text-white hover:bg-sky-500 disabled:cursor-not-allowed disabled:opacity-50"
        >
          {retryCountdown > 0
            ? `Retry in ${retryCountdown}s`
            : mutation.isPending
              ? 'Submitting…'
              : 'Submit Transfer'}
        </button>
      </form>
    </section>
  )
}
