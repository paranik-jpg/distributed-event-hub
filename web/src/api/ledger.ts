// Muah: Ledger and transfer API types and fetchers (Milestone 2)
import { apiFetch } from './client'

export interface Account {
  id: string
  currency: string
  balance: number
  created_at: string
}

export interface LedgerEntry {
  id: string
  account_id: string
  transfer_id: string | null
  txn: number
  created_at: string
}

export interface TransferInput {
  from_account_id: string
  to_account_id: string
  amount: number
  currency: string
  transfer_id?: string
}

export interface TransferResult {
  transfer: {
    id: string
    from_account_id: string
    to_account_id: string
    amount: number
    created_at: string
  }
  from_account: Account & { owner?: string; updated_at?: string }
  to_account: Account & { owner?: string; updated_at?: string }
  from_entry: {
    id: string
    account_id: string
    transfer_id: string
    amount: number
    created_at: string
  }
  to_entry: {
    id: string
    account_id: string
    transfer_id: string
    amount: number
    created_at: string
  }
}

export function fetchAccounts(): Promise<Account[]> {
  return apiFetch<Account[]>('/api/v1/accounts')
}

export function fetchAccountEntries(accountId: string): Promise<LedgerEntry[]> {
  return apiFetch<LedgerEntry[]>(`/api/v1/accounts/${encodeURIComponent(accountId)}/entries`)
}

export function postTransfer(input: TransferInput): Promise<TransferResult> {
  return apiFetch<TransferResult>('/api/v1/transfers', {
    method: 'POST',
    body: JSON.stringify(input),
  })
}
