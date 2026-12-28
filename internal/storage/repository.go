package storage

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Repository provides a centralized data access interface for financial ledger and outbox operations on top of the PostgreSQL connection pool.
type Repository struct {
	pool *pgxpool.Pool
}

// NewRepository constructs a Repository backed by the provided pgxpool.Pool.
func NewRepository(pool *pgxpool.Pool) *Repository {
	return &Repository{
		pool: pool,
	}
}

// Transfer initiates an atomic, double-entry financial transfer with deterministic locking and outbox event staging within a single transaction.
func (r *Repository) Transfer(ctx context.Context, params TransferParams) (*TransferResult, error) {
	return TransferTx(ctx, r.pool, params)
}

// Pool returns the underlying database connection pool.
func (r *Repository) Pool() *pgxpool.Pool {
	return r.pool
}

// Muah: AccountSummary represents the read-model projection for GET /api/v1/accounts.
type AccountSummary struct {
	ID        uuid.UUID `json:"id"`
	Currency  string    `json:"currency"`
	Balance   int64     `json:"balance"`
	CreatedAt string    `json:"created_at"`
}

// Muah: LedgerEntryView represents the read-model projection for GET /api/v1/accounts/{id}/entries.
type LedgerEntryView struct {
	ID         uuid.UUID  `json:"id"`
	AccountID  uuid.UUID  `json:"account_id"`
	TransferID *uuid.UUID `json:"transfer_id"`
	Txn        int64      `json:"txn"`
	CreatedAt  string     `json:"created_at"`
}

// Muah: ListAccounts returns all accounts ordered by creation time.
func (r *Repository) ListAccounts(ctx context.Context) ([]AccountSummary, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT id, currency, balance, created_at
		FROM accounts
		ORDER BY created_at ASC
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	accounts := make([]AccountSummary, 0)
	for rows.Next() {
		var a AccountSummary
		var createdAt time.Time
		if err := rows.Scan(&a.ID, &a.Currency, &a.Balance, &createdAt); err != nil {
			return nil, err
		}
		a.CreatedAt = createdAt.UTC().Format(time.RFC3339)
		accounts = append(accounts, a)
	}
	return accounts, rows.Err()
}

// Muah: ListAccountEntries returns ledger entries for an account ordered newest-first.
// Returns ErrAccountNotFound if the account does not exist.
func (r *Repository) ListAccountEntries(ctx context.Context, accountID uuid.UUID) ([]LedgerEntryView, error) {
	var exists bool
	if err := r.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM accounts WHERE id = $1)`, accountID).Scan(&exists); err != nil {
		return nil, err
	}
	if !exists {
		return nil, ErrAccountNotFound
	}

	rows, err := r.pool.Query(ctx, `
		SELECT id, account_id, transfer_id, amount, created_at
		FROM entries
		WHERE account_id = $1
		ORDER BY created_at DESC
	`, accountID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	entries := make([]LedgerEntryView, 0)
	for rows.Next() {
		var e LedgerEntryView
		var createdAt time.Time
		if err := rows.Scan(&e.ID, &e.AccountID, &e.TransferID, &e.Txn, &createdAt); err != nil {
			return nil, err
		}
		e.CreatedAt = createdAt.UTC().Format(time.RFC3339)
		entries = append(entries, e)
	}
	return entries, rows.Err()
}

