// Package withdrawal owns the withdrawal row and the transitions it may make.
// This slice covers only the first one: reserving the money.
package withdrawal

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/go-sql-driver/mysql"
	"github.com/google/uuid"

	"github.com/AmmarBerkovic/wallet/internal/ledger"
)

const mysqlDuplicateEntry = 1062

var (
	ErrPlayerNotFound    = errors.New("withdrawal: player not found")
	ErrInsufficientFunds = errors.New("withdrawal: insufficient funds")
	// ErrKeyConflict is one idempotency key used for two different requests.
	// That is a client bug, not a retry, and answering it with the original
	// withdrawal would confirm terms the client did not ask for.
	ErrKeyConflict = errors.New("withdrawal: idempotency key reused with different terms")
)

// Request is one intent to withdraw. TenantID comes from the caller's
// credentials; nothing here is read from a request body by this package.
type Request struct {
	TenantID       string
	PlayerID       uint64
	Amount         int64
	IdempotencyKey string
}

// Reservation is the answer. Replayed marks a request that had already been
// accepted — the same answer, not a second withdrawal.
type Reservation struct {
	WithdrawalID string
	Status       string
	Replayed     bool
}

// Reserve holds the money in one local transaction and returns. It calls
// nobody: the provider is slow, the player is waiting, and the money is
// protected before anyone external is contacted.
func Reserve(ctx context.Context, db *sql.DB, req Request) (Reservation, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return Reservation{}, fmt.Errorf("withdrawal: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }() // no-op once Commit has run

	// Serialise this player's money. Everything below reads state that only
	// this transaction may act on, which is what makes check-then-act safe.
	var locked uint64
	err = tx.QueryRowContext(ctx, `
		SELECT player_id FROM players
		WHERE tenant_id = ? AND player_id = ?
		FOR UPDATE`,
		req.TenantID, req.PlayerID,
	).Scan(&locked)
	if errors.Is(err, sql.ErrNoRows) {
		return Reservation{}, ErrPlayerNotFound
	}
	if err != nil {
		return Reservation{}, fmt.Errorf("withdrawal: lock player %s/%d: %w", req.TenantID, req.PlayerID, err)
	}

	// The double tap: a client retry of a request already accepted. The answer
	// exists, so return it rather than reserving the money a second time.
	if existing, err := find(ctx, tx, req); err == nil {
		if existing.amount != req.Amount {
			return Reservation{}, ErrKeyConflict
		}
		return Reservation{WithdrawalID: existing.id, Status: existing.status, Replayed: true}, nil
	} else if !errors.Is(err, sql.ErrNoRows) {
		return Reservation{}, err
	}

	balance, err := ledger.Balance(ctx, tx, req.TenantID, req.PlayerID)
	if err != nil {
		return Reservation{}, err
	}
	if balance < req.Amount {
		return Reservation{}, ErrInsufficientFunds
	}

	withdrawalID := "wd_" + uuid.NewString()

	// Written now, before any call is made, and reused by every retry. A key
	// minted at call time authorises a second payment.
	providerKey := "pk_" + uuid.NewString()

	_, err = tx.ExecContext(ctx, `
		INSERT INTO withdrawals
			(tenant_id, withdrawal_id, player_id, amount, idempotency_key, provider_key)
		VALUES (?, ?, ?, ?, ?, ?)`,
		req.TenantID, withdrawalID, req.PlayerID, req.Amount, req.IdempotencyKey, providerKey)
	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) && mysqlErr.Number == mysqlDuplicateEntry {
		// The player lock covers the ordinary race. This is the same key sent
		// for two different players in the same tenant, where the two requests
		// hold different locks and the constraint is the only thing left.
		return Reservation{}, ErrKeyConflict
	}
	if err != nil {
		return Reservation{}, fmt.Errorf("withdrawal: insert %s: %w", withdrawalID, err)
	}

	// The hold and the withdrawal are one act. A hold committed without the row
	// that resolves it is money frozen with nothing to point at.
	if err := ledger.Record(ctx, tx, ledger.Entry{
		TenantID:  req.TenantID,
		PlayerID:  req.PlayerID,
		Type:      "withdrawal_hold",
		Amount:    -req.Amount,
		Reference: withdrawalID,
	}); err != nil {
		return Reservation{}, err
	}

	if err := tx.Commit(); err != nil {
		return Reservation{}, fmt.Errorf("withdrawal: commit %s: %w", withdrawalID, err)
	}
	return Reservation{WithdrawalID: withdrawalID, Status: "pending"}, nil
}

type existing struct {
	id     string
	amount int64
	status string
}

// find looks the client's key up inside the transaction that holds the lock.
func find(ctx context.Context, tx *sql.Tx, req Request) (existing, error) {
	var e existing
	err := tx.QueryRowContext(ctx, `
		SELECT withdrawal_id, amount, status FROM withdrawals
		WHERE tenant_id = ? AND idempotency_key = ?`,
		req.TenantID, req.IdempotencyKey,
	).Scan(&e.id, &e.amount, &e.status)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return e, fmt.Errorf("withdrawal: lookup key: %w", err)
	}
	return e, err
}
