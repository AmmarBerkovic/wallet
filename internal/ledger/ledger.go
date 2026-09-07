// Package ledger is the money. Entries are immutable and append-only: a balance
// is derived by summing them and is never stored in a column.
package ledger

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/go-sql-driver/mysql"
)

// mysqlDuplicateEntry is ER_DUP_ENTRY: the unique key refused the row.
const mysqlDuplicateEntry = 1062

// ErrDuplicateMovement means this movement has already been recorded — same
// tenant, same reference, same type. It is not a failure. It is the idempotency
// guarantee working, and the caller's cue that the money already moved.
var ErrDuplicateMovement = errors.New("ledger: movement already recorded")

// Entry is one movement of money. Amount is signed integer minor units: a hold
// is negative, the release that compensates it positive.
type Entry struct {
	TenantID  string
	PlayerID  uint64
	Type      string
	Amount    int64
	Reference string // the event that moved the money
}

// Execer and Querier are both satisfied by *sql.DB and by *sql.Tx. The ledger
// never opens a transaction of its own: checking a balance and writing the hold
// it justifies have to be one atomic act, so the transaction belongs to the
// caller and the ledger works inside it.
type Execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

type Querier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// Record appends one entry. A movement already recorded returns
// ErrDuplicateMovement; the decision is the database's, not this function's.
func Record(ctx context.Context, db Execer, e Entry) error {
	_, err := db.ExecContext(ctx, `
		INSERT INTO ledger_entries (tenant_id, player_id, entry_type, amount, reference)
		VALUES (?, ?, ?, ?, ?)`,
		e.TenantID, e.PlayerID, e.Type, e.Amount, e.Reference)

	var mysqlErr *mysql.MySQLError
	if errors.As(err, &mysqlErr) && mysqlErr.Number == mysqlDuplicateEntry {
		return fmt.Errorf("ledger: %s/%s: %w", e.Reference, e.Type, ErrDuplicateMovement)
	}
	if err != nil {
		return fmt.Errorf("ledger: record %s/%s: %w", e.Reference, e.Type, err)
	}
	return nil
}

// Balance derives one player's balance inside one tenant. COALESCE because a
// player with no entries sums to NULL, and that player has zero, not an error.
func Balance(ctx context.Context, db Querier, tenantID string, playerID uint64) (int64, error) {
	var balance int64
	err := db.QueryRowContext(ctx, `
		SELECT COALESCE(SUM(amount), 0)
		FROM ledger_entries
		WHERE tenant_id = ? AND player_id = ?`,
		tenantID, playerID,
	).Scan(&balance)
	if err != nil {
		return 0, fmt.Errorf("ledger: balance for %s/%d: %w", tenantID, playerID, err)
	}
	return balance, nil
}
