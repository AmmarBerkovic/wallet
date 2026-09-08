package withdrawal

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// Record is one withdrawal as anything outside this package may see it. The
// table stays private: reconciliation compares a provider's file against these
// rows, and it does that by asking rather than by writing its own SQL.
type Record struct {
	TenantID     string
	WithdrawalID string
	PlayerID     uint64
	Amount       int64
	Status       string
	ProviderKey  string
}

const recordColumns = `tenant_id, withdrawal_id, player_id, amount, status, provider_key`

func scanRecord(scan func(...any) error) (Record, error) {
	var r Record
	err := scan(&r.TenantID, &r.WithdrawalID, &r.PlayerID, &r.Amount, &r.Status, &r.ProviderKey)
	return r, err
}

// ByProviderKey finds the withdrawal a provider's line refers to. The key is
// ours, minted in the reserve, which is what makes their file joinable to our
// rows at all.
func ByProviderKey(ctx context.Context, db *sql.DB, providerKey string) (Record, bool, error) {
	row := db.QueryRowContext(ctx,
		`SELECT `+recordColumns+` FROM withdrawals WHERE provider_key = ?`, providerKey)

	r, err := scanRecord(row.Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return Record{}, false, nil
	}
	if err != nil {
		return Record{}, false, fmt.Errorf("withdrawal: by provider key %s: %w", providerKey, err)
	}
	return r, true, nil
}

// Submitted lists withdrawals reserved before a cutoff that have reached any
// state the provider could have an opinion about. The cutoff is the file's, not
// ours: a withdrawal made after the file was cut is not missing from it.
func Submitted(ctx context.Context, db *sql.DB, before time.Time) ([]Record, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT `+recordColumns+` FROM withdrawals
		WHERE created_at < ? AND status <> 'pending'
		ORDER BY created_at`, before)
	if err != nil {
		return nil, fmt.Errorf("withdrawal: submitted before %s: %w", before, err)
	}
	defer rows.Close()

	var found []Record
	for rows.Next() {
		r, err := scanRecord(rows.Scan)
		if err != nil {
			return nil, fmt.Errorf("withdrawal: scan record: %w", err)
		}
		found = append(found, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("withdrawal: submitted before %s: %w", before, err)
	}
	return found, nil
}

// Settle marks a withdrawal paid and publishes the fact, and reports whether
// this call is the one that did it. Recovery and reconciliation both end here:
// there is one place that decides a withdrawal is paid, so there is one place
// that can announce it.
func Settle(ctx context.Context, db *sql.DB, r Record) (bool, error) {
	j := job{
		tenantID:     r.TenantID,
		withdrawalID: r.WithdrawalID,
		playerID:     r.PlayerID,
		amount:       r.Amount,
		providerKey:  r.ProviderKey,
	}
	return settled(ctx, db, j)
}
