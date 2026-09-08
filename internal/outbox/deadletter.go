package outbox

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

// DeadLetter is a message the relay gave up on. It is still in the table, and
// still the only copy of that fact: setting it aside stops it blocking the
// messages behind it, and nothing else.
type DeadLetter struct {
	Message
	Attempts  int
	LastError string
	FailedAt  time.Time
}

// attempted records one failed publish against the row and sets it aside once
// the attempts run out. The cap is applied in the statement so that the count
// and the decision cannot be read apart by two relays at once.
func attempted(ctx context.Context, db *sql.DB, id uint64, cause error, max int) error {
	reason := cause.Error()
	if len(reason) > 255 {
		reason = reason[:255]
	}

	// failed_at is assigned first on purpose. MySQL evaluates a SET list left
	// to right and later expressions see the values already assigned, so with
	// attempts incremented first this would read attempts + 2 and set the row
	// aside one attempt early.
	_, err := db.ExecContext(ctx, `
		UPDATE outbox
		   SET failed_at  = IF(attempts + 1 >= ?, NOW(6), NULL),
		       attempts   = attempts + 1,
		       last_error = ?
		 WHERE id = ?`,
		max, reason, id)
	if err != nil {
		return fmt.Errorf("outbox: record attempt on %d: %w", id, err)
	}
	return nil
}

// Failed lists what a person has to decide about, newest failure first.
func Failed(ctx context.Context, db *sql.DB, limit int) ([]DeadLetter, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT id, tenant_id, topic, message_key, payload, attempts, last_error, failed_at
		FROM outbox
		WHERE failed_at IS NOT NULL
		ORDER BY failed_at DESC
		LIMIT ?`, limit)
	if err != nil {
		return nil, fmt.Errorf("outbox: read dead letters: %w", err)
	}
	defer rows.Close()

	var dead []DeadLetter
	for rows.Next() {
		var d DeadLetter
		var payload []byte
		if err := rows.Scan(&d.ID, &d.TenantID, &d.Topic, &d.Key, &payload,
			&d.Attempts, &d.LastError, &d.FailedAt); err != nil {
			return nil, fmt.Errorf("outbox: scan dead letter: %w", err)
		}
		d.Payload = payload
		dead = append(dead, d)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("outbox: read dead letters: %w", err)
	}
	return dead, nil
}

// Replay puts messages back in the queue and reports how many moved. The
// counter resets, because the reason they failed is presumed to be the thing
// that was just fixed — replaying into a broker that is still broken costs
// another round of attempts and nothing else.
func Replay(ctx context.Context, db *sql.DB, ids ...uint64) (int, error) {
	if len(ids) == 0 {
		return 0, nil
	}

	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")

	result, err := db.ExecContext(ctx, `
		UPDATE outbox SET failed_at = NULL, attempts = 0, last_error = ''
		 WHERE failed_at IS NOT NULL AND id IN (`+placeholders+`)`, args...)
	if err != nil {
		return 0, fmt.Errorf("outbox: replay: %w", err)
	}
	moved, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("outbox: replay rows affected: %w", err)
	}
	return int(moved), nil
}
