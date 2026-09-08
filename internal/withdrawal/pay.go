package withdrawal

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/AmmarBerkovic/wallet/internal/ledger"
	"github.com/AmmarBerkovic/wallet/internal/outbox"
	"github.com/AmmarBerkovic/wallet/internal/provider"
)

// Outcome is what one turn of the worker did.
type Outcome string

const (
	// Idle: nothing was waiting.
	Idle Outcome = "idle"
	// Paid: the provider confirmed. The hold was the debit, so the money is
	// already out of the balance and there is nothing further to record.
	Paid Outcome = "paid"
	// Failed: a definite refusal. The hold is released by a compensating entry.
	Failed Outcome = "failed"
	// Unknown: we cannot say whether the money moved. The withdrawal stays in
	// submitting, the hold stands, and nothing is retried blind.
	Unknown Outcome = "unknown"
)

// job is one claimed withdrawal.
type job struct {
	tenantID     string
	withdrawalID string
	playerID     uint64
	amount       int64
	providerKey  string
}

// Pay claims one pending withdrawal, asks the provider to move the money, and
// resolves the row. One withdrawal per call: the loop belongs to the worker.
func Pay(ctx context.Context, db *sql.DB, client provider.Client) (Outcome, error) {
	j, claimed, err := claim(ctx, db)
	if err != nil || !claimed {
		return Idle, err
	}

	// The key was written with the row, before this call existed. Every retry
	// of this withdrawal sends this same key, which is what stops a second
	// payment being authorised.
	_, err = client.Pay(ctx, provider.Payment{
		Key:       j.providerKey,
		Reference: j.withdrawalID,
		Amount:    j.amount,
	})

	switch {
	case err == nil:
		if _, err := settled(ctx, db, j); err != nil {
			return Unknown, err
		}
		return Paid, nil

	case errors.Is(err, provider.ErrRefused):
		if err := release(ctx, db, j); err != nil {
			return Unknown, err
		}
		return Failed, nil

	case errors.Is(err, provider.ErrUnknown):
		// Deliberately nothing. The row stays in submitting with its hold, and
		// the money stays where it is until something can establish the truth.
		return Unknown, nil

	default:
		return Unknown, fmt.Errorf("withdrawal: pay %s: %w", j.withdrawalID, err)
	}
}

// claim takes one pending withdrawal for this worker. The conditional update is
// the claim: whoever gets the row back is the only one that may act on it.
func claim(ctx context.Context, db *sql.DB) (job, bool, error) {
	var j job
	err := db.QueryRowContext(ctx, `
		SELECT tenant_id, withdrawal_id, player_id, amount, provider_key
		FROM withdrawals
		WHERE status = 'pending'
		ORDER BY created_at
		LIMIT 1`,
	).Scan(&j.tenantID, &j.withdrawalID, &j.playerID, &j.amount, &j.providerKey)
	if errors.Is(err, sql.ErrNoRows) {
		return j, false, nil
	}
	if err != nil {
		return j, false, fmt.Errorf("withdrawal: find pending: %w", err)
	}

	claimed, err := transitioned(ctx, db, j, "pending", "submitting")
	if err != nil {
		return j, false, err
	}
	// Zero rows means another worker claimed it between the select and the
	// update. Not an error: someone else got there first, so stop.
	return j, claimed, nil
}

// release compensates the hold and fails the withdrawal, in one transaction.
// A release without the status change would free the money and leave the row
// eligible to be paid again.
func release(ctx context.Context, db *sql.DB, j job) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("withdrawal: begin release: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if err := ledger.Record(ctx, tx, ledger.Entry{
		TenantID:  j.tenantID,
		PlayerID:  j.playerID,
		Type:      "withdrawal_release",
		Amount:    j.amount,
		Reference: j.withdrawalID,
	}); err != nil && !errors.Is(err, ledger.ErrDuplicateMovement) {
		// A duplicate means this release already happened: the money is back,
		// so carry on and let the status catch up.
		return err
	}

	moved, err := transitioned(ctx, tx, j, "submitting", "failed")
	if err != nil {
		return err
	}
	if moved {
		if err := publish(ctx, tx, j, TopicFailed); err != nil {
			return err
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("withdrawal: commit release %s: %w", j.withdrawalID, err)
	}
	return nil
}

func transitioned(ctx context.Context, db execer, j job, from, to string) (bool, error) {
	result, err := db.ExecContext(ctx, `
		UPDATE withdrawals SET status = ?
		WHERE tenant_id = ? AND withdrawal_id = ? AND status = ?`,
		to, j.tenantID, j.withdrawalID, from)
	if err != nil {
		return false, fmt.Errorf("withdrawal: %s -> %s for %s: %w", from, to, j.withdrawalID, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("withdrawal: rows affected for %s: %w", j.withdrawalID, err)
	}
	return rows == 1, nil
}

// execer is *sql.DB or *sql.Tx, for the same reason the ledger takes one.
type execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// Topics carry facts, in the past tense. A consumer cannot refuse something
// that has already happened, which is the difference between publishing an
// event and issuing a command.
const (
	TopicPaid   = "withdrawal.paid"
	TopicFailed = "withdrawal.failed"
)

// settled marks the withdrawal paid and publishes the fact in one transaction,
// and reports whether this call was the one that did it. Nothing reaches the
// ledger: the hold was the debit.
//
// From submitting, which is the worker and recovery, or from needs_review,
// which is reconciliation finding out from the provider file what a person was
// about to have to decide.
func settled(ctx context.Context, db *sql.DB, j job) (bool, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("withdrawal: begin settle: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	result, err := tx.ExecContext(ctx, `
		UPDATE withdrawals SET status = ?
		WHERE tenant_id = ? AND withdrawal_id = ? AND status IN (?, ?)`,
		"paid", j.tenantID, j.withdrawalID, "submitting", "needs_review")
	if err != nil {
		return false, fmt.Errorf("withdrawal: settle %s: %w", j.withdrawalID, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("withdrawal: rows affected for %s: %w", j.withdrawalID, err)
	}
	if rows != 1 {
		// Someone else resolved this row, so the event is theirs to publish.
		// Making the transition is what earns the right to announce it, and it
		// can only be made once.
		return false, nil
	}

	if err := publish(ctx, tx, j, TopicPaid); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("withdrawal: commit settle %s: %w", j.withdrawalID, err)
	}
	return true, nil
}

// publish writes the event into the outbox, inside the transaction that made
// the change. Outside it, this is the dual write.
func publish(ctx context.Context, tx *sql.Tx, j job, topic string) error {
	// An id, not a copy of the row. A message carrying the amount and status
	// can be delivered after both have changed, and is then accurate about a
	// moment that has passed. The consumer re-reads.
	payload, err := json.Marshal(struct {
		WithdrawalID string `json:"withdrawal_id"`
	}{j.withdrawalID})
	if err != nil {
		return fmt.Errorf("withdrawal: payload for %s: %w", j.withdrawalID, err)
	}

	return outbox.Write(ctx, tx, outbox.Message{
		TenantID: j.tenantID,
		Topic:    topic,
		// One player's events stay in order relative to each other, and nothing
		// else needs to. Keying by tenant alone would put a large operator on one
		// partition; keying by withdrawal would order nothing worth ordering.
		Key:     fmt.Sprintf("%s/%d", j.tenantID, j.playerID),
		Payload: payload,
	})
}
