package withdrawal

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/AmmarBerkovic/wallet/internal/provider"
)

// NeedsReview: the provider cannot say what happened and enough time has passed
// that waiting longer is not an answer either. A person decides, from a
// reconciliation file. The hold stays on until they do.
const NeedsReview Outcome = "needs_review"

// Recovery resolves withdrawals stranded in submitting — by a timeout, or by a
// worker that died between the provider call and the row update.
type Recovery struct {
	// Stale is how long a row must sit in submitting before we ask about it.
	// Below this, a live worker may still be waiting on its own call.
	Stale time.Duration
	// Escalate is how long before an unanswerable outcome becomes a person's
	// problem rather than a machine's.
	Escalate time.Duration
}

// Run takes one stranded withdrawal and asks the provider what happened to it.
// The question is the whole slice: unknown is not resolved by deciding, it is
// resolved by finding out.
func (r Recovery) Run(ctx context.Context, db *sql.DB, client provider.Client) (Outcome, error) {
	j, found, err := stranded(ctx, db, r.Stale)
	if err != nil || !found {
		return Idle, err
	}

	// The key written in the reserve, sent on the original call, and used again
	// here. It is what makes this question answerable at all.
	_, err = client.Query(ctx, j.providerKey)

	switch {
	case err == nil:
		// It moved. The hold was the debit, so there is nothing to record.
		if err := transition(ctx, db, j, "submitting", "paid"); err != nil {
			return Unknown, err
		}
		return Paid, nil

	case errors.Is(err, provider.ErrNoPayment):
		// A definite negative, and the only one besides a refusal that may give
		// the money back.
		if err := release(ctx, db, j); err != nil {
			return Unknown, err
		}
		return Failed, nil

	case errors.Is(err, provider.ErrUnknown):
		// Still no answer. Ask again next pass, unless it has been unanswerable
		// long enough to be a person's problem.
		escalated, err := r.escalated(ctx, db, j)
		if err != nil {
			return Unknown, err
		}
		if escalated {
			return NeedsReview, nil
		}
		return Unknown, nil

	default:
		return Unknown, fmt.Errorf("withdrawal: query %s: %w", j.withdrawalID, err)
	}
}

// stranded finds one withdrawal that has been submitting for longer than the
// grace period. No claim is taken: every resolution below is a conditional
// update, so two recoveries racing produce one winner and one no-op.
func stranded(ctx context.Context, db *sql.DB, olderThan time.Duration) (job, bool, error) {
	var j job
	err := db.QueryRowContext(ctx, `
		SELECT tenant_id, withdrawal_id, player_id, amount, provider_key
		FROM withdrawals
		WHERE status = 'submitting' AND updated_at < NOW(6) - INTERVAL ? SECOND
		ORDER BY updated_at
		LIMIT 1`,
		int(olderThan.Seconds()),
	).Scan(&j.tenantID, &j.withdrawalID, &j.playerID, &j.amount, &j.providerKey)
	if errors.Is(err, sql.ErrNoRows) {
		return j, false, nil
	}
	if err != nil {
		return j, false, fmt.Errorf("withdrawal: find stranded: %w", err)
	}
	return j, true, nil
}

// escalated hands one withdrawal to a person, but only once it has been
// unanswerable for long enough. The age check is in the UPDATE so that the
// decision and the write cannot disagree.
func (r Recovery) escalated(ctx context.Context, db *sql.DB, j job) (bool, error) {
	result, err := db.ExecContext(ctx, `
		UPDATE withdrawals SET status = 'needs_review'
		WHERE tenant_id = ? AND withdrawal_id = ? AND status = 'submitting'
		  AND updated_at < NOW(6) - INTERVAL ? SECOND`,
		j.tenantID, j.withdrawalID, int(r.Escalate.Seconds()))
	if err != nil {
		return false, fmt.Errorf("withdrawal: escalate %s: %w", j.withdrawalID, err)
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("withdrawal: rows affected for %s: %w", j.withdrawalID, err)
	}
	return rows == 1, nil
}
