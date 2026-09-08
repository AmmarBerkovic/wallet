// Package reconcile compares the provider's settlement file against our rows.
//
// It is the only mechanism in the system that does not start from something the
// system did. The reserve reacts to a request, the worker to a pending row,
// recovery to a row stuck in submitting — each of them can only find money it
// already knows about. A file listing what the provider actually moved is the
// only thing that can find money nobody here has a record of.
package reconcile

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/AmmarBerkovic/wallet/internal/withdrawal"
)

// Settlement is one line of the provider's file: a payment they say they made,
// under the key we gave them.
type Settlement struct {
	ProviderKey string
	Amount      int64
}

// Kinds of disagreement. Every one of them is a person's problem, except the
// first, which the file has already answered.
const (
	// Confirmed: they moved it, we never found out. Resolved automatically —
	// the file is exactly the evidence recovery was asking the provider for.
	Confirmed = "confirmed by the file"
	// MoneyGone: we released the hold and gave the player their balance back,
	// and the money left anyway. The worst finding in the system.
	MoneyGone = "released, but the provider paid it"
	// NotSettled: we told the player and the operator it was paid, and it is
	// not in the file.
	NotSettled = "we call it paid, the file does not list it"
	// AmountMismatch: the money moved, but not the amount we asked for.
	AmountMismatch = "the amount does not match"
	// Unknown: money moved under one of our keys, against no row we hold.
	Unknown = "paid under a key we have no withdrawal for"
)

// Finding is one line a person has to look at. Nothing here is ever fixed
// automatically: every one of these moves real money, and a system that
// silently corrects its own accounts is a system nobody can audit.
type Finding struct {
	Kind         string
	TenantID     string
	WithdrawalID string
	ProviderKey  string
	Detail       string
}

func (f Finding) String() string {
	return fmt.Sprintf("%s: %s %s (%s)", f.Kind, f.TenantID, f.WithdrawalID, f.Detail)
}

// Report is one run. Resolved counts what the file answered; Findings is what
// it could not.
type Report struct {
	Checked  int
	Resolved int
	Findings []Finding
}

// Run compares the file against every withdrawal submitted before the file was
// cut. The cutoff is theirs, not ours: a withdrawal reserved after they closed
// the day is not missing from their file, it is simply not in it yet.
func Run(ctx context.Context, db *sql.DB, statement []Settlement, cutoff time.Time) (Report, error) {
	var report Report

	ours, err := withdrawal.Submitted(ctx, db, cutoff)
	if err != nil {
		return report, err
	}

	// Which of ours the file accounts for, so what is left over can be judged.
	settled := make(map[string]bool, len(statement))

	for _, line := range statement {
		report.Checked++
		settled[line.ProviderKey] = true

		r, found, err := withdrawal.ByProviderKey(ctx, db, line.ProviderKey)
		if err != nil {
			return report, err
		}
		if !found {
			report.Findings = append(report.Findings, Finding{
				Kind: Unknown, ProviderKey: line.ProviderKey,
				Detail: fmt.Sprintf("%d moved", line.Amount),
			})
			continue
		}
		if r.Amount != line.Amount {
			report.Findings = append(report.Findings, finding(AmountMismatch, r,
				fmt.Sprintf("we asked for %d, the file says %d", r.Amount, line.Amount)))
			continue
		}

		switch r.Status {
		case "paid":
			// Agreement. The overwhelmingly common case, and the reason a
			// reconciliation job is mostly a counter.

		case "submitting", "needs_review":
			// The answer recovery could not get. Marking it paid publishes the
			// fact, because it is the same transition made from a different
			// direction.
			done, err := withdrawal.Settle(ctx, db, r)
			if err != nil {
				return report, err
			}
			if done {
				report.Resolved++
			}

		case "failed":
			// We released the hold. The player's balance went back up and the
			// money left the account anyway, so the two sides are now out by
			// the amount of this withdrawal. A correcting entry is a decision,
			// not a repair, so it is raised and not made.
			report.Findings = append(report.Findings, finding(MoneyGone, r,
				fmt.Sprintf("hold of %d released, provider paid it", r.Amount)))

		default:
			report.Findings = append(report.Findings, finding(
				"unexpected status "+r.Status, r, "not reconcilable"))
		}
	}

	// Everything we believe was paid, that the file does not mention.
	for _, r := range ours {
		if r.Status == "paid" && !settled[r.ProviderKey] {
			report.Findings = append(report.Findings, finding(NotSettled, r,
				fmt.Sprintf("%d, marked paid before the cutoff", r.Amount)))
		}
	}

	return report, nil
}

func finding(kind string, r withdrawal.Record, detail string) Finding {
	return Finding{
		Kind: kind, TenantID: r.TenantID, WithdrawalID: r.WithdrawalID,
		ProviderKey: r.ProviderKey, Detail: detail,
	}
}
