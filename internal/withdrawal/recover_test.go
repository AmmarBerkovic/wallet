package withdrawal_test

import (
	"context"
	"testing"
	"time"

	"github.com/AmmarBerkovic/wallet/internal/provider"
	"github.com/AmmarBerkovic/wallet/internal/testdb"
	"github.com/AmmarBerkovic/wallet/internal/withdrawal"
)

// stranded leaves one withdrawal in submitting, the way a timeout or a dead
// worker does, and returns the fake that produced it.
func stranded(t *testing.T, b provider.Behaviour) (tenantID string, playerID uint64, withdrawalID string, fake *provider.Fake) {
	t.Helper()
	tenantID, playerID, withdrawalID = reserved(t)
	fake = provider.NewFake(b)

	if _, err := withdrawal.Pay(context.Background(), testdb.DB, fake); err != nil {
		t.Fatalf("pay: %v", err)
	}
	if s := status(t, tenantID, withdrawalID); s != "submitting" {
		t.Fatalf("status = %s, want submitting before recovery", s)
	}
	return tenantID, playerID, withdrawalID, fake
}

// now recovers immediately; nothing here waits on a clock.
var now = withdrawal.Recovery{Stale: 0, Escalate: 0}

// The test this slice exists for. The provider took the money and could not say
// so; recovery asks, and the withdrawal ends where it always should have.
func TestAPaymentTheProviderMadeIsRecoveredAsPaid(t *testing.T) {
	tenantID, playerID, withdrawalID, fake := stranded(t, provider.TakesTheMoneyThenFails)

	got, err := now.Run(context.Background(), testdb.DB, fake)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}

	if got != withdrawal.Paid {
		t.Fatalf("outcome = %s, want paid", got)
	}
	if s := status(t, tenantID, withdrawalID); s != "paid" {
		t.Fatalf("status = %s, want paid", s)
	}
	if b := balance(t, tenantID, playerID); b != 7_500 {
		t.Fatalf("balance = %d, want 7500", b)
	}
	// The money moved once, and asking about it did not move it again.
	if fake.Moved() != 1 {
		t.Fatalf("provider moved %d payments, want exactly 1", fake.Moved())
	}
}

func TestAPaymentThatNeverHappenedIsRecoveredAsFailed(t *testing.T) {
	tenantID, playerID, withdrawalID, fake := stranded(t, provider.TimesOut)

	got, err := now.Run(context.Background(), testdb.DB, fake)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}

	if got != withdrawal.Failed {
		t.Fatalf("outcome = %s, want failed", got)
	}
	if s := status(t, tenantID, withdrawalID); s != "failed" {
		t.Fatalf("status = %s, want failed", s)
	}
	// Only now, with the provider stating it has no record, does the money go back.
	if b := balance(t, tenantID, playerID); b != 10_000 {
		t.Fatalf("balance = %d, want the hold released to 10000", b)
	}
	if fake.Moved() != 0 {
		t.Fatalf("provider moved %d payments, want 0", fake.Moved())
	}
}

func TestAProviderThatCannotAnswerChangesNothing(t *testing.T) {
	tenantID, playerID, withdrawalID, fake := stranded(t, provider.TakesTheMoneyThenFails)
	fake.LookupUnavailable = true

	// Escalate far in the future: not yet a person's problem.
	patient := withdrawal.Recovery{Stale: 0, Escalate: time.Hour}
	got, err := patient.Run(context.Background(), testdb.DB, fake)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}

	if got != withdrawal.Unknown {
		t.Fatalf("outcome = %s, want unknown", got)
	}
	if s := status(t, tenantID, withdrawalID); s != "submitting" {
		t.Fatalf("status = %s, want submitting", s)
	}
	if b := balance(t, tenantID, playerID); b != 7_500 {
		t.Fatalf("balance = %d, want the hold retained at 7500", b)
	}
}

func TestAnUnanswerableWithdrawalEventuallyGoesToAHuman(t *testing.T) {
	tenantID, playerID, withdrawalID, fake := stranded(t, provider.TakesTheMoneyThenFails)
	fake.LookupUnavailable = true

	got, err := now.Run(context.Background(), testdb.DB, fake)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}

	if got != withdrawal.NeedsReview {
		t.Fatalf("outcome = %s, want needs_review", got)
	}
	if s := status(t, tenantID, withdrawalID); s != "needs_review" {
		t.Fatalf("status = %s, want needs_review", s)
	}
	// Escalating is not resolving: the hold stays until a person decides.
	if b := balance(t, tenantID, playerID); b != 7_500 {
		t.Fatalf("balance = %d, want the hold retained at 7500", b)
	}
}

// A worker may still be waiting on its own provider call. Recovery is not
// allowed to answer for it.
func TestAFreshSubmittingWithdrawalIsLeftAlone(t *testing.T) {
	tenantID, playerID, withdrawalID, fake := stranded(t, provider.TakesTheMoneyThenFails)

	patient := withdrawal.Recovery{Stale: time.Minute, Escalate: time.Hour}
	got, err := patient.Run(context.Background(), testdb.DB, fake)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}

	if got != withdrawal.Idle {
		t.Fatalf("outcome = %s, want idle", got)
	}
	if s := status(t, tenantID, withdrawalID); s != "submitting" {
		t.Fatalf("status = %s, want submitting", s)
	}
	if fake.Queries() != 0 {
		t.Fatalf("provider queried %d times, want 0", fake.Queries())
	}
	if b := balance(t, tenantID, playerID); b != 7_500 {
		t.Fatalf("balance = %d, want 7500", b)
	}
}
