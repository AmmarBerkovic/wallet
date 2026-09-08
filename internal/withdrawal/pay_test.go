package withdrawal_test

import (
	"context"
	"sync"
	"testing"

	"github.com/AmmarBerkovic/wallet/internal/provider"
	"github.com/AmmarBerkovic/wallet/internal/testdb"
	"github.com/AmmarBerkovic/wallet/internal/withdrawal"
)

// clearQueue parks anything earlier tests left in flight. The worker and the
// recovery both work across tenants — correctly, they are infrastructure and not
// requests — so a test that runs either has to be the only one with work waiting.
func clearQueue(t *testing.T) {
	t.Helper()
	if _, err := testdb.DB.ExecContext(context.Background(),
		`UPDATE withdrawals SET status = 'needs_review'
		 WHERE status IN ('pending', 'submitting')`); err != nil {
		t.Fatalf("clear queue: %v", err)
	}
}

// reserved seeds a funded player and holds 2,500 of it, leaving one pending
// withdrawal for the worker to find.
func reserved(t *testing.T) (tenantID string, playerID uint64, withdrawalID string) {
	t.Helper()
	clearQueue(t)
	tenantID, playerID = player(t, 10_000)

	r, err := withdrawal.Reserve(context.Background(), testdb.DB, withdrawal.Request{
		TenantID: tenantID, PlayerID: playerID, Amount: 2_500, IdempotencyKey: "key_1",
	})
	if err != nil {
		t.Fatalf("reserve: %v", err)
	}
	return tenantID, playerID, r.WithdrawalID
}

func status(t *testing.T, tenantID, withdrawalID string) string {
	t.Helper()
	var s string
	err := testdb.DB.QueryRowContext(context.Background(),
		`SELECT status FROM withdrawals WHERE tenant_id = ? AND withdrawal_id = ?`,
		tenantID, withdrawalID).Scan(&s)
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	return s
}

func TestAConfirmedPaymentIsMarkedPaidAndMovesNoFurtherMoney(t *testing.T) {
	tenantID, playerID, withdrawalID := reserved(t)
	fake := provider.NewFake(provider.Succeeds)

	got, err := withdrawal.Pay(context.Background(), testdb.DB, fake)
	if err != nil {
		t.Fatalf("pay: %v", err)
	}

	if got != withdrawal.Paid {
		t.Fatalf("outcome = %s, want paid", got)
	}
	if s := status(t, tenantID, withdrawalID); s != "paid" {
		t.Fatalf("status = %s, want paid", s)
	}
	// The hold was the debit. Settling records no further movement.
	if b := balance(t, tenantID, playerID); b != 7_500 {
		t.Fatalf("balance = %d, want 7500", b)
	}
	if fake.Moved() != 1 {
		t.Fatalf("provider moved %d payments, want 1", fake.Moved())
	}
}

func TestARefusalReleasesTheHold(t *testing.T) {
	tenantID, playerID, withdrawalID := reserved(t)
	fake := provider.NewFake(provider.Refuses)

	got, err := withdrawal.Pay(context.Background(), testdb.DB, fake)
	if err != nil {
		t.Fatalf("pay: %v", err)
	}

	if got != withdrawal.Failed {
		t.Fatalf("outcome = %s, want failed", got)
	}
	if s := status(t, tenantID, withdrawalID); s != "failed" {
		t.Fatalf("status = %s, want failed", s)
	}
	// A definite no is the only outcome that may give the money back.
	if b := balance(t, tenantID, playerID); b != 10_000 {
		t.Fatalf("balance = %d, want the hold released to 10000", b)
	}
	if fake.Moved() != 0 {
		t.Fatalf("provider moved %d payments, want 0", fake.Moved())
	}
}

// The invariant the whole design exists for.
func TestATimeoutKeepsTheHoldAndStaysSubmitting(t *testing.T) {
	tenantID, playerID, withdrawalID := reserved(t)
	fake := provider.NewFake(provider.TimesOut)

	got, err := withdrawal.Pay(context.Background(), testdb.DB, fake)
	if err != nil {
		t.Fatalf("pay: %v", err)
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

// The provider moved the money and then failed to say so. Indistinguishable
// from the timeout above, which is exactly why both must be handled the same.
func TestAProviderThatPaysThenFailsIsNotRetriedAndKeepsTheHold(t *testing.T) {
	tenantID, playerID, withdrawalID := reserved(t)
	fake := provider.NewFake(provider.TakesTheMoneyThenFails)
	ctx := context.Background()

	if _, err := withdrawal.Pay(ctx, testdb.DB, fake); err != nil {
		t.Fatalf("pay: %v", err)
	}
	// A second turn of the worker must not pick it up again: it is no longer
	// pending, and nothing may act on it until the outcome is established.
	got, err := withdrawal.Pay(ctx, testdb.DB, fake)
	if err != nil {
		t.Fatalf("second pay: %v", err)
	}

	if got != withdrawal.Idle {
		t.Fatalf("outcome = %s, want idle", got)
	}
	if s := status(t, tenantID, withdrawalID); s != "submitting" {
		t.Fatalf("status = %s, want submitting", s)
	}
	if b := balance(t, tenantID, playerID); b != 7_500 {
		t.Fatalf("balance = %d, want the hold retained at 7500", b)
	}
	if fake.Moved() != 1 {
		t.Fatalf("provider moved %d payments, want exactly 1", fake.Moved())
	}
}

// Two workers, one withdrawal: the conditional update decides who owns it.
func TestTwoWorkersPayItOnce(t *testing.T) {
	tenantID, playerID, withdrawalID := reserved(t)
	fake := provider.NewFake(provider.Succeeds)

	var start sync.WaitGroup
	start.Add(1)
	outcomes := make([]withdrawal.Outcome, 2)

	var done sync.WaitGroup
	for i := range outcomes {
		done.Add(1)
		go func() {
			defer done.Done()
			start.Wait()
			o, err := withdrawal.Pay(context.Background(), testdb.DB, fake)
			if err != nil {
				t.Errorf("pay: %v", err)
			}
			outcomes[i] = o
		}()
	}
	start.Done()
	done.Wait()

	var paid, idle int
	for _, o := range outcomes {
		switch o {
		case withdrawal.Paid:
			paid++
		case withdrawal.Idle:
			idle++
		default:
			t.Fatalf("unexpected outcome %s", o)
		}
	}
	if paid != 1 || idle != 1 {
		t.Fatalf("paid %d, idle %d; want one of each", paid, idle)
	}
	if fake.Moved() != 1 {
		t.Fatalf("provider moved %d payments, want 1", fake.Moved())
	}
	if s := status(t, tenantID, withdrawalID); s != "paid" {
		t.Fatalf("status = %s, want paid", s)
	}
	if b := balance(t, tenantID, playerID); b != 7_500 {
		t.Fatalf("balance = %d, want 7500", b)
	}
}

func TestNothingPendingIsIdle(t *testing.T) {
	clearQueue(t)

	got, err := withdrawal.Pay(context.Background(), testdb.DB, provider.NewFake(provider.Succeeds))
	if err != nil {
		t.Fatalf("pay: %v", err)
	}
	if got != withdrawal.Idle {
		t.Fatalf("outcome = %s, want idle", got)
	}
}
