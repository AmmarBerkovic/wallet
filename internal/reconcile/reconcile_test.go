package reconcile_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/AmmarBerkovic/wallet/internal/ledger"
	"github.com/AmmarBerkovic/wallet/internal/provider"
	"github.com/AmmarBerkovic/wallet/internal/reconcile"
	"github.com/AmmarBerkovic/wallet/internal/testdb"
	"github.com/AmmarBerkovic/wallet/internal/withdrawal"
)

func TestMain(m *testing.M) { os.Exit(testdb.Run(m)) }

// park neutralises everything an earlier test left behind. Reconciliation reads
// across tenants — it has to, the file does — so a test has to be the only one
// with anything to reconcile. needs_review is the parking state because a row
// in it that the file does not mention produces no finding.
func park(t *testing.T) {
	t.Helper()
	if _, err := testdb.DB.ExecContext(context.Background(),
		`UPDATE withdrawals SET status = 'needs_review' WHERE status <> 'needs_review'`); err != nil {
		t.Fatalf("park: %v", err)
	}
}

// after is a cutoff late enough to include everything this test wrote.
func after() time.Time { return time.Now().Add(time.Minute) }

// withdrawalIn drives one withdrawal to whatever state the given provider
// produces, and hands back the row as reconciliation will see it.
func withdrawalIn(t *testing.T, b provider.Behaviour) withdrawal.Record {
	t.Helper()
	ctx := context.Background()
	tenantID, playerID := "tn_"+t.Name(), uint64(1)

	if _, err := testdb.DB.ExecContext(ctx,
		`INSERT INTO players (tenant_id, player_id) VALUES (?, ?)`, tenantID, playerID); err != nil {
		t.Fatalf("seed player: %v", err)
	}
	err := ledger.Record(ctx, testdb.DB, ledger.Entry{
		TenantID: tenantID, PlayerID: playerID,
		Type: "deposit", Amount: 10_000, Reference: "dep_1",
	})
	if err != nil {
		t.Fatalf("seed funds: %v", err)
	}
	if _, err := withdrawal.Reserve(ctx, testdb.DB, withdrawal.Request{
		TenantID: tenantID, PlayerID: playerID, Amount: 2_500, IdempotencyKey: "key_1",
	}); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	if _, err := withdrawal.Pay(ctx, testdb.DB, provider.NewFake(b)); err != nil {
		t.Fatalf("pay: %v", err)
	}

	var key string
	if err := testdb.DB.QueryRowContext(ctx,
		`SELECT provider_key FROM withdrawals WHERE tenant_id = ?`, tenantID).Scan(&key); err != nil {
		t.Fatalf("read provider key: %v", err)
	}
	r, found, err := withdrawal.ByProviderKey(ctx, testdb.DB, key)
	if err != nil || !found {
		t.Fatalf("read back the withdrawal: %v (found %v)", err, found)
	}
	return r
}

func status(t *testing.T, r withdrawal.Record) string {
	t.Helper()
	got, found, err := withdrawal.ByProviderKey(context.Background(), testdb.DB, r.ProviderKey)
	if err != nil || !found {
		t.Fatalf("read status: %v (found %v)", err, found)
	}
	return got.Status
}

// The file is the answer recovery was asking the provider for, arriving a day
// late. This is the one finding the job is allowed to act on by itself.
func TestAPaymentTheFileConfirmsIsMarkedPaid(t *testing.T) {
	park(t)
	r := withdrawalIn(t, provider.TimesOut)
	if got := status(t, r); got != "submitting" {
		t.Fatalf("status = %s, want submitting before reconciliation", got)
	}

	report, err := reconcile.Run(context.Background(), testdb.DB,
		[]reconcile.Settlement{{ProviderKey: r.ProviderKey, Amount: r.Amount}}, after())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	if report.Resolved != 1 || len(report.Findings) != 0 {
		t.Fatalf("report = %+v, want one resolved and no findings", report)
	}
	if got := status(t, r); got != "paid" {
		t.Fatalf("status = %s, want paid", got)
	}
}

// The worst finding in the system, and the one that must never be fixed
// automatically: the player has their money back and the provider paid anyway.
func TestAReleasedHoldThatTheProviderPaidIsRaisedNotFixed(t *testing.T) {
	park(t)
	r := withdrawalIn(t, provider.Refuses)
	if got := status(t, r); got != "failed" {
		t.Fatalf("status = %s, want failed before reconciliation", got)
	}

	report, err := reconcile.Run(context.Background(), testdb.DB,
		[]reconcile.Settlement{{ProviderKey: r.ProviderKey, Amount: r.Amount}}, after())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	if len(report.Findings) != 1 || report.Findings[0].Kind != reconcile.MoneyGone {
		t.Fatalf("findings = %v, want one %q", report.Findings, reconcile.MoneyGone)
	}
	if report.Resolved != 0 {
		t.Fatalf("resolved %d; this is not a repair a machine may make", report.Resolved)
	}
	// Untouched. A correcting entry moves real money and is a person's call.
	if got := status(t, r); got != "failed" {
		t.Fatalf("status = %s, want failed; reconciliation rewrote an account", got)
	}
	balance, err := ledger.Balance(context.Background(), testdb.DB, r.TenantID, r.PlayerID)
	if err != nil {
		t.Fatalf("balance: %v", err)
	}
	if balance != 10_000 {
		t.Fatalf("balance = %d, want the released 10000 left exactly as it was", balance)
	}
}

// We told the player it was paid. The provider has no record of it.
func TestAPaidWithdrawalMissingFromTheFileIsRaised(t *testing.T) {
	park(t)
	r := withdrawalIn(t, provider.Succeeds)

	report, err := reconcile.Run(context.Background(), testdb.DB, nil, after())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	if len(report.Findings) != 1 || report.Findings[0].Kind != reconcile.NotSettled {
		t.Fatalf("findings = %v, want one %q", report.Findings, reconcile.NotSettled)
	}
	if report.Findings[0].WithdrawalID != r.WithdrawalID {
		t.Fatalf("finding names %s, want %s", report.Findings[0].WithdrawalID, r.WithdrawalID)
	}
}

// Money moved under one of our keys, against no row we hold. Nothing else in
// the system could ever notice this.
func TestAPaymentUnderAKeyWeDoNotKnowIsRaised(t *testing.T) {
	park(t)

	report, err := reconcile.Run(context.Background(), testdb.DB,
		[]reconcile.Settlement{{ProviderKey: "pk_no_such_withdrawal", Amount: 2_500}}, after())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	if len(report.Findings) != 1 || report.Findings[0].Kind != reconcile.Unknown {
		t.Fatalf("findings = %v, want one %q", report.Findings, reconcile.Unknown)
	}
}

func TestAnAmountThatDisagreesIsRaisedAndNotSettled(t *testing.T) {
	park(t)
	r := withdrawalIn(t, provider.TimesOut)

	report, err := reconcile.Run(context.Background(), testdb.DB,
		[]reconcile.Settlement{{ProviderKey: r.ProviderKey, Amount: 9_999}}, after())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	if len(report.Findings) != 1 || report.Findings[0].Kind != reconcile.AmountMismatch {
		t.Fatalf("findings = %v, want one %q", report.Findings, reconcile.AmountMismatch)
	}
	if got := status(t, r); got != "submitting" {
		t.Fatalf("status = %s, want submitting; an amount we did not ask for is not a confirmation", got)
	}
}

// The cutoff is the provider's, not ours. A withdrawal made after they closed
// the day is not missing from their file.
func TestAWithdrawalMadeAfterTheCutoffIsNotJudged(t *testing.T) {
	park(t)
	withdrawalIn(t, provider.Succeeds)

	report, err := reconcile.Run(context.Background(), testdb.DB, nil,
		time.Now().Add(-time.Hour))
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	if len(report.Findings) != 0 {
		t.Fatalf("findings = %v, want none; the file could not have contained it", report.Findings)
	}
}
