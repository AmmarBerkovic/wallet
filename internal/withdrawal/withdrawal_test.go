package withdrawal_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"

	"github.com/AmmarBerkovic/wallet/internal/ledger"
	"github.com/AmmarBerkovic/wallet/internal/testdb"
	"github.com/AmmarBerkovic/wallet/internal/withdrawal"
)

func TestMain(m *testing.M) { os.Exit(testdb.Run(m)) }

// player seeds one funded player in a tenant of its own.
func player(t *testing.T, funds int64) (tenantID string, playerID uint64) {
	t.Helper()
	ctx := context.Background()
	tenantID, playerID = fmt.Sprintf("tn_%s", t.Name()), 1

	if _, err := testdb.DB.ExecContext(ctx,
		`INSERT INTO players (tenant_id, player_id) VALUES (?, ?)`, tenantID, playerID); err != nil {
		t.Fatalf("seed player: %v", err)
	}
	if funds != 0 {
		err := ledger.Record(ctx, testdb.DB, ledger.Entry{
			TenantID: tenantID, PlayerID: playerID,
			Type: "deposit", Amount: funds, Reference: "dep_1",
		})
		if err != nil {
			t.Fatalf("seed funds: %v", err)
		}
	}
	return tenantID, playerID
}

func balance(t *testing.T, tenantID string, playerID uint64) int64 {
	t.Helper()
	got, err := ledger.Balance(context.Background(), testdb.DB, tenantID, playerID)
	if err != nil {
		t.Fatalf("balance: %v", err)
	}
	return got
}

func holds(t *testing.T, tenantID string) int {
	t.Helper()
	var n int
	err := testdb.DB.QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM ledger_entries WHERE tenant_id = ? AND entry_type = 'withdrawal_hold'`,
		tenantID).Scan(&n)
	if err != nil {
		t.Fatalf("count holds: %v", err)
	}
	return n
}

func TestReserveHoldsTheMoneyAndReturnsPending(t *testing.T) {
	tenantID, playerID := player(t, 10_000)

	got, err := withdrawal.Reserve(context.Background(), testdb.DB, withdrawal.Request{
		TenantID: tenantID, PlayerID: playerID, Amount: 2_500, IdempotencyKey: "key_1",
	})
	if err != nil {
		t.Fatalf("reserve: %v", err)
	}
	if got.Status != "pending" || got.WithdrawalID == "" || got.Replayed {
		t.Fatalf("reservation = %+v, want a pending withdrawal with an id", got)
	}
	if b := balance(t, tenantID, playerID); b != 7_500 {
		t.Fatalf("balance = %d, want 7500", b)
	}
}

// The test this slice exists for. Both requests read the same balance unless
// one of them is made to wait; delete the FOR UPDATE and this test fails.
func TestConcurrentRequestsReserveOnlyOnce(t *testing.T) {
	tenantID, playerID := player(t, 10_000)

	// Each request alone is affordable; the two together are not.
	const amount = 7_500

	var start sync.WaitGroup
	start.Add(1)
	results := make([]error, 2)

	var done sync.WaitGroup
	for i := range results {
		done.Add(1)
		go func() {
			defer done.Done()
			start.Wait() // release both goroutines at the same moment
			_, results[i] = withdrawal.Reserve(context.Background(), testdb.DB, withdrawal.Request{
				TenantID: tenantID, PlayerID: playerID, Amount: amount,
				IdempotencyKey: fmt.Sprintf("key_%d", i),
			})
		}()
	}
	start.Done()
	done.Wait()

	var accepted, refused int
	for _, err := range results {
		switch {
		case err == nil:
			accepted++
		case errors.Is(err, withdrawal.ErrInsufficientFunds):
			refused++
		default:
			t.Fatalf("unexpected error: %v", err)
		}
	}
	if accepted != 1 || refused != 1 {
		t.Fatalf("accepted %d, refused %d; want exactly one of each", accepted, refused)
	}
	if n := holds(t, tenantID); n != 1 {
		t.Fatalf("holds = %d, want 1", n)
	}
	if b := balance(t, tenantID, playerID); b != 2_500 {
		t.Fatalf("balance = %d, want 2500", b)
	}
}

func TestTheSameKeyTwiceReturnsTheFirstWithdrawal(t *testing.T) {
	tenantID, playerID := player(t, 10_000)
	req := withdrawal.Request{
		TenantID: tenantID, PlayerID: playerID, Amount: 2_500, IdempotencyKey: "key_1",
	}

	first, err := withdrawal.Reserve(context.Background(), testdb.DB, req)
	if err != nil {
		t.Fatalf("first: %v", err)
	}
	second, err := withdrawal.Reserve(context.Background(), testdb.DB, req)
	if err != nil {
		t.Fatalf("second: %v", err)
	}

	if second.WithdrawalID != first.WithdrawalID {
		t.Fatalf("second = %s, want the first withdrawal %s", second.WithdrawalID, first.WithdrawalID)
	}
	if !second.Replayed {
		t.Fatal("second reservation not marked as a replay")
	}
	if n := holds(t, tenantID); n != 1 {
		t.Fatalf("holds = %d, want 1", n)
	}
	if b := balance(t, tenantID, playerID); b != 7_500 {
		t.Fatalf("balance = %d, want 7500", b)
	}
}

func TestTheSameKeyForDifferentTermsIsRefused(t *testing.T) {
	tenantID, playerID := player(t, 10_000)
	req := withdrawal.Request{
		TenantID: tenantID, PlayerID: playerID, Amount: 2_500, IdempotencyKey: "key_1",
	}
	if _, err := withdrawal.Reserve(context.Background(), testdb.DB, req); err != nil {
		t.Fatalf("first: %v", err)
	}

	req.Amount = 5_000
	_, err := withdrawal.Reserve(context.Background(), testdb.DB, req)
	if !errors.Is(err, withdrawal.ErrKeyConflict) {
		t.Fatalf("err = %v, want ErrKeyConflict", err)
	}
	if b := balance(t, tenantID, playerID); b != 7_500 {
		t.Fatalf("balance = %d, want 7500", b)
	}
}

func TestAWithdrawalBeyondTheBalanceIsRefused(t *testing.T) {
	tenantID, playerID := player(t, 1_000)

	_, err := withdrawal.Reserve(context.Background(), testdb.DB, withdrawal.Request{
		TenantID: tenantID, PlayerID: playerID, Amount: 2_500, IdempotencyKey: "key_1",
	})
	if !errors.Is(err, withdrawal.ErrInsufficientFunds) {
		t.Fatalf("err = %v, want ErrInsufficientFunds", err)
	}
	if n := holds(t, tenantID); n != 0 {
		t.Fatalf("holds = %d, want 0", n)
	}
}

func TestAnUnknownPlayerIsRefused(t *testing.T) {
	_, err := withdrawal.Reserve(context.Background(), testdb.DB, withdrawal.Request{
		TenantID: "tn_" + t.Name(), PlayerID: 99, Amount: 2_500, IdempotencyKey: "key_1",
	})
	if !errors.Is(err, withdrawal.ErrPlayerNotFound) {
		t.Fatalf("err = %v, want ErrPlayerNotFound", err)
	}
}
