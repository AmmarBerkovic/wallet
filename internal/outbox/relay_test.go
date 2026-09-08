package outbox_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync"
	"testing"

	"github.com/AmmarBerkovic/wallet/internal/outbox"
	"github.com/AmmarBerkovic/wallet/internal/testdb"
)

func TestMain(m *testing.M) { os.Exit(testdb.Run(m)) }

// clearOutbox parks anything an earlier test left unpublished or set aside. The relay is
// infrastructure and reads across tenants, correctly, so a test that runs one
// has to be the only test with messages waiting.
func clearOutbox(t *testing.T) {
	t.Helper()
	if _, err := testdb.DB.ExecContext(context.Background(),
		`UPDATE outbox SET published_at = NOW(6), failed_at = NULL WHERE published_at IS NULL`); err != nil {
		t.Fatalf("clear outbox: %v", err)
	}
}

func write(t *testing.T, n int) string {
	t.Helper()
	clearOutbox(t)

	tenantID := "tn_" + t.Name()
	for i := range n {
		payload := json.RawMessage(fmt.Sprintf(`{"withdrawal_id":"wd_%d"}`, i))
		err := outbox.Write(context.Background(), testdb.DB, outbox.Message{
			TenantID: tenantID, Topic: "withdrawal.paid", Payload: payload,
		})
		if err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	return tenantID
}

func unpublished(t *testing.T, tenantID string) int {
	t.Helper()
	var n int
	err := testdb.DB.QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM outbox WHERE tenant_id = ? AND published_at IS NULL`,
		tenantID).Scan(&n)
	if err != nil {
		t.Fatalf("count unpublished: %v", err)
	}
	return n
}

// The dual write, gone: the message is written by the transaction that makes
// the change, so a change that does not happen announces nothing.
func TestARolledBackTransactionLeavesNoMessage(t *testing.T) {
	tenantID := write(t, 0)
	ctx := context.Background()

	tx, err := testdb.DB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	err = outbox.Write(ctx, tx, outbox.Message{
		TenantID: tenantID, Topic: "withdrawal.paid",
		Payload: json.RawMessage(`{"withdrawal_id":"wd_1"}`),
	})
	if err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatalf("rollback: %v", err)
	}

	if n := unpublished(t, tenantID); n != 0 {
		t.Fatalf("unpublished = %d, want 0; the message outlived the transaction that wrote it", n)
	}
}

func TestTheRelayPublishesEachMessageAndMarksIt(t *testing.T) {
	tenantID := write(t, 3)
	fake := &outbox.Fake{}

	sent, err := outbox.Relay{}.Run(context.Background(), testdb.DB, fake)
	if err != nil {
		t.Fatalf("relay: %v", err)
	}
	if sent != 3 || len(fake.Published()) != 3 {
		t.Fatalf("sent %d, broker received %d; want 3 and 3", sent, len(fake.Published()))
	}
	if n := unpublished(t, tenantID); n != 0 {
		t.Fatalf("unpublished = %d, want 0", n)
	}

	// A second pass has nothing to do. Published is a mark, not a guess.
	again, err := outbox.Relay{}.Run(context.Background(), testdb.DB, fake)
	if err != nil {
		t.Fatalf("second pass: %v", err)
	}
	if again != 0 || len(fake.Published()) != 3 {
		t.Fatalf("second pass sent %d and the broker has %d; want 0 and 3", again, len(fake.Published()))
	}
}

// The test this slice exists for. The broker has the message and the mark never
// lands, so it goes out again — at-least-once, by construction and not by
// accident.
func TestARelayThatDiesAfterPublishingSendsAgain(t *testing.T) {
	tenantID := write(t, 1)

	dying := &outbox.Fake{DiesAfterPublishing: true}
	if _, err := (outbox.Relay{}).Run(context.Background(), testdb.DB, dying); err == nil {
		t.Fatal("relay reported success after the publisher failed")
	}
	if len(dying.Published()) != 1 {
		t.Fatalf("broker received %d, want 1 — the message did reach it", len(dying.Published()))
	}
	if n := unpublished(t, tenantID); n != 1 {
		t.Fatalf("unpublished = %d, want 1; a message marked published that nobody recorded is a lost message", n)
	}

	healthy := &outbox.Fake{}
	sent, err := outbox.Relay{}.Run(context.Background(), testdb.DB, healthy)
	if err != nil {
		t.Fatalf("restarted relay: %v", err)
	}
	if sent != 1 || len(healthy.Published()) != 1 {
		t.Fatalf("restarted relay sent %d, broker received %d; want 1 and 1", sent, len(healthy.Published()))
	}
	if n := unpublished(t, tenantID); n != 0 {
		t.Fatalf("unpublished = %d, want 0", n)
	}
}

// Two relays, one batch of work. SKIP LOCKED is what makes a second relay
// useful rather than merely blocked; FOR UPDATE is what stops it duplicating.
func TestTwoRelaysDoNotPublishTheSameMessage(t *testing.T) {
	write(t, 6)

	var start sync.WaitGroup
	start.Add(1)
	fakes := []*outbox.Fake{{}, {}}

	var done sync.WaitGroup
	errs := make([]error, len(fakes))
	for i, fake := range fakes {
		done.Add(1)
		go func() {
			defer done.Done()
			start.Wait() // release both relays at the same moment
			_, errs[i] = outbox.Relay{}.Run(context.Background(), testdb.DB, fake)
		}()
	}
	start.Done()
	done.Wait()

	seen := map[uint64]int{}
	for i, err := range errs {
		if err != nil {
			t.Fatalf("relay %d: %v", i, err)
		}
		for _, m := range fakes[i].Published() {
			seen[m.ID]++
		}
	}
	for id, times := range seen {
		if times != 1 {
			t.Fatalf("message %d published %d times by two relays sharing the table", id, times)
		}
	}
	if len(seen) != 6 {
		t.Fatalf("the two relays published %d messages between them, want 6", len(seen))
	}
}
