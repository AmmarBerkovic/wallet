package outbox_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/AmmarBerkovic/wallet/internal/outbox"
	"github.com/AmmarBerkovic/wallet/internal/testdb"
)

// refuses is a broker that will not take the message, however many times it is
// offered. A poison message and a broken broker look identical from here, which
// is the whole difficulty with an attempt cap.
type refuses struct {
	mu    sync.Mutex
	calls int
}

func (r *refuses) Publish(context.Context, outbox.Message) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	return errors.New("message rejected by the broker")
}

func (r *refuses) Calls() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

func state(t *testing.T, tenantID string) (attempts int, dead bool) {
	t.Helper()
	var failedAt any
	err := testdb.DB.QueryRowContext(context.Background(),
		`SELECT attempts, failed_at FROM outbox WHERE tenant_id = ? ORDER BY id LIMIT 1`,
		tenantID).Scan(&attempts, &failedAt)
	if err != nil {
		t.Fatalf("read outbox state: %v", err)
	}
	return attempts, failedAt != nil
}

func TestAMessageTheBrokerRefusesIsSetAsideAfterTheCap(t *testing.T) {
	tenantID := write(t, 1)
	relay := outbox.Relay{MaxAttempts: 3}
	broker := &refuses{}

	for i := range 3 {
		if _, err := relay.Run(context.Background(), testdb.DB, broker); err == nil {
			t.Fatalf("pass %d: the relay reported success", i)
		}
	}

	if broker.Calls() != 3 {
		t.Fatalf("the broker was offered the message %d times, want 3", broker.Calls())
	}
	attempts, dead := state(t, tenantID)
	if attempts != 3 || !dead {
		t.Fatalf("attempts = %d, set aside = %v; want 3 and true", attempts, dead)
	}

	// And now it is out of the way: another pass has nothing to offer.
	if _, err := relay.Run(context.Background(), testdb.DB, broker); err != nil {
		t.Fatalf("pass after the cap: %v", err)
	}
	if broker.Calls() != 3 {
		t.Fatalf("the broker was offered a message it had already refused %d times", broker.Calls()-3)
	}
}

// The reason a cap exists at all. One message nobody can send must not stop
// every message written after it.
func TestASetAsideMessageStopsBlockingTheOnesBehindIt(t *testing.T) {
	tenantID := write(t, 1) // the one that cannot be sent
	ctx := context.Background()

	err := outbox.Write(ctx, testdb.DB, outbox.Message{
		TenantID: tenantID, Topic: "withdrawal.paid", Key: tenantID + "/1",
		Payload: json.RawMessage(`{"withdrawal_id":"wd_behind_it"}`),
	})
	if err != nil {
		t.Fatalf("write the second message: %v", err)
	}

	relay := outbox.Relay{MaxAttempts: 2}
	for range 2 {
		if _, err := relay.Run(ctx, testdb.DB, &refuses{}); err == nil {
			t.Fatal("the relay reported success")
		}
	}

	// The head of the line is set aside, so the message behind it can go.
	healthy := &outbox.Fake{}
	sent, err := relay.Run(ctx, testdb.DB, healthy)
	if err != nil {
		t.Fatalf("relay: %v", err)
	}
	if sent != 1 || len(healthy.Published()) != 1 {
		t.Fatalf("sent %d and the broker received %d; want 1 and 1", sent, len(healthy.Published()))
	}
	if got := string(healthy.Published()[0].Payload); !strings.Contains(got, "wd_behind_it") {
		t.Fatalf("published %s, want the message that was stuck behind the poison one", got)
	}
}

// A dead-letter queue with no way out of it is a graveyard.
func TestAReplayedMessageIsSentAgain(t *testing.T) {
	tenantID := write(t, 1)
	ctx := context.Background()

	relay := outbox.Relay{MaxAttempts: 1}
	if _, err := relay.Run(ctx, testdb.DB, &refuses{}); err == nil {
		t.Fatal("the relay reported success")
	}

	dead, err := outbox.Failed(ctx, testdb.DB, 10)
	if err != nil {
		t.Fatalf("list dead letters: %v", err)
	}
	if len(dead) != 1 {
		t.Fatalf("dead letters = %d, want 1", len(dead))
	}
	if dead[0].LastError == "" || dead[0].Attempts != 1 {
		t.Fatalf("dead letter = %+v, want the attempt count and the reason it failed", dead[0])
	}
	// The payload survived. Setting a message aside is not throwing it away.
	if dead[0].TenantID != tenantID {
		t.Fatalf("dead letter tenant = %s, want %s", dead[0].TenantID, tenantID)
	}

	moved, err := outbox.Replay(ctx, testdb.DB, dead[0].ID)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if moved != 1 {
		t.Fatalf("replayed %d, want 1", moved)
	}

	healthy := &outbox.Fake{}
	sent, err := relay.Run(ctx, testdb.DB, healthy)
	if err != nil {
		t.Fatalf("relay after replay: %v", err)
	}
	if sent != 1 || len(healthy.Published()) != 1 {
		t.Fatalf("sent %d, broker received %d; want 1 and 1", sent, len(healthy.Published()))
	}

	// Replaying something that is not set aside does nothing, so a replay run
	// twice does not send anything twice.
	again, err := outbox.Replay(ctx, testdb.DB, dead[0].ID)
	if err != nil {
		t.Fatalf("second replay: %v", err)
	}
	if again != 0 {
		t.Fatalf("replayed %d already-published messages, want 0", again)
	}
}
