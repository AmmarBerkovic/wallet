package withdrawal_test

import (
	"context"
	"strings"
	"testing"

	"github.com/AmmarBerkovic/wallet/internal/provider"
	"github.com/AmmarBerkovic/wallet/internal/testdb"
	"github.com/AmmarBerkovic/wallet/internal/withdrawal"
)

// events reads what this tenant announced, in the order it was announced.
func events(t *testing.T, tenantID string) []string {
	t.Helper()
	rows, err := testdb.DB.QueryContext(context.Background(),
		`SELECT topic, payload FROM outbox WHERE tenant_id = ? ORDER BY id`, tenantID)
	if err != nil {
		t.Fatalf("read outbox: %v", err)
	}
	defer rows.Close()

	var got []string
	for rows.Next() {
		var topic, payload string
		if err := rows.Scan(&topic, &payload); err != nil {
			t.Fatalf("scan outbox: %v", err)
		}
		got = append(got, topic+" "+payload)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("read outbox: %v", err)
	}
	return got
}

func TestAPaidWithdrawalAnnouncesItOnce(t *testing.T) {
	tenantID, _, withdrawalID := reserved(t)

	if _, err := withdrawal.Pay(context.Background(), testdb.DB, provider.NewFake(provider.Succeeds)); err != nil {
		t.Fatalf("pay: %v", err)
	}

	got := events(t, tenantID)
	if len(got) != 1 || !strings.HasPrefix(got[0], withdrawal.TopicPaid) {
		t.Fatalf("events = %v, want one %s", got, withdrawal.TopicPaid)
	}
	// The payload names the withdrawal and says nothing else: the consumer
	// re-reads the row, so the message cannot go stale on the way.
	if !strings.Contains(got[0], withdrawalID) {
		t.Fatalf("payload %q does not name the withdrawal %s", got[0], withdrawalID)
	}
	if strings.Contains(got[0], "amount") || strings.Contains(got[0], "status") {
		t.Fatalf("payload %q carries a copy of the row", got[0])
	}
}

func TestARefusedWithdrawalAnnouncesTheFailure(t *testing.T) {
	tenantID, _, _ := reserved(t)

	if _, err := withdrawal.Pay(context.Background(), testdb.DB, provider.NewFake(provider.Refuses)); err != nil {
		t.Fatalf("pay: %v", err)
	}

	got := events(t, tenantID)
	if len(got) != 1 || !strings.HasPrefix(got[0], withdrawal.TopicFailed) {
		t.Fatalf("events = %v, want one %s", got, withdrawal.TopicFailed)
	}
}

// The one that matters more than either of the above: an unknown outcome is not
// a fact, and a system that announces one cannot take it back.
func TestAnUnknownOutcomeAnnouncesNothing(t *testing.T) {
	tenantID, _, _ := reserved(t)

	got, err := withdrawal.Pay(context.Background(), testdb.DB, provider.NewFake(provider.TimesOut))
	if err != nil {
		t.Fatalf("pay: %v", err)
	}
	if got != withdrawal.Unknown {
		t.Fatalf("outcome = %s, want unknown", got)
	}
	if e := events(t, tenantID); len(e) != 0 {
		t.Fatalf("events = %v, want none; nothing is known yet", e)
	}
}

// Recovery resolves the row, so recovery publishes the fact. The event belongs
// to the transition, not to the worker that happened to make it.
func TestARecoveredPaymentAnnouncesItToo(t *testing.T) {
	tenantID, _, _, fake := stranded(t, provider.TakesTheMoneyThenFails)
	if e := events(t, tenantID); len(e) != 0 {
		t.Fatalf("events = %v while the outcome was unknown, want none", e)
	}

	outcome, err := now.Run(context.Background(), testdb.DB, fake)
	if err != nil {
		t.Fatalf("recovery: %v", err)
	}
	if outcome != withdrawal.Paid {
		t.Fatalf("outcome = %s, want paid", outcome)
	}

	got := events(t, tenantID)
	if len(got) != 1 || !strings.HasPrefix(got[0], withdrawal.TopicPaid) {
		t.Fatalf("events = %v, want one %s", got, withdrawal.TopicPaid)
	}
}
