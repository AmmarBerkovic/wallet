package api_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/AmmarBerkovic/wallet/internal/api"
	"github.com/AmmarBerkovic/wallet/internal/ledger"
	"github.com/AmmarBerkovic/wallet/internal/testdb"
)

func TestMain(m *testing.M) { os.Exit(testdb.Run(m)) }

func player(t *testing.T, funds int64) (tenantID string, playerID uint64) {
	t.Helper()
	ctx := context.Background()
	tenantID, playerID = fmt.Sprintf("tn_%s", t.Name()), 1

	if _, err := testdb.DB.ExecContext(ctx,
		`INSERT INTO players (tenant_id, player_id) VALUES (?, ?)`, tenantID, playerID); err != nil {
		t.Fatalf("seed player: %v", err)
	}
	err := ledger.Record(ctx, testdb.DB, ledger.Entry{
		TenantID: tenantID, PlayerID: playerID,
		Type: "deposit", Amount: funds, Reference: "dep_1",
	})
	if err != nil {
		t.Fatalf("seed funds: %v", err)
	}
	return tenantID, playerID
}

// post sends one withdrawal request and returns the recorded response.
func post(t *testing.T, tenantID, body string) *httptest.ResponseRecorder {
	t.Helper()
	r := httptest.NewRequest(http.MethodPost, "/withdrawals", strings.NewReader(body))
	if tenantID != "" {
		r.Header.Set("X-Tenant-ID", tenantID)
	}
	w := httptest.NewRecorder()
	api.Handler(testdb.DB).ServeHTTP(w, r)
	return w
}

func decode(t *testing.T, w *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	var body map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode %q: %v", w.Body.String(), err)
	}
	return body
}

func TestAcceptedWithdrawalReturns202AndHoldsTheMoney(t *testing.T) {
	tenantID, playerID := player(t, 10_000)

	w := post(t, tenantID, fmt.Sprintf(`{"player_id":%d,"amount":2500,"idempotency_key":"key_1"}`, playerID))

	if w.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want 202; body %s", w.Code, w.Body.String())
	}
	body := decode(t, w)
	if body["status"] != "pending" || body["withdrawal_id"] == "" {
		t.Fatalf("body = %v, want a pending withdrawal with an id", body)
	}

	got, err := ledger.Balance(context.Background(), testdb.DB, tenantID, playerID)
	if err != nil {
		t.Fatalf("balance: %v", err)
	}
	if got != 7_500 {
		t.Fatalf("balance = %d, want 7500", got)
	}
}

// The client never saw the first 202 and sends it again.
func TestARetriedRequestGetsTheSameWithdrawal(t *testing.T) {
	tenantID, playerID := player(t, 10_000)
	body := fmt.Sprintf(`{"player_id":%d,"amount":2500,"idempotency_key":"key_1"}`, playerID)

	first := post(t, tenantID, body)
	second := post(t, tenantID, body)

	if first.Code != http.StatusAccepted || second.Code != http.StatusAccepted {
		t.Fatalf("statuses = %d and %d, want 202 twice", first.Code, second.Code)
	}
	if got, want := decode(t, second)["withdrawal_id"], decode(t, first)["withdrawal_id"]; got != want {
		t.Fatalf("withdrawal_id = %v, want the first one %v", got, want)
	}

	got, err := ledger.Balance(context.Background(), testdb.DB, tenantID, playerID)
	if err != nil {
		t.Fatalf("balance: %v", err)
	}
	if got != 7_500 {
		t.Fatalf("balance = %d after a retried request, want 7500", got)
	}
}

func TestInsufficientFundsReturns422(t *testing.T) {
	tenantID, playerID := player(t, 1_000)

	w := post(t, tenantID, fmt.Sprintf(`{"player_id":%d,"amount":2500,"idempotency_key":"key_1"}`, playerID))

	if w.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want 422; body %s", w.Code, w.Body.String())
	}
}

func TestARequestWithoutCredentialsIsRefused(t *testing.T) {
	w := post(t, "", `{"player_id":1,"amount":2500,"idempotency_key":"key_1"}`)

	if w.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", w.Code)
	}
}
