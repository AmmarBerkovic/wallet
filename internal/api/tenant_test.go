package api_test

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/AmmarBerkovic/wallet/internal/ledger"
	"github.com/AmmarBerkovic/wallet/internal/testdb"
)

// seed inserts one player under an explicit tenant. The helper above gives each
// test a tenant of its own; this slice needs two tenants that collide on
// purpose, so the tenant becomes an argument.
func seed(t *testing.T, tenantID string, playerID uint64, funds int64) {
	t.Helper()
	ctx := context.Background()

	if _, err := testdb.DB.ExecContext(ctx,
		`INSERT INTO players (tenant_id, player_id) VALUES (?, ?)`, tenantID, playerID); err != nil {
		t.Fatalf("seed player %s/%d: %v", tenantID, playerID, err)
	}
	if funds == 0 {
		return
	}
	// Both tenants deposit under the reference dep_1. That the second one is
	// accepted at all is uq_ledger_movement being scoped per tenant.
	err := ledger.Record(ctx, testdb.DB, ledger.Entry{
		TenantID: tenantID, PlayerID: playerID,
		Type: "deposit", Amount: funds, Reference: "dep_1",
	})
	if err != nil {
		t.Fatalf("seed funds %s/%d: %v", tenantID, playerID, err)
	}
}

// tenants gives two operators the same player id, funded independently.
func tenants(t *testing.T, fundsA, fundsB int64) (a, b string, playerID uint64) {
	t.Helper()
	a, b, playerID = "tn_"+t.Name()+"_a", "tn_"+t.Name()+"_b", 1
	seed(t, a, playerID, fundsA)
	seed(t, b, playerID, fundsB)
	return a, b, playerID
}

func balance(t *testing.T, tenantID string, playerID uint64) int64 {
	t.Helper()
	got, err := ledger.Balance(context.Background(), testdb.DB, tenantID, playerID)
	if err != nil {
		t.Fatalf("balance %s/%d: %v", tenantID, playerID, err)
	}
	return got
}

// The slice in one test: two operators, the same player id, the same client
// key, byte-identical requests. Only the credential differs, and nothing
// crosses. Two operators' clients mint their own keys and know nothing of each
// other, so a collision here is the normal case, not the unlucky one.
func TestTwoTenantsMayHoldTheSameKeyForTheSamePlayer(t *testing.T) {
	a, b, playerID := tenants(t, 10_000, 10_000)
	body := fmt.Sprintf(`{"player_id":%d,"amount":2500,"idempotency_key":"key_1"}`, playerID)

	first, second := post(t, a, body), post(t, b, body)

	if first.Code != http.StatusAccepted || second.Code != http.StatusAccepted {
		t.Fatalf("statuses = %d and %d, want 202 twice; bodies %s / %s",
			first.Code, second.Code, first.Body.String(), second.Body.String())
	}
	idA, idB := decode(t, first)["withdrawal_id"], decode(t, second)["withdrawal_id"]
	if idA == idB {
		t.Fatalf("tenant b was handed %v, the withdrawal already reserved for tenant a", idB)
	}
	if got := balance(t, a, playerID); got != 7_500 {
		t.Fatalf("tenant a balance = %d, want 7500", got)
	}
	if got := balance(t, b, playerID); got != 7_500 {
		t.Fatalf("tenant b balance = %d, want 7500", got)
	}
}

// A balance belongs to a player inside a tenant, not to a player id.
func TestOneTenantsMoneyIsNotSpendableByAnother(t *testing.T) {
	a, b, playerID := tenants(t, 10_000, 0)

	w := post(t, b, fmt.Sprintf(`{"player_id":%d,"amount":2500,"idempotency_key":"key_1"}`, playerID))

	if w.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want 422; tenant b's player has no money of its own", w.Code)
	}
	if got := balance(t, a, playerID); got != 10_000 {
		t.Fatalf("tenant a balance = %d, want 10000 untouched", got)
	}
}

// The tenant is a credential, not a field. This is the request an attacker
// sends, and the decoder has nowhere to put it.
func TestTheTenantInTheBodyIsIgnored(t *testing.T) {
	a, b, playerID := tenants(t, 10_000, 0)

	w := post(t, b, fmt.Sprintf(
		`{"tenant_id":%q,"player_id":%d,"amount":2500,"idempotency_key":"key_1"}`, a, playerID))

	if w.Code != http.StatusUnprocessableEntity {
		t.Fatalf("status = %d, want 422; the body named tenant a but the credential is b", w.Code)
	}
	if got := balance(t, a, playerID); got != 10_000 {
		t.Fatalf("tenant a balance = %d, want 10000 untouched", got)
	}
}
