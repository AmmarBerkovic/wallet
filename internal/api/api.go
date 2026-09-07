// Package api is the synchronous half: accept a withdrawal, hold the money,
// return. It decodes, delegates, and maps errors to status codes. No business
// rule lives here.
package api

import (
	"database/sql"
	"encoding/json"
	"errors"
	"log"
	"net/http"

	"github.com/AmmarBerkovic/wallet/internal/withdrawal"
)

type reserveRequest struct {
	PlayerID       uint64 `json:"player_id"`
	Amount         int64  `json:"amount"` // minor units
	IdempotencyKey string `json:"idempotency_key"`
}

type reserveResponse struct {
	WithdrawalID string `json:"withdrawal_id"`
	Status       string `json:"status"`
}

// Handler wires the routes. net/http matches on method since Go 1.22, so there
// is no router dependency to justify.
func Handler(db *sql.DB) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /withdrawals", postWithdrawal(db))
	return mux
}

func postWithdrawal(db *sql.DB) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		// Tenant comes from the caller's credentials. Standing in for a verified
		// token here, but the point is that it is never read from the body: a
		// client that can name its own tenant can spend another operator's money.
		tenantID := r.Header.Get("X-Tenant-ID")
		if tenantID == "" {
			fail(w, http.StatusUnauthorized, "missing tenant credentials")
			return
		}

		var body reserveRequest
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			fail(w, http.StatusBadRequest, "malformed request body")
			return
		}
		if body.PlayerID == 0 || body.Amount <= 0 || body.IdempotencyKey == "" {
			fail(w, http.StatusBadRequest, "player_id, a positive amount and idempotency_key are required")
			return
		}

		reservation, err := withdrawal.Reserve(r.Context(), db, withdrawal.Request{
			TenantID:       tenantID,
			PlayerID:       body.PlayerID,
			Amount:         body.Amount,
			IdempotencyKey: body.IdempotencyKey,
		})
		switch {
		case errors.Is(err, withdrawal.ErrInsufficientFunds):
			fail(w, http.StatusUnprocessableEntity, "insufficient funds")
			return
		case errors.Is(err, withdrawal.ErrKeyConflict):
			fail(w, http.StatusConflict, "idempotency key reused with different terms")
			return
		case errors.Is(err, withdrawal.ErrPlayerNotFound):
			fail(w, http.StatusNotFound, "unknown player")
			return
		case err != nil:
			// The detail goes to the log, not to the caller.
			log.Printf("api: reserve: %v", err)
			fail(w, http.StatusInternalServerError, "could not accept the withdrawal")
			return
		}

		// 202, not 201: the money is held, and nothing has been paid yet. A
		// replay gets the same 202 and the same id — it is the same withdrawal.
		respond(w, http.StatusAccepted, reserveResponse{
			WithdrawalID: reservation.WithdrawalID,
			Status:       reservation.Status,
		})
	}
}

func respond(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		log.Printf("api: write response: %v", err)
	}
}

func fail(w http.ResponseWriter, status int, message string) {
	respond(w, status, map[string]string{"error": message})
}
