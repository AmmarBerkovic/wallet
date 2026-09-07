package ledger_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"testing"

	_ "github.com/go-sql-driver/mysql"
	"github.com/testcontainers/testcontainers-go"
	tcmysql "github.com/testcontainers/testcontainers-go/modules/mysql"

	"github.com/AmmarBerkovic/wallet/internal/ledger"
)

// One container for the whole package, not one per test. A fresh MySQL per test
// is about twenty seconds of nothing each time; this pays for it once.
var db *sql.DB

func TestMain(m *testing.M) {
	os.Exit(run(m)) // os.Exit skips defers, so the container teardown lives in run.
}

func run(m *testing.M) int {
	ctx := context.Background()

	// The schema under test is the migration itself, not a copy of it.
	container, err := tcmysql.Run(ctx, "mysql:8",
		tcmysql.WithDatabase("wallet"),
		tcmysql.WithUsername("wallet"),
		tcmysql.WithPassword("wallet"),
		tcmysql.WithScripts(filepath.Join("..", "..", "migrations", "001_init.sql")),
	)
	if err != nil {
		log.Printf("start mysql: %v", err)
		return 1
	}
	defer func() {
		if err := testcontainers.TerminateContainer(container); err != nil {
			log.Printf("terminate mysql: %v", err)
		}
	}()

	dsn, err := container.ConnectionString(ctx)
	if err != nil {
		log.Printf("connection string: %v", err)
		return 1
	}
	db, err = sql.Open("mysql", dsn)
	if err != nil {
		log.Printf("open: %v", err)
		return 1
	}
	defer db.Close()

	if err := db.PingContext(ctx); err != nil {
		log.Printf("ping: %v", err)
		return 1
	}
	return m.Run()
}

// player gives each test its own tenant, so tests cannot see each other's money.
func player(t *testing.T) (tenantID string, playerID uint64) {
	t.Helper()
	tenantID = fmt.Sprintf("tn_%s", t.Name())
	playerID = 1
	if _, err := db.ExecContext(context.Background(),
		`INSERT INTO players (tenant_id, player_id) VALUES (?, ?)`,
		tenantID, playerID); err != nil {
		t.Fatalf("seed player: %v", err)
	}
	return tenantID, playerID
}

func balance(t *testing.T, tenantID string, playerID uint64) int64 {
	t.Helper()
	got, err := ledger.Balance(context.Background(), db, tenantID, playerID)
	if err != nil {
		t.Fatalf("balance: %v", err)
	}
	return got
}

func TestBalanceOfAPlayerWithNoEntriesIsZero(t *testing.T) {
	tenantID, playerID := player(t)

	if got := balance(t, tenantID, playerID); got != 0 {
		t.Fatalf("balance = %d, want 0", got)
	}
}

func TestBalanceIsTheSumOfEntries(t *testing.T) {
	tenantID, playerID := player(t)
	ctx := context.Background()

	entries := []ledger.Entry{
		{TenantID: tenantID, PlayerID: playerID, Type: "deposit", Amount: 10_000, Reference: "dep_1"},
		{TenantID: tenantID, PlayerID: playerID, Type: "withdrawal_hold", Amount: -2_500, Reference: "wd_1"},
	}
	for _, e := range entries {
		if err := ledger.Record(ctx, db, e); err != nil {
			t.Fatalf("record %s: %v", e.Type, err)
		}
	}

	if got := balance(t, tenantID, playerID); got != 7_500 {
		t.Fatalf("balance = %d, want 7500", got)
	}
}

// The test this slice exists for: a redelivered message moves money once.
func TestTheSameMovementTwiceMovesMoneyOnce(t *testing.T) {
	tenantID, playerID := player(t)
	ctx := context.Background()

	deposit := ledger.Entry{TenantID: tenantID, PlayerID: playerID, Type: "deposit", Amount: 10_000, Reference: "dep_1"}
	if err := ledger.Record(ctx, db, deposit); err != nil {
		t.Fatalf("record deposit: %v", err)
	}

	hold := ledger.Entry{TenantID: tenantID, PlayerID: playerID, Type: "withdrawal_hold", Amount: -2_500, Reference: "wd_1"}
	if err := ledger.Record(ctx, db, hold); err != nil {
		t.Fatalf("record hold: %v", err)
	}

	err := ledger.Record(ctx, db, hold)
	if !errors.Is(err, ledger.ErrDuplicateMovement) {
		t.Fatalf("second record: err = %v, want ErrDuplicateMovement", err)
	}

	if got := balance(t, tenantID, playerID); got != 7_500 {
		t.Fatalf("balance = %d after a repeated hold, want 7500", got)
	}
}

// And the key is not too strict: one reference legitimately moves money twice.
func TestOneReferenceCanMoveMoneyMoreThanOnce(t *testing.T) {
	tenantID, playerID := player(t)
	ctx := context.Background()

	entries := []ledger.Entry{
		{TenantID: tenantID, PlayerID: playerID, Type: "deposit", Amount: 10_000, Reference: "dep_1"},
		{TenantID: tenantID, PlayerID: playerID, Type: "withdrawal_hold", Amount: -2_500, Reference: "wd_1"},
		{TenantID: tenantID, PlayerID: playerID, Type: "withdrawal_release", Amount: 2_500, Reference: "wd_1"},
	}
	for _, e := range entries {
		if err := ledger.Record(ctx, db, e); err != nil {
			t.Fatalf("record %s: %v", e.Type, err)
		}
	}

	if got := balance(t, tenantID, playerID); got != 10_000 {
		t.Fatalf("balance = %d after hold and release, want 10000", got)
	}
}
