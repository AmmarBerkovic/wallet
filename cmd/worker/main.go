// Command worker is the asynchronous half: it pays what the API reserved.
package main

import (
	"context"
	"database/sql"
	"errors"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	_ "github.com/go-sql-driver/mysql"

	"github.com/AmmarBerkovic/wallet/internal/provider"
	"github.com/AmmarBerkovic/wallet/internal/withdrawal"
)

// The withdrawals table is the queue. A broker earns its place when a second
// consumer appears that cannot poll the payment path's hottest table.
const idlePause = 500 * time.Millisecond

// Rows stranded in submitting are asked about, not decided about. The grace
// period keeps recovery off rows a live worker may still be waiting on.
var recovery = withdrawal.Recovery{Stale: 30 * time.Second, Escalate: 15 * time.Minute}

func main() {
	dsn := os.Getenv("WALLET_DSN")
	if dsn == "" {
		log.Fatal("WALLET_DSN is required")
	}

	db, err := sql.Open("mysql", dsn)
	if err != nil {
		log.Fatalf("open database: %v", err)
	}
	defer db.Close()
	if err := db.Ping(); err != nil {
		log.Fatalf("ping database: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// The fake stands in until there is a real provider to call. Every outcome
	// this system cares about is one of its behaviours.
	client := provider.NewFake(provider.Succeeds)

	log.Print("worker started")
	for {
		outcome, err := withdrawal.Pay(ctx, db, client)
		switch {
		case errors.Is(err, context.Canceled):
			log.Print("worker stopped")
			return
		case err != nil:
			log.Printf("worker: %v", err)
		case outcome != withdrawal.Idle:
			log.Printf("worker: %s", outcome)
		}

		if outcome == withdrawal.Idle {
			// Nothing new to pay, so look for something old to resolve.
			if recovered, err := recovery.Run(ctx, db, client); err != nil {
				log.Printf("worker: recovery: %v", err)
			} else if recovered != withdrawal.Idle {
				log.Printf("worker: recovered %s", recovered)
				continue
			}

			select {
			case <-ctx.Done():
				log.Print("worker stopped")
				return
			case <-time.After(idlePause):
			}
		}
	}
}
