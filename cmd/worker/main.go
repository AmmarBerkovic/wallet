// Command worker is the asynchronous half: it pays what the API reserved.
package main

import (
	"context"
	"database/sql"
	"errors"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	_ "github.com/go-sql-driver/mysql"

	"github.com/AmmarBerkovic/wallet/internal/broker"
	"github.com/AmmarBerkovic/wallet/internal/outbox"
	"github.com/AmmarBerkovic/wallet/internal/provider"
	"github.com/AmmarBerkovic/wallet/internal/withdrawal"
)

// The withdrawals table is the queue for the payment path. The outbox is for
// facts that leave this service, which is a different job and the only one a
// broker is needed for.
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

	// Publishing and committing cannot be atomic, so the relay moves messages
	// that are already committed. It runs every pass, including the idle ones:
	// the events still have to leave when there is nothing left to pay.
	relay := outbox.Relay{Batch: 100}

	// The whole cost of putting a real broker behind the relay. Without an
	// address the events are logged instead, which is enough to run the system
	// on one machine and see what it would have published.
	var publisher outbox.Publisher = stdout{}
	if addrs := os.Getenv("WALLET_BROKERS"); addrs != "" {
		kafka := broker.New(strings.Split(addrs, ",")...)
		defer kafka.Close()
		publisher = kafka
	}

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

		if sent, err := relay.Run(ctx, db, publisher); err != nil {
			log.Printf("worker: relay: %v", err)
		} else if sent > 0 {
			log.Printf("worker: published %d", sent)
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

// stdout stands in for the broker. The relay is written against an interface
// precisely so that swapping this for Kafka is a change to one line of main and
// to nothing else.
type stdout struct{}

func (stdout) Publish(_ context.Context, m outbox.Message) error {
	log.Printf("published %s %s", m.Topic, m.Payload)
	return nil
}
