// Package outbox turns a dual write into a single write. Publishing to a broker
// and committing to a database cannot be made atomic: commit-then-publish loses
// the message when the process dies in between, and publish-then-commit
// announces something that then rolls back. So the message is written as a row,
// in the caller's transaction, and a relay moves it out afterwards.
package outbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
)

// Message is one event. ID and the published mark belong to the row; the
// caller supplies the rest.
type Message struct {
	ID       uint64
	TenantID string
	Topic    string
	// Key decides what stays in order relative to what. Messages sharing a key
	// land in one partition and are delivered in the order they were written;
	// messages with different keys have no ordering between them at all. The
	// producer sets it, because this package does not know what the event means.
	Key     string
	Payload json.RawMessage
}

// Execer is *sql.DB or *sql.Tx, for the same reason the ledger takes one: the
// whole point is that the message is written by the transaction that makes the
// change, so the transaction cannot belong to this package.
type Execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// Write appends one unpublished message.
func Write(ctx context.Context, db Execer, m Message) error {
	_, err := db.ExecContext(ctx, `
		INSERT INTO outbox (tenant_id, topic, message_key, payload) VALUES (?, ?, ?, ?)`,
		m.TenantID, m.Topic, m.Key, []byte(m.Payload))
	if err != nil {
		return fmt.Errorf("outbox: write %s: %w", m.Topic, err)
	}
	return nil
}

// Publisher is the broker. One method, because the relay does not care what is
// behind it — which is what lets a real one replace a fake without the relay
// changing.
type Publisher interface {
	Publish(ctx context.Context, m Message) error
}

// Relay moves messages out of the table and into the broker.
type Relay struct {
	// MaxAttempts before a message is set aside so the ones behind it can
	// move. This is protection against one message blocking the queue, not
	// against an outage: a broker that is down will set aside everything it is
	// offered, and the answer to that is that nothing is deleted and Replay
	// takes a batch.
	MaxAttempts int

	// Batch caps one pass. Small enough that the rows below are not locked for
	// long, since publishing happens with the lock held.
	Batch int
}

const (
	defaultBatch    = 100
	defaultAttempts = 5
)

// Run publishes one batch and reports how many messages went out. The rows are
// locked for the duration: publishing inside the transaction is what makes
// "published, then marked" recoverable, and SKIP LOCKED is what stops a second
// relay queueing behind this one instead of picking up other work.
//
// The window is real and deliberate: publish can succeed and the process die
// before the mark is committed, so the message goes out again on the next pass.
// That is at-least-once, and it is the guarantee, not a defect — every consumer
// downstream has to be safe to run twice regardless of what this code does.
func (r Relay) Run(ctx context.Context, db *sql.DB, p Publisher) (int, error) {
	batch := r.Batch
	if batch <= 0 {
		batch = defaultBatch
	}
	attempts := r.MaxAttempts
	if attempts <= 0 {
		attempts = defaultAttempts
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("outbox: begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	pending, err := unpublished(ctx, tx, batch)
	if err != nil || len(pending) == 0 {
		return 0, err
	}

	for _, m := range pending {
		if err := p.Publish(ctx, m); err != nil {
			// Nothing is marked. Whatever did reach the broker before this will
			// be sent again, which is the cost of never losing one.
			//
			// The rollback comes first, because the attempt is recorded against
			// the row this transaction is holding a lock on, and it has to
			// survive the rollback to count for anything.
			_ = tx.Rollback()
			if markErr := attempted(ctx, db, m.ID, err, attempts); markErr != nil {
				return 0, errors.Join(err, markErr)
			}
			return 0, fmt.Errorf("outbox: publish %d: %w", m.ID, err)
		}
		if _, err := tx.ExecContext(ctx,
			`UPDATE outbox SET published_at = NOW(6) WHERE id = ?`, m.ID); err != nil {
			return 0, fmt.Errorf("outbox: mark %d: %w", m.ID, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("outbox: commit: %w", err)
	}
	return len(pending), nil
}

// unpublished reads one batch and holds it. The rows are read into memory
// before anything is published: the connection is needed for the marking, and
// an open cursor would still be using it.
func unpublished(ctx context.Context, tx *sql.Tx, batch int) ([]Message, error) {
	rows, err := tx.QueryContext(ctx, `
		SELECT id, tenant_id, topic, message_key, payload
		FROM outbox
		WHERE published_at IS NULL AND failed_at IS NULL
		ORDER BY id
		LIMIT ?
		FOR UPDATE SKIP LOCKED`,
		batch)
	if err != nil {
		return nil, fmt.Errorf("outbox: read: %w", err)
	}
	defer rows.Close()

	var pending []Message
	for rows.Next() {
		var m Message
		var payload []byte
		if err := rows.Scan(&m.ID, &m.TenantID, &m.Topic, &m.Key, &payload); err != nil {
			return nil, fmt.Errorf("outbox: scan: %w", err)
		}
		m.Payload = payload
		pending = append(pending, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("outbox: read: %w", err)
	}
	return pending, nil
}

// Fake is a publisher that records what it was handed, and can fail in the one
// way that matters.
type Fake struct {
	// DiesAfterPublishing makes Publish deliver the message and then report a
	// failure — the broker has it, and we are unable to record that. Marking
	// the row is what does not happen, so it is sent again.
	DiesAfterPublishing bool

	mu        sync.Mutex
	published []Message
}

func (f *Fake) Publish(ctx context.Context, m Message) error {
	f.mu.Lock()
	f.published = append(f.published, m)
	f.mu.Unlock()

	if f.DiesAfterPublishing {
		return fmt.Errorf("broker acknowledged %d, and then the process died", m.ID)
	}
	return nil
}

// Published is everything the broker received, in order, duplicates included.
func (f *Fake) Published() []Message {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Message(nil), f.published...)
}
