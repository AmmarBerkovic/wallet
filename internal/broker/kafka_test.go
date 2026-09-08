package broker_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"testing"
	"time"

	segmentio "github.com/segmentio/kafka-go"
	"github.com/testcontainers/testcontainers-go"
	kafkatc "github.com/testcontainers/testcontainers-go/modules/kafka"

	"github.com/AmmarBerkovic/wallet/internal/broker"
	"github.com/AmmarBerkovic/wallet/internal/ledger"
	"github.com/AmmarBerkovic/wallet/internal/outbox"
	"github.com/AmmarBerkovic/wallet/internal/provider"
	"github.com/AmmarBerkovic/wallet/internal/testdb"
	"github.com/AmmarBerkovic/wallet/internal/withdrawal"
)

var brokers []string

// This package needs two containers, so it starts Kafka and then hands the
// tests to testdb. That composes only because Run returns a code instead of
// calling os.Exit — os.Exit does not run deferred functions, and a container
// that is never terminated is a container still running tomorrow.
func TestMain(m *testing.M) {
	ctx := context.Background()
	testdb.PinDockerHost()

	container, err := kafkatc.Run(ctx, "confluentinc/confluent-local:7.5.0",
		kafkatc.WithClusterID("wallet-test"))
	if err != nil {
		log.Printf("start kafka: %v", err)
		os.Exit(1)
	}

	brokers, err = container.Brokers(ctx)
	if err != nil {
		log.Printf("kafka brokers: %v", err)
		os.Exit(1)
	}

	// Provisioning, standing in for whatever creates topics in a real
	// environment. Two partitions rather than one, so the key doing the
	// ordering is doing something.
	if err := provision(ctx, withdrawal.TopicPaid, withdrawal.TopicFailed); err != nil {
		log.Printf("provision topics: %v", err)
		os.Exit(1)
	}

	code := testdb.Run(m)

	if err := testcontainers.TerminateContainer(container); err != nil {
		log.Printf("terminate kafka: %v", err)
	}
	os.Exit(code)
}

// provision creates the topics this package publishes to.
func provision(ctx context.Context, topics ...string) error {
	client := &segmentio.Client{Addr: segmentio.TCP(brokers...)}

	request := &segmentio.CreateTopicsRequest{}
	for _, topic := range topics {
		request.Topics = append(request.Topics, segmentio.TopicConfig{
			Topic: topic, NumPartitions: 2, ReplicationFactor: 1,
		})
	}

	response, err := client.CreateTopics(ctx, request)
	if err != nil {
		return err
	}
	for topic, err := range response.Errors {
		if err != nil && !errors.Is(err, segmentio.TopicAlreadyExists) {
			return fmt.Errorf("%s: %w", topic, err)
		}
	}
	return nil
}

// paid drives n withdrawals all the way to paid for one player, leaving the
// facts in the outbox and nothing to do but publish them.
func paid(t *testing.T, n int) (tenantID string) {
	t.Helper()
	ctx := context.Background()
	tenantID = "tn_" + t.Name()
	const playerID = 1

	if _, err := testdb.DB.ExecContext(ctx,
		`INSERT INTO players (tenant_id, player_id) VALUES (?, ?)`, tenantID, playerID); err != nil {
		t.Fatalf("seed player: %v", err)
	}
	err := ledger.Record(ctx, testdb.DB, ledger.Entry{
		TenantID: tenantID, PlayerID: playerID,
		Type: "deposit", Amount: 10_000, Reference: "dep_1",
	})
	if err != nil {
		t.Fatalf("seed funds: %v", err)
	}
	for i := range n {
		if _, err := withdrawal.Reserve(ctx, testdb.DB, withdrawal.Request{
			TenantID: tenantID, PlayerID: playerID, Amount: 2_500,
			IdempotencyKey: fmt.Sprintf("key_%d", i),
		}); err != nil {
			t.Fatalf("reserve %d: %v", i, err)
		}
		if _, err := withdrawal.Pay(ctx, testdb.DB, provider.NewFake(provider.Succeeds)); err != nil {
			t.Fatalf("pay %d: %v", i, err)
		}
	}
	return tenantID
}

// read waits for want messages carrying this key, ignoring anything an earlier
// test left on the topic.
func read(t *testing.T, topic, key string, want int) []segmentio.Message {
	t.Helper()
	// A consumer group, because the topic has more than one partition and the
	// key decides which one this message is on. Its own group id per test, so
	// every test starts from the beginning of the topic.
	reader := segmentio.NewReader(segmentio.ReaderConfig{
		Brokers: brokers, Topic: topic,
		GroupID:     "test-" + t.Name(),
		StartOffset: segmentio.FirstOffset,
		MinBytes:    1, MaxBytes: 10e6,
	})
	defer reader.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var got []segmentio.Message
	for len(got) < want {
		m, err := reader.ReadMessage(ctx)
		if err != nil {
			t.Fatalf("read %s waiting for %d x %s: %v", topic, want, key, err)
		}
		if string(m.Key) == key {
			got = append(got, m)
		}
	}
	return got
}

// The end of the line: money moved in MySQL, and the fact comes out of Kafka.
func TestAPaidWithdrawalArrivesOnTheTopic(t *testing.T) {
	tenantID := paid(t, 1)

	publisher := broker.New(brokers...)
	defer publisher.Close()

	sent, err := outbox.Relay{}.Run(context.Background(), testdb.DB, publisher)
	if err != nil {
		t.Fatalf("relay: %v", err)
	}
	if sent == 0 {
		t.Fatal("the relay published nothing")
	}

	got := read(t, withdrawal.TopicPaid, tenantID+"/1", 1)[0]

	// The key is the player, so one player's events stay in order and two
	// players never contend for the same partition.
	if want := tenantID + "/1"; string(got.Key) != want {
		t.Fatalf("key = %q, want %q", got.Key, want)
	}
	// The payload names the withdrawal and carries no copy of the row.
	if !strings.Contains(string(got.Value), "withdrawal_id") || strings.Contains(string(got.Value), "amount") {
		t.Fatalf("payload = %s, want an id and nothing else", got.Value)
	}
	// The tenant is a header, so a consumer can route without parsing a body.
	var header string
	for _, h := range got.Headers {
		if h.Key == "tenant_id" {
			header = string(h.Value)
		}
	}
	if header != tenantID {
		t.Fatalf("tenant_id header = %q, want %q", header, tenantID)
	}
}

// The fake proved this ordering; a real client is what proves the fake was not
// lying about it. An unreachable broker leaves the row exactly where it was.
func TestABrokerThatCannotBeReachedLeavesTheRowUnpublished(t *testing.T) {
	tenantID := paid(t, 1)

	// Port 1 is reserved and nothing listens there.
	publisher := broker.New("127.0.0.1:1")
	defer publisher.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	sent, err := outbox.Relay{}.Run(ctx, testdb.DB, publisher)
	if err == nil {
		t.Fatal("the relay reported success with no broker to publish to")
	}
	if sent != 0 {
		t.Fatalf("sent = %d, want 0", sent)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		t.Log("the write timed out rather than being refused, which is the same outcome here")
	}

	var unpublished int
	err = testdb.DB.QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM outbox WHERE tenant_id = ? AND published_at IS NULL`,
		tenantID).Scan(&unpublished)
	if err != nil {
		t.Fatalf("count unpublished: %v", err)
	}
	if unpublished != 1 {
		t.Fatalf("unpublished = %d, want 1; a message marked published that never left is a message nobody will ever send", unpublished)
	}
}

// The key is only worth having if it decides the partition, and the partition
// is the only ordering Kafka offers. Take the hash balancer off the writer and
// these two land on different partitions, with no error and no ordering.
func TestOnePlayersEventsShareAPartition(t *testing.T) {
	tenantID := paid(t, 2)

	publisher := broker.New(brokers...)
	defer publisher.Close()

	if _, err := (outbox.Relay{}).Run(context.Background(), testdb.DB, publisher); err != nil {
		t.Fatalf("relay: %v", err)
	}

	got := read(t, withdrawal.TopicPaid, tenantID+"/1", 2)
	if got[0].Partition != got[1].Partition {
		t.Fatalf("one player's events landed on partitions %d and %d; nothing orders them now",
			got[0].Partition, got[1].Partition)
	}
}
