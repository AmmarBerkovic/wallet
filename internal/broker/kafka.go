// Package broker is the real implementation of outbox.Publisher. It is the only
// place in the build that knows a broker exists: the relay was written against
// a one-method interface, so this arrives without the relay changing.
package broker

import (
	"context"
	"fmt"
	"time"

	"github.com/segmentio/kafka-go"

	"github.com/AmmarBerkovic/wallet/internal/outbox"
)

// Kafka publishes outbox messages to the topic named on each message.
type Kafka struct {
	writer *kafka.Writer
}

// New connects a publisher to the given brokers.
func New(brokers ...string) *Kafka {
	return &Kafka{writer: &kafka.Writer{
		Addr: kafka.TCP(brokers...),

		// Without this the key is decorative. kafka-go writes round-robin by
		// default, so messages sharing a key would be spread across partitions
		// and the ordering they were keyed for would be silently gone. Murmur2
		// is what the Java client uses, so a producer written in another
		// language lands the same key on the same partition.
		Balancer: &kafka.Murmur2Balancer{},

		// RequireAll, and this is the setting that makes the outbox mean
		// anything. Acknowledged by the leader alone, a failover before the
		// followers catch up loses a message the relay has already marked as
		// published — and the relay will never send it again. At-least-once
		// downstream is only as good as the acknowledgement it is built on.
		RequiredAcks: kafka.RequireAll,

		// The relay batches; this must not batch again behind it. A write that
		// returns before the broker has the message would make the relay's mark
		// a lie.
		BatchSize:    1,
		BatchTimeout: 10 * time.Millisecond,
		Async:        false,

		// Off, deliberately. Topics are provisioned with a partition count and a
		// retention chosen on purpose; a topic created by whoever wrote to it
		// first gets one partition and the defaults, and nobody notices until the
		// consumer group cannot scale past one.
		AllowAutoTopicCreation: false,
	}}
}

func (k *Kafka) Close() error { return k.writer.Close() }

// Publish sends one message and waits for the acknowledgement. Returning an
// error here is what keeps the row unpublished, so this must not report success
// until the broker has actually taken it.
func (k *Kafka) Publish(ctx context.Context, m outbox.Message) error {
	err := k.writer.WriteMessages(ctx, kafka.Message{
		Topic: m.Topic,
		// The key is the partition, and the partition is the ordering. It comes
		// off the row rather than being computed here: this package does not
		// know what a withdrawal is, and should not learn.
		Key:   []byte(m.Key),
		Value: []byte(m.Payload),
		Headers: []kafka.Header{
			// The tenant travels in a header rather than the payload so a
			// consumer can route or filter without parsing the body.
			{Key: "tenant_id", Value: []byte(m.TenantID)},
		},
	})
	if err != nil {
		return fmt.Errorf("broker: publish %s to %s: %w", m.Key, m.Topic, err)
	}
	return nil
}
