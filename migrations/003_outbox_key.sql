-- A partition key on the message. Kafka orders within a partition, not within a
-- topic, so something has to decide which events must stay in order relative to
-- one another. That decision belongs to the code that knows what the event
-- means, not to the relay, which deliberately knows nothing about withdrawals.

ALTER TABLE outbox
    ADD COLUMN message_key VARCHAR(128) NOT NULL DEFAULT '' AFTER topic;
