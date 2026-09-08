-- A dead letter is a message the relay stopped trying to send, so that the
-- messages behind it can move. It is set aside, never deleted: replay is the
-- other half of this, and a dead-letter queue without one is a graveyard.

ALTER TABLE outbox
    ADD COLUMN attempts   INT UNSIGNED NOT NULL DEFAULT 0  AFTER published_at,
    ADD COLUMN failed_at  DATETIME(6)  NULL                AFTER attempts,
    ADD COLUMN last_error VARCHAR(255) NOT NULL DEFAULT '' AFTER failed_at;

-- The relay's query gained a condition, so its index has to gain a column.
DROP INDEX idx_outbox_unpublished ON outbox;
CREATE INDEX idx_outbox_sendable ON outbox (published_at, failed_at, id);
