-- The transactional outbox: a message written as a row, in the same
-- transaction as the change it describes, so there is no dual write.

CREATE TABLE outbox (
    id           BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    tenant_id    VARCHAR(64)     NOT NULL,
    topic        VARCHAR(64)     NOT NULL,

    -- An id, not a copy of the row. A message carrying state can be delivered
    -- after the row has moved on, and then it is telling the truth about a
    -- moment that has passed.
    payload      JSON            NOT NULL,

    created_at   DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    -- NULL until the relay has handed it to the broker. This column is the
    -- whole queue: no status enum, because there are only two states.
    published_at DATETIME(6)     NULL,

    PRIMARY KEY (id),

    -- The relay's only query. Unpublished rows first, in the order they were
    -- written, so the index covers the WHERE and the ORDER BY together.
    KEY idx_outbox_unpublished (published_at, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
