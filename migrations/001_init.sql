-- Wallet withdrawal service — initial schema.
-- MySQL 8 / InnoDB. All money is signed integer minor units.

CREATE TABLE players (
    tenant_id   VARCHAR(64)     NOT NULL,
    player_id   BIGINT UNSIGNED NOT NULL,
    created_at  DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6),

    -- Tenant first, so the scoped lookup is a primary key lookup. This is the
    -- row we take SELECT ... FOR UPDATE on to serialise one player's money.
    PRIMARY KEY (tenant_id, player_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE ledger_entries (
    id          BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
    tenant_id   VARCHAR(64)     NOT NULL,
    player_id   BIGINT UNSIGNED NOT NULL,
    entry_type  VARCHAR(32)     NOT NULL,
    amount      BIGINT          NOT NULL,  -- signed: a hold is negative
    reference   VARCHAR(64)     NOT NULL,  -- the event that moved the money
    created_at  DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    -- No updated_at, and no ON UPDATE clause anywhere: this table is append-only.

    PRIMARY KEY (id),

    -- The idempotency guarantee. Three columns, because one event moves money
    -- more than once under the same reference.
    UNIQUE KEY uq_ledger_movement (tenant_id, reference, entry_type),

    -- Balance is derived: SUM(amount) for one player inside one tenant.
    KEY idx_ledger_balance (tenant_id, player_id, id),

    CONSTRAINT fk_ledger_player FOREIGN KEY (tenant_id, player_id)
        REFERENCES players (tenant_id, player_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE withdrawals (
    tenant_id       VARCHAR(64)     NOT NULL,
    withdrawal_id   VARCHAR(64)     NOT NULL,
    player_id       BIGINT UNSIGNED NOT NULL,
    amount          BIGINT          NOT NULL,

    status          ENUM('pending','submitting','paid','failed','needs_review')
                    NOT NULL DEFAULT 'pending',

    -- The client's key, identifying one intent to withdraw.
    idempotency_key VARCHAR(255)    NOT NULL,
    -- Ours, sent to the provider. NOT NULL because it is written in the same
    -- transaction as the row, before any call, and reused by every retry.
    provider_key    VARCHAR(64)     NOT NULL,

    created_at      DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    -- This table is mutable, unlike the ledger, so ON UPDATE belongs here.
    updated_at      DATETIME(6)     NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
                                    ON UPDATE CURRENT_TIMESTAMP(6),

    PRIMARY KEY (tenant_id, withdrawal_id),

    -- The double tap. Scoped per tenant: two operators' clients mint UUIDs
    -- independently, so a global index would let one block the other.
    UNIQUE KEY uq_withdrawal_idem (tenant_id, idempotency_key),

    CONSTRAINT fk_withdrawal_player FOREIGN KEY (tenant_id, player_id)
        REFERENCES players (tenant_id, player_id),
    CONSTRAINT ck_withdrawal_amount CHECK (amount > 0)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
