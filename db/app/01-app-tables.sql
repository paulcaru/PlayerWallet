CREATE TABLE IF NOT EXISTS wallet_transactions (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    player_id        UUID NOT NULL,
    transaction_id   UUID NOT NULL,
    transaction_type VARCHAR(20) NOT NULL CHECK (transaction_type IN ('ADD_FUNDS','DEDUCT_FUNDS')),
    currency_code    CHAR(3) NOT NULL DEFAULT 'USD',
    amount           NUMERIC(19,4) NOT NULL CHECK (amount > 0),
    balance_before   NUMERIC(19,4) NOT NULL CHECK (balance_before >= 0),
    balance_after    NUMERIC(19,4) NOT NULL CHECK (balance_after >= 0),
    status           VARCHAR(20) NOT NULL CHECK (status IN ('COMPLETED','REJECTED')),
    correlation_id   UUID,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT (NOW() AT TIME ZONE 'UTC')
);

CREATE UNIQUE INDEX IF NOT EXISTS uix_wallet_transactions_txid ON wallet_transactions(transaction_id);
CREATE INDEX IF NOT EXISTS ix_wallet_transactions_player_created ON wallet_transactions(player_id, created_at DESC);

CREATE TABLE IF NOT EXISTS wallet_balances (
    player_id   UUID PRIMARY KEY,
    balance     NUMERIC(19,4) NOT NULL CHECK (balance >= 0),
    version     BIGINT NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT (NOW() AT TIME ZONE 'UTC')
);
