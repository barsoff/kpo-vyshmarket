CREATE TABLE accounts (
    user_id BIGINT PRIMARY KEY CHECK (user_id > 0),
    balance BIGINT NOT NULL DEFAULT 0 CHECK (balance >= 0)
);

CREATE TABLE inbox (
    message_id TEXT PRIMARY KEY,
    order_id BIGINT NOT NULL UNIQUE CHECK (order_id > 0),
    user_id BIGINT NOT NULL CHECK (user_id > 0),
    amount BIGINT NOT NULL CHECK (amount > 0),
    result TEXT CHECK (result IN ('success', 'no_account', 'insufficient_funds'))
);

CREATE INDEX inbox_pending ON inbox (order_id) WHERE result IS NULL;

CREATE TABLE outbox (
    order_id BIGINT PRIMARY KEY REFERENCES inbox (order_id),
    payload JSONB NOT NULL,
    sent_at TIMESTAMPTZ
);

CREATE INDEX outbox_pending ON outbox (order_id) WHERE sent_at IS NULL;
