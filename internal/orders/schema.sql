CREATE TABLE orders (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    user_id BIGINT NOT NULL CHECK (user_id > 0),
    amount BIGINT NOT NULL CHECK (amount > 0),
    description TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('NEW', 'FINISHED', 'CANCELLED'))
);

CREATE INDEX orders_by_user ON orders (user_id, id DESC);

CREATE TABLE outbox (
    order_id BIGINT PRIMARY KEY REFERENCES orders (id),
    payload JSONB NOT NULL,
    sent_at TIMESTAMPTZ
);

CREATE INDEX outbox_pending ON outbox (order_id) WHERE sent_at IS NULL;
