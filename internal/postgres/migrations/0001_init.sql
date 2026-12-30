CREATE TABLE endpoints (
    id                uuid        PRIMARY KEY,
    url               text        NOT NULL,
    description       text        NOT NULL,
    event_types       text[]      NOT NULL, -- empty: subscribed to every type
    secret_ciphertext bytea       NOT NULL, -- AES-256-GCM, bound to the id
    rate_per_second   integer     NOT NULL CHECK (rate_per_second > 0),
    status            text        NOT NULL CHECK (status IN ('active', 'disabled')),
    created_at        timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE events (
    id              uuid        PRIMARY KEY,
    type            text        NOT NULL,
    -- json, not jsonb: the signature covers the exact bytes, and jsonb
    -- would reorder keys and drop whitespace.
    payload         json        NOT NULL,
    idempotency_key text        UNIQUE,
    created_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE deliveries (
    id               uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    event_id         uuid        NOT NULL REFERENCES events (id),
    endpoint_id      uuid        NOT NULL REFERENCES endpoints (id),
    status           text        NOT NULL DEFAULT 'pending'
                                 CHECK (status IN ('pending', 'delivering', 'succeeded', 'dead')),
    attempts         integer     NOT NULL DEFAULT 0,
    -- When the delivery is due. While it is being delivered this is the end
    -- of the lease, so abandoned work becomes due again by itself.
    next_attempt_at  timestamptz NOT NULL DEFAULT now(),
    claim_seq        bigint      NOT NULL DEFAULT 0, -- fencing token
    expires_at       timestamptz NOT NULL,
    last_status_code integer     NOT NULL DEFAULT 0,
    last_error       text        NOT NULL DEFAULT '',
    created_at       timestamptz NOT NULL DEFAULT now(),
    completed_at     timestamptz,
    UNIQUE (event_id, endpoint_id)
);

-- One sorted queue per endpoint. Finished deliveries leave the index, so the
-- queue stays fast no matter how much history the table holds.
CREATE INDEX deliveries_due ON deliveries (endpoint_id, next_attempt_at)
    WHERE status IN ('pending', 'delivering');
CREATE INDEX deliveries_newest ON deliveries (created_at DESC, id DESC);
CREATE INDEX deliveries_by_endpoint ON deliveries (endpoint_id, created_at DESC, id DESC);

CREATE TABLE delivery_attempts (
    id               bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    delivery_id      uuid        NOT NULL REFERENCES deliveries (id),
    attempt          integer     NOT NULL, -- restarts at 1 after a replay
    status_code      integer     NOT NULL,
    error            text        NOT NULL,
    response_snippet text        NOT NULL,
    duration_ms      bigint      NOT NULL,
    created_at       timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX delivery_attempts_by_delivery ON delivery_attempts (delivery_id, id);
