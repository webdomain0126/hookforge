-- Switch all ids from counting numbers to UUIDs (v7: unique and time-ordered).
-- Test data is cleared: this project has no production data yet.

DROP TABLE IF EXISTS delivery_attempts;
DROP TABLE IF EXISTS deliveries;
DROP TABLE IF EXISTS endpoints;

CREATE TABLE endpoints (
    id              UUID        PRIMARY KEY DEFAULT uuidv7(),
    url             TEXT        NOT NULL,
    secret          TEXT        NOT NULL,
    max_per_second  INTEGER     NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE deliveries (
    id               UUID        PRIMARY KEY DEFAULT uuidv7(),
    endpoint_id      UUID        NOT NULL REFERENCES endpoints(id),
    payload          JSONB       NOT NULL,
    status           TEXT        NOT NULL DEFAULT 'pending'
                     CHECK (status IN ('pending', 'delivering', 'delivered', 'dead')),
    attempts         INTEGER     NOT NULL DEFAULT 0,
    next_attempt_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    locked_until     TIMESTAMPTZ,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX deliveries_ready
    ON deliveries (next_attempt_at)
    WHERE status = 'pending';

CREATE TABLE delivery_attempts (
    id           UUID        PRIMARY KEY DEFAULT uuidv7(),
    delivery_id  UUID        NOT NULL REFERENCES deliveries(id),
    attempt      INTEGER     NOT NULL,
    status_code  INTEGER,
    error        TEXT,
    duration_ms  INTEGER     NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX delivery_attempts_by_delivery
    ON delivery_attempts (delivery_id);