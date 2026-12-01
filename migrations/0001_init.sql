-- HookForge database schema.
-- Applied automatically at startup by sqlx::migrate!(), which records each
-- applied file in the _sqlx_migrations table and only runs new ones.
-- Never edit this file after release: add a new numbered file instead.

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