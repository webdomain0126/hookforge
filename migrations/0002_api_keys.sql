-- API keys: only clients with a valid key can use the API.
-- We store a SHA-256 hash of each key, never the key itself, so a leaked
-- database cannot be used to call the API.
CREATE TABLE api_keys (
    id          UUID        PRIMARY KEY DEFAULT uuidv7(),
    name        TEXT        NOT NULL,
    key_prefix  TEXT        NOT NULL,          -- first characters, to recognise a key in lists
    key_hash    TEXT        NOT NULL UNIQUE,   -- hex SHA-256 of the full key
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    revoked_at  TIMESTAMPTZ                    -- set when the key is blocked
);

-- Each endpoint belongs to the key that created it. Endpoints created before
-- keys existed have no owner and cannot be used through the API.
ALTER TABLE endpoints ADD COLUMN api_key_id UUID REFERENCES api_keys(id);
CREATE INDEX endpoints_by_key ON endpoints (api_key_id);
