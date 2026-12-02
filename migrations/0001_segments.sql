-- One row per stored segment. (camera_id, seq) is the idempotency key: a
-- retried upload hits the primary key and changes nothing.
CREATE TABLE segments (
    camera_id   TEXT        NOT NULL,
    seq         BIGINT      NOT NULL CHECK (seq >= 0),
    tenant_id   TEXT        NOT NULL,
    -- Camera clock. For display and the object key prefix; never for ordering.
    start_time  TIMESTAMPTZ NOT NULL,
    duration_ms INTEGER     NOT NULL CHECK (duration_ms > 0),
    size_bytes  BIGINT      NOT NULL CHECK (size_bytes > 0),
    sha256      BYTEA       NOT NULL CHECK (octet_length(sha256) = 32),
    object_key  TEXT        NOT NULL,
    -- Gateway clock. Used for latency measurements.
    received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (camera_id, seq)
);

CREATE INDEX segments_tenant_start_idx ON segments (tenant_id, start_time);
