CREATE TABLE IF NOT EXISTS processed_events (
    event_id TEXT PRIMARY KEY,
    window_start TIMESTAMPTZ NOT NULL,
    entity_id TEXT NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    value DOUBLE PRECISION NOT NULL
);

CREATE TABLE IF NOT EXISTS window_aggregates (
    window_start TIMESTAMPTZ NOT NULL,
    entity_id TEXT NOT NULL,
    event_count BIGINT NOT NULL,
    value_sum DOUBLE PRECISION NOT NULL,
    value_avg DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (window_start, entity_id)
);

CREATE TABLE IF NOT EXISTS late_events (
    event_id TEXT PRIMARY KEY,
    window_start TIMESTAMPTZ NOT NULL,
    entity_id TEXT NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    payload JSONB NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS dead_letter_events (
    id BIGSERIAL PRIMARY KEY,
    raw_value TEXT NOT NULL,
    reason TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);