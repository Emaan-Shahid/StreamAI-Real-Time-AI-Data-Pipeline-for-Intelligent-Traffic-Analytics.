-- Clean, validated traffic events (written by Spark)
CREATE TABLE IF NOT EXISTS traffic_clean (
    id            BIGSERIAL PRIMARY KEY,
    event_time    TIMESTAMP        NOT NULL,
    location      VARCHAR(50)      NOT NULL,
    vehicle_count INT              NOT NULL CHECK (vehicle_count >= 0),
    average_speed DOUBLE PRECISION NOT NULL CHECK (average_speed BETWEEN 0 AND 150),
    weather       VARCHAR(20)      NOT NULL,
    temperature   DOUBLE PRECISION,
    time_hour     SMALLINT         NOT NULL,
    day_of_week   SMALLINT         NOT NULL,   -- 0 = Monday ... 6 = Sunday
    ingested_at   TIMESTAMP        NOT NULL DEFAULT NOW(),
    UNIQUE (event_time, location)              -- guards against duplicate events
);

CREATE INDEX IF NOT EXISTS idx_clean_time     ON traffic_clean (event_time DESC);
CREATE INDEX IF NOT EXISTS idx_clean_location ON traffic_clean (location, event_time DESC);

-- Dead-letter table: invalid events are kept for auditing, never silently dropped
CREATE TABLE IF NOT EXISTS traffic_rejected (
    id               BIGSERIAL PRIMARY KEY,
    raw_payload      TEXT      NOT NULL,
    rejection_reason TEXT      NOT NULL,
    rejected_at      TIMESTAMP NOT NULL DEFAULT NOW()
);