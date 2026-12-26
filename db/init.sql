CREATE TABLE batches (
    batch_id SERIAL PRIMARY KEY,
    source TEXT NOT NULL,
    file_path TEXT UNIQUE NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    rows_read INT DEFAULT 0,
    rows_written INT DEFAULT 0,
    rows_rejected INT DEFAULT 0,
    attempts INT DEFAULT 0,
    error TEXT,
    created_at TIMESTAMPTZ DEFAULT now(),
    finished_at TIMESTAMPTZ
);

CREATE TABLE flight_positions (
    id BIGSERIAL PRIMARY KEY,
    icao24 TEXT NOT NULL,
    callsign TEXT,
    airline TEXT,
    source TEXT NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    lat DOUBLE PRECISION,
    lon DOUBLE PRECISION,
    altitude_ft INT,
    speed_kmh REAL,
    heading REAL,
    vertical_rate_fpm INT,
    on_ground BOOLEAN,
    squawk TEXT,
    nearest_airport TEXT,
    flight_phase TEXT,
    is_anomaly BOOLEAN DEFAULT FALSE,
    quality_flag TEXT,
    batch_id INT REFERENCES batches(batch_id),
    UNIQUE (icao24, source, observed_at)
);

CREATE TABLE anomalies (
    id SERIAL PRIMARY KEY,
    icao24 TEXT,
    callsign TEXT,
    type TEXT,
    altitude_before_ft INT,
    altitude_after_ft INT,
    detected_at TIMESTAMPTZ,
    batch_id INT
);

CREATE TABLE airport_weather (
    airport TEXT,
    observed_at TIMESTAMPTZ,
    temperature_c REAL,
    wind_kmh REAL,
    gust_kmh REAL,
    PRIMARY KEY (airport, observed_at)
);

CREATE TABLE airports (
    icao_code TEXT PRIMARY KEY,
    name TEXT,
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    country TEXT
);

CREATE TABLE airlines (
    icao_prefix TEXT PRIMARY KEY,
    name TEXT,
    country TEXT
);
-- ---------------------------------------------------------------
-- Indexes (serving side). The map always asks "latest position per plane",
-- "last N positions of one plane" and "newest anomalies".
-- The UNIQUE (icao24, source, observed_at) on flight_positions is what makes
-- the worker's INSERT ... ON CONFLICT DO UPDATE idempotent.
-- ---------------------------------------------------------------
CREATE INDEX IF NOT EXISTS idx_positions_observed    ON flight_positions (observed_at DESC);
CREATE INDEX IF NOT EXISTS idx_positions_icao_time   ON flight_positions (icao24, observed_at DESC);
CREATE INDEX IF NOT EXISTS idx_positions_source_time ON flight_positions (source, observed_at DESC);
CREATE INDEX IF NOT EXISTS idx_anomalies_detected    ON anomalies (detected_at DESC);
CREATE INDEX IF NOT EXISTS idx_anomalies_batch       ON anomalies (batch_id);
CREATE INDEX IF NOT EXISTS idx_batches_status        ON batches (status);
