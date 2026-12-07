
-- 1. Table des stations meteorologiques

CREATE TABLE IF NOT EXISTS stations (
    station_id VARCHAR(20) PRIMARY KEY,
    city VARCHAR(100) NOT NULL,
    country VARCHAR(100) NOT NULL,
    latitude DOUBLE PRECISION NOT NULL,
    longitude DOUBLE PRECISION NOT NULL,

    CHECK (latitude BETWEEN -90 AND 90),
    CHECK (longitude BETWEEN -180 AND 180)
);


-- 2. Table des mesures meteorologiques

CREATE TABLE IF NOT EXISTS weather_measurements (
    station_id VARCHAR(20) NOT NULL,
    observed_at TIMESTAMPTZ NOT NULL,
    interval_seconds INTEGER NOT NULL,
    temperature DOUBLE PRECISION NOT NULL,
    humidity DOUBLE PRECISION NOT NULL,
    wind_speed DOUBLE PRECISION NOT NULL,
    precipitation DOUBLE PRECISION NOT NULL,
    surface_pressure DOUBLE PRECISION NOT NULL,
    source VARCHAR(20) NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    PRIMARY KEY (
        station_id,
        observed_at,
        interval_seconds
    ),

    FOREIGN KEY (station_id)
        REFERENCES stations(station_id),

    CHECK (humidity BETWEEN 0 AND 100),
    CHECK (wind_speed >= 0),
    CHECK (precipitation >= 0),
    CHECK (surface_pressure > 0),
    CHECK (interval_seconds IN (900, 3600)),
    CHECK (source IN ('batch', 'streaming'))
);


-- 3. Table des rejets Batch

CREATE TABLE IF NOT EXISTS batch_rejects (
    reject_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    raw_data JSONB NOT NULL,
    reason TEXT NOT NULL,
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);


-- 4. Protection contre les rejets dupliques

CREATE UNIQUE INDEX IF NOT EXISTS idx_batch_rejects_unique
ON batch_rejects (
    md5(raw_data::text),
    md5(reason)
);


-- 5. Initialisation des stations meteorologiques

INSERT INTO stations (
    station_id,
    city,
    country,
    latitude,
    longitude
)
VALUES
    ('LILLE', 'Lille', 'France', 50.6292, 3.0573),
    ('PARIS', 'Paris', 'France', 48.8566, 2.3522),
    ('LOME', 'Lomé', 'Togo', 6.1375, 1.2123),
    ('TORONTO', 'Toronto', 'Canada', 43.6532, -79.3832)

ON CONFLICT (station_id) DO NOTHING;
