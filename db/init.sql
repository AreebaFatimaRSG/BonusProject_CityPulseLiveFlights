CREATE TABLE IF NOT EXISTS batches (
    batch_id    SERIAL PRIMARY KEY,
    source      TEXT NOT NULL,
    file_path   TEXT NOT NULL,
    status      TEXT NOT NULL DEFAULT 'pending'
                CHECK (status IN ('pending','processing','done','failed')),
    attempts    INT NOT NULL DEFAULT 0,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at TIMESTAMPTZ
);
CREATE TABLE IF NOT EXISTS airports (
    icao  TEXT PRIMARY KEY,
    name  TEXT NOT NULL,
    city  TEXT NOT NULL,
    lat   DOUBLE PRECISION NOT NULL,
    lon   DOUBLE PRECISION NOT NULL
);

CREATE TABLE IF NOT EXISTS flights (
    icao24          TEXT NOT NULL,
    observed_at     TIMESTAMPTZ NOT NULL,
    callsign        TEXT,
    origin_country  TEXT,
    lat             DOUBLE PRECISION NOT NULL,
    lon             DOUBLE PRECISION NOT NULL,
    altitude_m      DOUBLE PRECISION,
    altitude_ft     DOUBLE PRECISION,
    altitude_band   TEXT,
    speed_kmh       DOUBLE PRECISION,
    heading_deg     DOUBLE PRECISION,
    heading_compass TEXT,
    on_ground       BOOLEAN,
    nearest_airport TEXT,
    airport_km      DOUBLE PRECISION,
    batch_id        INT,
    PRIMARY KEY (icao24, observed_at)
);

CREATE TABLE IF NOT EXISTS weather (
    airport_icao  TEXT NOT NULL,
    observed_at   TIMESTAMPTZ NOT NULL,
    temperature_c DOUBLE PRECISION,
    wind_kmh      DOUBLE PRECISION,
    cloud_pct     DOUBLE PRECISION,
    batch_id      INT,
    PRIMARY KEY (airport_icao, observed_at)
);