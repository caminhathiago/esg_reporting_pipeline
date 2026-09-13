CREATE EXTENSION IF NOT EXISTS postgis;

CREATE TABLE IF NOT EXISTS current_addresses (
    address_id      INTEGER PRIMARY KEY,
    street_number   INTEGER,
    street_name     TEXT,
    city            TEXT,
    state           CHAR(2),
    zip             VARCHAR(10),
    latitude        DOUBLE PRECISION,
    longitude       DOUBLE PRECISION,
    geometry        GEOMETRY(Point, 4326),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_current_addresses_geometry
    ON current_addresses
    USING GIST (geometry);


CREATE TABLE IF NOT EXISTS us_states (
    id SERIAL PRIMARY KEY,
    state_code VARCHAR(2) NOT NULL UNIQUE,
    state_name VARCHAR(100) NOT NULL,
    geom geometry(MULTIPOLYGON, 4326) NOT NULL
);

CREATE INDEX IF NOT EXISTS us_states_geom_idx
ON us_states
USING GIST (geom);


CREATE TABLE IF NOT EXISTS climate_risk_zones (
    id SERIAL PRIMARY KEY,

    risk_type VARCHAR(20) NOT NULL,
    status VARCHAR(20) NOT NULL,

    geom GEOMETRY(MULTIPOLYGON, 4326) NOT NULL,

    CONSTRAINT climate_risk_zones_risk_type_check
        CHECK (risk_type IN ('flood', 'heat')),

    CONSTRAINT climate_risk_zones_status_check
        CHECK (status IN ('high', 'moderate', 'low'))
);

CREATE INDEX IF NOT EXISTS climate_risk_zones_geom_idx
ON climate_risk_zones
USING GIST (geom);