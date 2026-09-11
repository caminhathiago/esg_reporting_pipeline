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