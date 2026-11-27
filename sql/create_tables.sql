-- =============================================================================
-- Earthquake & Weather Intelligence Platform
-- Normalized 3NF Relational Schema (OLTP / Warehouse Core)
-- Target: ANSI SQL / PostgreSQL-compatible
-- =============================================================================

CREATE TABLE IF NOT EXISTS seismic_networks (
    network_code        VARCHAR(16) PRIMARY KEY,
    network_name        VARCHAR(128) NOT NULL,
    agency              VARCHAR(128)
);

CREATE TABLE IF NOT EXISTS locations (
    location_id         BIGINT PRIMARY KEY,
    latitude            DECIMAL(9, 4) NOT NULL CHECK (latitude BETWEEN -90.0 AND 90.0),
    longitude           DECIMAL(9, 4) NOT NULL CHECK (longitude BETWEEN -180.0 AND 180.0),
    place_description   VARCHAR(255) NOT NULL,
    region              VARCHAR(128) NOT NULL,
    hemisphere_ns       CHAR(1) NOT NULL CHECK (hemisphere_ns IN ('N', 'S')),
    hemisphere_ew       CHAR(1) NOT NULL CHECK (hemisphere_ew IN ('E', 'W')),
    CONSTRAINT uq_location_coords_place UNIQUE (latitude, longitude, place_description)
);

CREATE TABLE IF NOT EXISTS weather_conditions (
    weather_code            INT PRIMARY KEY,
    condition_description   VARCHAR(128) NOT NULL,
    severity_group          VARCHAR(32) NOT NULL
);

CREATE TABLE IF NOT EXISTS earthquakes (
    event_id                VARCHAR(64) PRIMARY KEY,
    location_id             BIGINT NOT NULL REFERENCES locations(location_id),
    network_code            VARCHAR(16) REFERENCES seismic_networks(network_code),
    magnitude               DECIMAL(4, 2) NOT NULL CHECK (magnitude BETWEEN -2.0 AND 10.0),
    mag_type                VARCHAR(16) NOT NULL,
    depth_km                DECIMAL(7, 2) NOT NULL CHECK (depth_km BETWEEN -10.0 AND 1000.0),
    significance            INT NOT NULL DEFAULT 0,
    felt_reports            INT NOT NULL DEFAULT 0,
    cdi                     DECIMAL(4, 2),
    mmi                     DECIMAL(4, 2),
    tsunami_flag            SMALLINT NOT NULL DEFAULT 0 CHECK (tsunami_flag IN (0, 1)),
    alert_level             VARCHAR(16) NOT NULL DEFAULT 'none',
    status                  VARCHAR(32) NOT NULL DEFAULT 'unknown',
    event_timestamp_utc     TIMESTAMP NOT NULL,
    updated_timestamp_utc   TIMESTAMP NOT NULL,
    event_url               VARCHAR(512)
);

CREATE TABLE IF NOT EXISTS weather_observations (
    observation_id          BIGINT PRIMARY KEY,
    event_id                VARCHAR(64) NOT NULL REFERENCES earthquakes(event_id),
    weather_code            INT REFERENCES weather_conditions(weather_code),
    observation_time_utc    TIMESTAMP,
    fetched_at_utc          TIMESTAMP NOT NULL,
    temperature_c           DECIMAL(5, 2),
    apparent_temperature_c  DECIMAL(5, 2),
    relative_humidity_pct   DECIMAL(5, 2) CHECK (relative_humidity_pct BETWEEN 0 AND 100),
    precipitation_mm        DECIMAL(6, 2) CHECK (precipitation_mm >= 0),
    wind_speed_kmh          DECIMAL(6, 2) CHECK (wind_speed_kmh >= 0),
    wind_direction_deg      DECIMAL(5, 2) CHECK (wind_direction_deg BETWEEN 0 AND 360),
    surface_pressure_hpa    DECIMAL(7, 2),
    -- Explicit provenance: Open-Meteo current weather is a snapshot at ingestion time,
    -- NOT historical weather at the earthquake event time.
    is_snapshot_at_ingestion BOOLEAN NOT NULL DEFAULT TRUE,
    observation_note        VARCHAR(512),
    CONSTRAINT uq_weather_event UNIQUE (event_id)
);

CREATE INDEX IF NOT EXISTS idx_earthquakes_event_ts ON earthquakes(event_timestamp_utc);
CREATE INDEX IF NOT EXISTS idx_earthquakes_magnitude ON earthquakes(magnitude);
CREATE INDEX IF NOT EXISTS idx_earthquakes_location ON earthquakes(location_id);
CREATE INDEX IF NOT EXISTS idx_weather_obs_event ON weather_observations(event_id);
