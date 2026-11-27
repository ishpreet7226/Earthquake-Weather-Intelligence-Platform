-- =============================================================================
-- Staging Tables & Deduplicated Upsert / Load SQL
-- =============================================================================

CREATE TABLE IF NOT EXISTS stg_usgs_earthquakes (
    batch_id                VARCHAR(32) NOT NULL,
    ingestion_timestamp     TIMESTAMP NOT NULL,
    event_id                VARCHAR(64),
    magnitude               DECIMAL(4, 2),
    mag_type                VARCHAR(16),
    place                   VARCHAR(255),
    latitude                DECIMAL(9, 4),
    longitude               DECIMAL(9, 4),
    depth_km                DECIMAL(7, 2),
    felt_reports            INT,
    cdi                     DECIMAL(4, 2),
    mmi                     DECIMAL(4, 2),
    alert_level             VARCHAR(16),
    status                  VARCHAR(32),
    tsunami_flag            SMALLINT,
    significance            INT,
    network_code            VARCHAR(16),
    event_timestamp_utc     TIMESTAMP,
    updated_timestamp_utc   TIMESTAMP,
    event_url               VARCHAR(512)
);

CREATE TABLE IF NOT EXISTS stg_open_meteo_weather (
    batch_id                VARCHAR(32) NOT NULL,
    ingestion_timestamp     TIMESTAMP NOT NULL,
    event_id                VARCHAR(64),
    latitude                DECIMAL(9, 4),
    longitude               DECIMAL(9, 4),
    observation_time_utc    TIMESTAMP,
    fetched_at_utc          TIMESTAMP,
    temperature_c           DECIMAL(5, 2),
    apparent_temperature_c  DECIMAL(5, 2),
    relative_humidity_pct   DECIMAL(5, 2),
    precipitation_mm        DECIMAL(6, 2),
    wind_speed_kmh          DECIMAL(6, 2),
    wind_direction_deg      DECIMAL(5, 2),
    surface_pressure_hpa    DECIMAL(7, 2),
    weather_code            INT,
    observation_note        VARCHAR(512)
);

-- -----------------------------------------------------------------------------
-- 1. Seed / Upsert reference weather_conditions lookup
-- -----------------------------------------------------------------------------
INSERT INTO weather_conditions (weather_code, condition_description, severity_group)
VALUES
    (0,  'Clear sky',                'Clear'),
    (1,  'Mainly clear',             'Cloudy'),
    (2,  'Partly cloudy',            'Cloudy'),
    (3,  'Overcast',                 'Cloudy'),
    (45, 'Fog',                      'Fog'),
    (48, 'Depositing rime fog',      'Fog'),
    (51, 'Light drizzle',            'Precipitation'),
    (61, 'Slight rain',              'Precipitation'),
    (63, 'Moderate rain',            'Precipitation'),
    (65, 'Heavy rain',               'Severe'),
    (71, 'Slight snow fall',         'Precipitation'),
    (80, 'Slight rain showers',      'Precipitation'),
    (95, 'Thunderstorm',             'Severe')
ON CONFLICT (weather_code) DO NOTHING;

-- -----------------------------------------------------------------------------
-- 2. Populate seismic_networks from staging
-- -----------------------------------------------------------------------------
INSERT INTO seismic_networks (network_code, network_name, agency)
SELECT DISTINCT
    COALESCE(network_code, 'unknown') AS network_code,
    UPPER(COALESCE(network_code, 'unknown')) || ' Seismic Network' AS network_name,
    'USGS / Partner Network' AS agency
FROM stg_usgs_earthquakes
WHERE network_code IS NOT NULL
ON CONFLICT (network_code) DO NOTHING;

-- -----------------------------------------------------------------------------
-- 3. Populate locations from valid staging records
-- -----------------------------------------------------------------------------
INSERT INTO locations (
    location_id,
    latitude,
    longitude,
    place_description,
    region,
    hemisphere_ns,
    hemisphere_ew
)
SELECT DISTINCT
    ABS(HASHTEXT(ROUND(latitude, 4)::TEXT || '|' || ROUND(longitude, 4)::TEXT || '|' || COALESCE(place, 'Unknown'))) AS location_id,
    ROUND(latitude, 4) AS latitude,
    ROUND(longitude, 4) AS longitude,
    COALESCE(place, 'Unknown Location') AS place_description,
    CASE
        WHEN POSITION(',' IN COALESCE(place, '')) > 0
            THEN TRIM(SPLIT_PART(place, ',', 2))
        ELSE COALESCE(place, 'Unknown')
    END AS region,
    CASE WHEN latitude >= 0 THEN 'N' ELSE 'S' END AS hemisphere_ns,
    CASE WHEN longitude >= 0 THEN 'E' ELSE 'W' END AS hemisphere_ew
FROM stg_usgs_earthquakes
WHERE event_id IS NOT NULL
  AND latitude BETWEEN -90.0 AND 90.0
  AND longitude BETWEEN -180.0 AND 180.0
ON CONFLICT (latitude, longitude, place_description) DO NOTHING;

-- -----------------------------------------------------------------------------
-- 4. Deduplicate staging earthquakes by event_id (keep latest updated_timestamp_utc)
--    and upsert into 3NF earthquakes table
-- -----------------------------------------------------------------------------
WITH ranked_earthquakes AS (
    SELECT
        s.*,
        ROW_NUMBER() OVER (
            PARTITION BY s.event_id
            ORDER BY s.updated_timestamp_utc DESC, s.ingestion_timestamp DESC
        ) AS rn
    FROM stg_usgs_earthquakes s
    WHERE s.event_id IS NOT NULL
      AND s.latitude BETWEEN -90.0 AND 90.0
      AND s.longitude BETWEEN -180.0 AND 180.0
      AND s.magnitude BETWEEN -2.0 AND 10.0
      AND s.depth_km BETWEEN -10.0 AND 1000.0
      AND s.event_timestamp_utc IS NOT NULL
)
INSERT INTO earthquakes (
    event_id,
    location_id,
    network_code,
    magnitude,
    mag_type,
    depth_km,
    significance,
    felt_reports,
    cdi,
    mmi,
    tsunami_flag,
    alert_level,
    status,
    event_timestamp_utc,
    updated_timestamp_utc,
    event_url
)
SELECT
    r.event_id,
    l.location_id,
    r.network_code,
    r.magnitude,
    COALESCE(r.mag_type, 'unknown'),
    r.depth_km,
    COALESCE(r.significance, 0),
    COALESCE(r.felt_reports, 0),
    r.cdi,
    r.mmi,
    COALESCE(r.tsunami_flag, 0),
    COALESCE(r.alert_level, 'none'),
    COALESCE(r.status, 'unknown'),
    r.event_timestamp_utc,
    COALESCE(r.updated_timestamp_utc, r.event_timestamp_utc),
    r.event_url
FROM ranked_earthquakes r
JOIN locations l
  ON ROUND(r.latitude, 4) = l.latitude
 AND ROUND(r.longitude, 4) = l.longitude
 AND COALESCE(r.place, 'Unknown Location') = l.place_description
WHERE r.rn = 1
ON CONFLICT (event_id) DO UPDATE SET
    magnitude             = EXCLUDED.magnitude,
    depth_km              = EXCLUDED.depth_km,
    significance          = EXCLUDED.significance,
    felt_reports          = EXCLUDED.felt_reports,
    alert_level           = EXCLUDED.alert_level,
    status                = EXCLUDED.status,
    updated_timestamp_utc = EXCLUDED.updated_timestamp_utc
WHERE EXCLUDED.updated_timestamp_utc >= earthquakes.updated_timestamp_utc;

-- -----------------------------------------------------------------------------
-- 5. Deduplicate and upsert Open-Meteo weather snapshots
-- -----------------------------------------------------------------------------
WITH ranked_weather AS (
    SELECT
        w.*,
        ROW_NUMBER() OVER (
            PARTITION BY w.event_id
            ORDER BY w.fetched_at_utc DESC, w.ingestion_timestamp DESC
        ) AS rn
    FROM stg_open_meteo_weather w
    WHERE w.event_id IS NOT NULL
)
INSERT INTO weather_observations (
    observation_id,
    event_id,
    weather_code,
    observation_time_utc,
    fetched_at_utc,
    temperature_c,
    apparent_temperature_c,
    relative_humidity_pct,
    precipitation_mm,
    wind_speed_kmh,
    wind_direction_deg,
    surface_pressure_hpa,
    is_snapshot_at_ingestion,
    observation_note
)
SELECT
    ABS(HASHTEXT(r.event_id || '|' || COALESCE(r.fetched_at_utc::TEXT, ''))) AS observation_id,
    r.event_id,
    r.weather_code,
    r.observation_time_utc,
    r.fetched_at_utc,
    r.temperature_c,
    r.apparent_temperature_c,
    r.relative_humidity_pct,
    r.precipitation_mm,
    r.wind_speed_kmh,
    r.wind_direction_deg,
    r.surface_pressure_hpa,
    TRUE,
    COALESCE(
        r.observation_note,
        'Open-Meteo current weather snapshot at ingestion time, not historical weather at event time.'
    )
FROM ranked_weather r
JOIN earthquakes e ON r.event_id = e.event_id
WHERE r.rn = 1
ON CONFLICT (event_id) DO UPDATE SET
    weather_code           = EXCLUDED.weather_code,
    observation_time_utc   = EXCLUDED.observation_time_utc,
    fetched_at_utc         = EXCLUDED.fetched_at_utc,
    temperature_c          = EXCLUDED.temperature_c,
    relative_humidity_pct  = EXCLUDED.relative_humidity_pct,
    precipitation_mm       = EXCLUDED.precipitation_mm,
    wind_speed_kmh         = EXCLUDED.wind_speed_kmh,
    surface_pressure_hpa   = EXCLUDED.surface_pressure_hpa;
