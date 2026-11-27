-- =============================================================================
-- Analytical Queries for Gold Star Schema
-- Tables: fact_earthquake, dim_date, dim_location, dim_weather
-- =============================================================================

-- 1. Daily Earthquake Frequency and Magnitude Summary
SELECT
    d.full_date,
    d.day_name,
    COUNT(*)                        AS total_earthquakes,
    ROUND(AVG(f.magnitude), 2)      AS avg_magnitude,
    MAX(f.magnitude)                AS max_magnitude,
    ROUND(AVG(f.depth_km), 2)       AS avg_depth_km
FROM fact_earthquake f
JOIN dim_date d ON f.date_key = d.date_key
GROUP BY d.full_date, d.day_name
ORDER BY d.full_date DESC;

-- 2. Magnitude Distribution by Category
SELECT
    f.magnitude_category,
    COUNT(*)                                                AS event_count,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2)      AS pct_of_total,
    ROUND(AVG(f.depth_km), 2)                               AS avg_depth_km,
    SUM(f.tsunami_flag)                                     AS tsunami_alerts
FROM fact_earthquake f
GROUP BY f.magnitude_category
ORDER BY MIN(f.magnitude) DESC;

-- 3. Top 10 Most Seismically Active Regions
SELECT
    l.region,
    COUNT(*)                        AS event_count,
    ROUND(AVG(f.magnitude), 2)      AS avg_magnitude,
    MAX(f.magnitude)                AS max_magnitude,
    SUM(f.felt_reports)             AS total_felt_reports
FROM fact_earthquake f
JOIN dim_location l ON f.location_key = l.location_key
GROUP BY l.region
ORDER BY event_count DESC, max_magnitude DESC
LIMIT 10;

-- 4. Depth Category Breakdown & Tsunami Risk Profile
SELECT
    f.depth_category,
    COUNT(*)                        AS event_count,
    ROUND(MIN(f.depth_km), 2)       AS min_depth_km,
    ROUND(MAX(f.depth_km), 2)       AS max_depth_km,
    ROUND(AVG(f.magnitude), 2)      AS avg_magnitude,
    SUM(f.tsunami_flag)             AS tsunami_flag_count
FROM fact_earthquake f
GROUP BY f.depth_category
ORDER BY avg_magnitude DESC;

-- 5. Regional Ranking by Peak Magnitude (Window Function)
WITH regional_stats AS (
    SELECT
        l.region,
        COUNT(*)                    AS event_count,
        MAX(f.magnitude)            AS peak_magnitude,
        ROUND(AVG(f.magnitude), 2)  AS avg_magnitude
    FROM fact_earthquake f
    JOIN dim_location l ON f.location_key = l.location_key
    GROUP BY l.region
)
SELECT
    DENSE_RANK() OVER (ORDER BY peak_magnitude DESC, event_count DESC) AS severity_rank,
    region,
    event_count,
    peak_magnitude,
    avg_magnitude
FROM regional_stats
ORDER BY severity_rank, region;

-- 6. Significant Earthquakes (M >= 4.5) with Associated Weather Snapshot
-- Note: Open-Meteo weather is an observation-time snapshot, NOT historical event-time weather.
SELECT
    f.event_id,
    f.event_timestamp_utc,
    l.place,
    l.region,
    f.magnitude,
    f.depth_km,
    w.weather_condition,
    w.temperature_c,
    w.wind_speed_kmh,
    w.surface_pressure_hpa,
    w.is_snapshot_at_ingestion
FROM fact_earthquake f
JOIN dim_location l ON f.location_key = l.location_key
JOIN dim_weather w  ON f.weather_key  = w.weather_key
WHERE f.magnitude >= 4.5
ORDER BY f.magnitude DESC, f.event_timestamp_utc DESC;

-- 7. Weather Condition Summary Across Observed Seismic Locations
SELECT
    w.weather_condition,
    COUNT(*)                                AS earthquake_count,
    ROUND(AVG(w.temperature_c), 1)          AS avg_temp_c,
    ROUND(AVG(w.wind_speed_kmh), 1)         AS avg_wind_kmh,
    ROUND(AVG(w.surface_pressure_hpa), 1)   AS avg_pressure_hpa
FROM fact_earthquake f
JOIN dim_weather w ON f.weather_key = w.weather_key
WHERE w.weather_key <> 'UNKNOWN'
GROUP BY w.weather_condition
ORDER BY earthquake_count DESC;

-- 8. Weather Enrichment Coverage Audit
SELECT
    COUNT(*) AS total_earthquakes,
    SUM(CASE WHEN f.weather_key <> 'UNKNOWN' THEN 1 ELSE 0 END) AS with_weather_snapshot,
    ROUND(
        100.0 * SUM(CASE WHEN f.weather_key <> 'UNKNOWN' THEN 1 ELSE 0 END) / COUNT(*),
        2
    ) AS weather_coverage_pct
FROM fact_earthquake f;
