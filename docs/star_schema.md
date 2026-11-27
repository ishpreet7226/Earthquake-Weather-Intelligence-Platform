# Gold Layer Star Schema Diagram

The Gold analytical layer (`src/gold.py`) models seismic events as a **Star Schema** in Delta Lake, optimized for BI dashboards and analytical SQL queries.

```mermaid
erDiagram
    DIM_DATE {
        int date_key PK
        date full_date
        int year
        int quarter
        int month
        string month_name
        int day_of_month
        int day_of_week
        string day_name
        boolean is_weekend
    }

    DIM_LOCATION {
        string location_key PK
        double latitude
        double longitude
        string place
        string region
        string hemisphere_ns
        string hemisphere_ew
    }

    DIM_WEATHER {
        string weather_key PK
        string event_id
        timestamp observation_time_utc
        double temperature_c
        double apparent_temperature_c
        double relative_humidity_pct
        double precipitation_mm
        double wind_speed_kmh
        double wind_direction_deg
        double surface_pressure_hpa
        int weather_code
        string weather_condition
        boolean is_snapshot_at_ingestion
        string observation_note
    }

    FACT_EARTHQUAKE {
        string earthquake_key PK
        string event_id
        int date_key FK
        string location_key FK
        string weather_key FK
        double magnitude
        string mag_type
        string magnitude_category
        double depth_km
        string depth_category
        int significance
        int felt_reports
        double cdi
        double mmi
        int tsunami_flag
        string alert_level
        string status
        timestamp event_timestamp_utc
        timestamp updated_timestamp_utc
        timestamp gold_loaded_at_utc
    }

    DIM_DATE ||--o{ FACT_EARTHQUAKE : "date_key"
    DIM_LOCATION ||--o{ FACT_EARTHQUAKE : "location_key"
    DIM_WEATHER ||--o{ FACT_EARTHQUAKE : "weather_key"
```
