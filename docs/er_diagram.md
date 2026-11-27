# Entity-Relationship (ER) Diagram — Normalized 3NF Schema

The relational model in `sql/create_tables.sql` is normalized to **Third Normal Form (3NF)** so that every non-key attribute depends solely on its primary key, eliminating update anomalies and transitive dependencies.

```mermaid
erDiagram
    SEISMIC_NETWORKS {
        varchar network_code PK
        varchar network_name
        varchar agency
    }

    LOCATIONS {
        bigint location_id PK
        decimal latitude
        decimal longitude
        varchar place_description
        varchar region
        char hemisphere_ns
        char hemisphere_ew
    }

    WEATHER_CONDITIONS {
        int weather_code PK
        varchar condition_description
        varchar severity_group
    }

    EARTHQUAKES {
        varchar event_id PK
        bigint location_id FK
        varchar network_code FK
        decimal magnitude
        varchar mag_type
        decimal depth_km
        int significance
        int felt_reports
        decimal cdi
        decimal mmi
        smallint tsunami_flag
        varchar alert_level
        varchar status
        timestamp event_timestamp_utc
        timestamp updated_timestamp_utc
        varchar event_url
    }

    WEATHER_OBSERVATIONS {
        bigint observation_id PK
        varchar event_id FK
        int weather_code FK
        timestamp observation_time_utc
        timestamp fetched_at_utc
        decimal temperature_c
        decimal apparent_temperature_c
        decimal relative_humidity_pct
        decimal precipitation_mm
        decimal wind_speed_kmh
        decimal wind_direction_deg
        decimal surface_pressure_hpa
        boolean is_snapshot_at_ingestion
        varchar observation_note
    }

    SEISMIC_NETWORKS ||--o{ EARTHQUAKES : "reports"
    LOCATIONS ||--o{ EARTHQUAKES : "occurs_at"
    EARTHQUAKES ||--o| WEATHER_OBSERVATIONS : "enriched_with_snapshot"
    WEATHER_CONDITIONS ||--o{ WEATHER_OBSERVATIONS : "classifies"
```
