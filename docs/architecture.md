# Medallion Architecture Overview

```mermaid
flowchart LR
    subgraph Sources["External APIs"]
        USGS["USGS FDSN GeoJSON API"]
        METEO["Open-Meteo Current Weather API"]
    end

    subgraph Landing["Landing Zone (Raw JSON)"]
        LZ_USGS["landing_zone/usgs/*.json"]
        LZ_WX["landing_zone/open_meteo/*.json"]
    end

    subgraph Bronze["Bronze Layer (Delta Lake)"]
        B_EQ["bronze/earthquakes\n(raw_feature_json + batch metadata)"]
        B_WX["bronze/weather\n(raw_record_json + observation_note)"]
    end

    subgraph Silver["Silver Layer (PySpark + Delta Lake)"]
        S_EQ["silver/earthquakes\n(flattened, validated, deduped by event_id)"]
        S_Q["silver/earthquakes_quarantine\n(invalid records + reason)"]
        S_WX["silver/weather\n(flattened, WMO condition mapped)"]
    end

    subgraph Gold["Gold Layer (Star Schema Delta Tables)"]
        F_EQ["FactEarthquake"]
        D_DATE["DimDate"]
        D_LOC["DimLocation"]
        D_WX["DimWeather"]
    end

    subgraph Serving["Consumption"]
        ST["Streamlit + Plotly Dashboard"]
        SQL["Analytical SQL & 3NF Warehouse"]
    end

    USGS -->|src/ingest.py| LZ_USGS
    METEO -->|src/ingest.py| LZ_WX
    LZ_USGS --> B_EQ
    LZ_WX --> B_WX
    B_EQ --> S_EQ
    B_EQ --> S_Q
    B_WX --> S_WX
    S_EQ --> F_EQ
    S_EQ --> D_DATE
    S_EQ --> D_LOC
    S_WX --> D_WX
    D_DATE --> F_EQ
    D_LOC --> F_EQ
    D_WX --> F_EQ
    F_EQ --> ST
    F_EQ --> SQL
```
