# Earthquake & Weather Intelligence Platform

An end-to-end **Data Engineering Medallion Lakehouse** project that ingests live seismic events from the **USGS FDSN GeoJSON API**, enriches event coordinates with current weather snapshots from the **Open-Meteo API**, processes raw payloads through **Bronze → Silver → Gold** layers using **PySpark** and **Delta Lake**, provides normalized **3NF SQL** and **Star Schema** analytical models, includes runnable **Databricks** notebooks, and serves an interactive **Streamlit + Plotly** dashboard.

---

## Important Data Provenance Note

> **Open-Meteo Weather Snapshot Caveat:**  
> The Open-Meteo `current` weather endpoint returns a **snapshot of meteorological conditions at API observation / ingestion time**, **not** historical weather at the exact earthquake event timestamp. Both `DimWeather` (`is_snapshot_at_ingestion = true`, `observation_note`) and the SQL `weather_observations` table preserve this provenance explicitly so analysts never conflate ingestion-time weather with event-time weather.

---

## Architecture

The platform follows the **Medallion Lakehouse Architecture**:

1. **API Ingestion (`src/ingest.py` → `landing_zone/`):**
   - Queries the USGS FDSN Event Web Service (`format=geojson`) with configurable lookback window, minimum magnitude, and event limit.
   - Queries Open-Meteo `forecast?current=...` for each earthquake's `(latitude, longitude)`.
   - Implements per-request timeouts, exponential backoff retries with jitter for transient HTTP/network failures (`429`, `5xx`, timeouts), structured logging, and raw JSON envelope persistence in `landing_zone/usgs/` and `landing_zone/open_meteo/`.
2. **Bronze Layer (`src/bronze.py` → `data/delta/bronze/`):**
   - Preserves raw USGS GeoJSON features and Open-Meteo records intact alongside `source`, `batch_id`, `ingestion_timestamp`, `source_file`, and `bronze_loaded_at_utc`.
3. **Silver Layer (`src/silver.py` → `data/delta/silver/`):**
   - Uses PySpark `from_json` to flatten nested GeoJSON and weather structures.
   - Validates coordinates (`latitude ∈ [-90, 90]`, `longitude ∈ [-180, 180]`), magnitude (`[-2.0, 10.0]`), depth (`[-10.0, 1000.0]` km), and required IDs/timestamps.
   - Routes invalid records to `silver/earthquakes_quarantine` with a `quarantine_reason` column.
   - Deduplicates earthquakes by USGS `event_id` using a window ordered by `updated_timestamp_utc DESC`, retaining only the latest updated event version.
   - Maps WMO `weather_code` integers to human-readable `weather_condition` labels.
4. **Gold Layer (`src/gold.py` → `data/delta/gold/`):**
   - Builds an analytical **Star Schema** in Delta Lake:
     - `FactEarthquake`
     - `DimDate`
     - `DimLocation`
     - `DimWeather` (including an `"UNKNOWN"` sentinel row for events without weather snapshots)
5. **SQL Warehouse & Analytics (`sql/`):**
   - `sql/create_tables.sql`: Normalized **3NF** relational schema (`seismic_networks`, `locations`, `weather_conditions`, `earthquakes`, `weather_observations`).
   - `sql/staging.sql`: Staging tables and deduplicated `INSERT ... ON CONFLICT` upsert logic.
   - `sql/analytical_queries.sql`: Window-function rankings, magnitude distributions, regional hotspots, depth/tsunami profiles, and weather coverage audits.
6. **Interactive Dashboard (`src/dashboard.py`):**
   - Built with **Streamlit**, **Plotly**, and **deltalake** (`delta-rs`) reading directly from Gold Delta tables.

See detailed diagrams in:
- [Architecture Diagram](docs/architecture.md)
- [3NF Entity-Relationship Diagram](docs/er_diagram.md)
- [Gold Star Schema Diagram](docs/star_schema.md)

---

## Repository Structure

```text
Earthquake-Weather-Intelligence-Platform/
├── databricks/
│   ├── 01_ingest_to_landing.py            # Databricks ingestion notebook
│   └── 02_bronze_silver_gold_pipeline.py  # Databricks Medallion Delta pipeline
├── docs/
│   ├── architecture.md                    # Medallion flow diagram (Mermaid)
│   ├── er_diagram.md                      # 3NF ER diagram (Mermaid)
│   └── star_schema.md                     # Gold Star Schema diagram (Mermaid)
├── landing_zone/
│   ├── sample/                            # Bundled sample USGS & Open-Meteo JSON
│   ├── usgs/                              # Live ingested USGS JSON envelopes
│   └── open_meteo/                        # Live ingested Open-Meteo JSON envelopes
├── sql/
│   ├── create_tables.sql                  # Normalized 3NF DDL
│   ├── staging.sql                        # Staging tables & deduplicated upserts
│   └── analytical_queries.sql             # Analytical SQL queries on Gold schema
├── src/
│   ├── __init__.py
│   ├── config.py                          # Paths, endpoints, and defaults
│   ├── ingest.py                          # USGS & Open-Meteo API ingestion
│   ├── spark_session.py                   # PySpark + Delta Lake session factory
│   ├── bronze.py                          # Bronze Delta table builder
│   ├── silver.py                          # Silver flattening, validation, dedup
│   ├── gold.py                            # Gold Star Schema Delta builder
│   ├── pipeline.py                        # End-to-end local pipeline CLI
│   └── dashboard.py                       # Streamlit + Plotly interactive dashboard
├── tests/
│   ├── test_ingest.py                     # Unit tests for retries & landing storage
│   └── test_pipeline.py                   # Integration tests for Bronze/Silver/Gold
├── pyproject.toml
├── requirements.txt
└── README.md
```

---

## Setup Instructions

### Prerequisites
- **Python 3.10+** (tested on Python 3.13)
- **Java 17** (required locally by PySpark 3.5)

### Local Installation

```bash
git clone https://github.com/ishpreet7226/Earthquake-Weather-Intelligence-Platform.git
cd Earthquake-Weather-Intelligence-Platform

python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
```

---

## Execution Commands

### 1. Run Pipeline with Bundled Sample Data (Offline)
```bash
python3 -m src.pipeline --sample
```

### 2. Run Live API Ingestion Only
```bash
python3 -m src.ingest --days-back 7 --min-magnitude 2.5 --limit 50 --max-weather-calls 30
```

### 3. Run Full Live End-to-End Pipeline (Ingest → Bronze → Silver → Gold)
```bash
python3 -m src.pipeline --days-back 7 --min-magnitude 2.5 --limit 50 --max-weather-calls 30
```

### 4. Launch Interactive Dashboard
```bash
streamlit run src/dashboard.py
```

### 5. Run Automated Tests
```bash
pytest -v
```

---

## Databricks Deployment Path

1. Import `databricks/01_ingest_to_landing.py` and `databricks/02_bronze_silver_gold_pipeline.py` into your Databricks Workspace.
2. Attach a cluster running **Databricks Runtime 14.3 LTS+** (includes Spark 3.5 and Delta Lake natively).
3. Configure the notebook widgets (`landing_base_path`, `delta_base_path`, `catalog_schema`, `days_back`, `min_magnitude`) to point to Unity Catalog Volumes or DBFS.
4. Schedule both notebooks as a multi-task **Databricks Workflow** (`01_ingest_to_landing` → `02_bronze_silver_gold_pipeline`).
