"""Centralized configuration for the Earthquake & Weather Intelligence Platform."""

from pathlib import Path
import os

PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Storage directories
LANDING_ZONE_DIR = Path(os.getenv("LANDING_ZONE_DIR", PROJECT_ROOT / "landing_zone"))
USGS_LANDING_DIR = LANDING_ZONE_DIR / "usgs"
WEATHER_LANDING_DIR = LANDING_ZONE_DIR / "open_meteo"
SAMPLE_DATA_DIR = LANDING_ZONE_DIR / "sample"

DELTA_BASE_DIR = Path(os.getenv("DELTA_BASE_DIR", PROJECT_ROOT / "data" / "delta"))
BRONZE_DIR = DELTA_BASE_DIR / "bronze"
SILVER_DIR = DELTA_BASE_DIR / "silver"
GOLD_DIR = DELTA_BASE_DIR / "gold"

# Delta table paths
BRONZE_EARTHQUAKES_PATH = BRONZE_DIR / "earthquakes"
BRONZE_WEATHER_PATH = BRONZE_DIR / "weather"

SILVER_EARTHQUAKES_PATH = SILVER_DIR / "earthquakes"
SILVER_EARTHQUAKES_QUARANTINE_PATH = SILVER_DIR / "earthquakes_quarantine"
SILVER_WEATHER_PATH = SILVER_DIR / "weather"

GOLD_FACT_EARTHQUAKE_PATH = GOLD_DIR / "fact_earthquake"
GOLD_DIM_DATE_PATH = GOLD_DIR / "dim_date"
GOLD_DIM_LOCATION_PATH = GOLD_DIR / "dim_location"
GOLD_DIM_WEATHER_PATH = GOLD_DIR / "dim_weather"

# API endpoints
USGS_API_URL = "https://earthquake.usgs.gov/fdsnws/event/1/query"
OPEN_METEO_API_URL = "https://api.open-meteo.com/v1/forecast"

# HTTP & retry settings
DEFAULT_TIMEOUT_SECONDS = 15
DEFAULT_MAX_RETRIES = 3
DEFAULT_BACKOFF_FACTOR = 1.5

# Ingestion defaults
DEFAULT_DAYS_BACK = 7
DEFAULT_MIN_MAGNITUDE = 2.5
DEFAULT_MAX_EVENTS = 100
DEFAULT_MAX_WEATHER_CALLS = 50
