# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - API Ingestion to Landing Zone (USGS & Open-Meteo)
# MAGIC
# MAGIC Fetches earthquake GeoJSON events from the USGS FDSN Event Web Service and
# MAGIC enriches each event's coordinates with a current weather snapshot from
# MAGIC Open-Meteo.
# MAGIC
# MAGIC > **Important:** Open-Meteo `current` weather is a snapshot at API observation /
# MAGIC > ingestion time, **not** historical weather at the exact earthquake event time.

# COMMAND ----------

dbutils.widgets.text("days_back", "7", "Days Back")
dbutils.widgets.text("min_magnitude", "2.5", "Minimum Magnitude")
dbutils.widgets.text("limit", "100", "Max Earthquake Events")
dbutils.widgets.text("max_weather_calls", "50", "Max Open-Meteo Calls")
dbutils.widgets.text(
    "landing_base_path",
    "/dbfs/FileStore/earthquake_weather/landing_zone",
    "Landing Zone Base Path",
)

days_back = int(dbutils.widgets.get("days_back"))
min_magnitude = float(dbutils.widgets.get("min_magnitude"))
limit = int(dbutils.widgets.get("limit"))
max_weather_calls = int(dbutils.widgets.get("max_weather_calls"))
landing_base_path = dbutils.widgets.get("landing_base_path")

# COMMAND ----------

import json
import logging
import random
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
import requests

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("databricks.ingest")

USGS_URL = "https://earthquake.usgs.gov/fdsnws/event/1/query"
OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
RETRYABLE_STATUS = {429, 500, 502, 503, 504}


def request_with_retry(session, url, params, timeout=15, max_retries=3, backoff=1.5):
    for attempt in range(max_retries + 1):
        try:
            resp = session.get(url, params=params, timeout=timeout)
            if resp.status_code in RETRYABLE_STATUS:
                raise requests.HTTPError(f"Retryable status {resp.status_code}", response=resp)
            resp.raise_for_status()
            return resp.json()
        except (requests.RequestException, ValueError) as exc:
            if attempt >= max_retries:
                raise
            wait_s = backoff * (2 ** attempt) + random.uniform(0.0, 0.4)
            logger.warning("Attempt %d failed (%s); retrying in %.2fs", attempt + 1, exc, wait_s)
            time.sleep(wait_s)


# COMMAND ----------

ingestion_ts = datetime.now(timezone.utc)
batch_id = ingestion_ts.strftime("%Y%m%dT%H%M%SZ")
end_dt = ingestion_ts
start_dt = end_dt - timedelta(days=days_back)

usgs_dir = Path(landing_base_path) / "usgs"
weather_dir = Path(landing_base_path) / "open_meteo"
usgs_dir.mkdir(parents=True, exist_ok=True)
weather_dir.mkdir(parents=True, exist_ok=True)

with requests.Session() as session:
    session.headers.update({"User-Agent": "EarthquakeWeatherDatabricks/1.0"})

    usgs_raw = request_with_retry(
        session,
        USGS_URL,
        params={
            "format": "geojson",
            "starttime": start_dt.strftime("%Y-%m-%dT%H:%M:%S"),
            "endtime": end_dt.strftime("%Y-%m-%dT%H:%M:%S"),
            "minmagnitude": min_magnitude,
            "limit": limit,
            "orderby": "time",
        },
    )

    usgs_file = usgs_dir / f"earthquakes_{batch_id}.json"
    usgs_file.write_text(
        json.dumps(
            {
                "source": "usgs_fdsn_geojson",
                "batch_id": batch_id,
                "ingestion_timestamp": ingestion_ts.isoformat(),
                "payload": usgs_raw,
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    logger.info("Saved %d USGS features to %s", len(usgs_raw.get("features", [])), usgs_file)

    weather_records = []
    for feat in usgs_raw.get("features", [])[:max_weather_calls]:
        event_id = feat.get("id")
        coords = (feat.get("geometry") or {}).get("coordinates") or []
        if not event_id or len(coords) < 2:
            continue
        lon, lat = float(coords[0]), float(coords[1])
        try:
            wx = request_with_retry(
                session,
                OPEN_METEO_URL,
                params={
                    "latitude": round(lat, 4),
                    "longitude": round(lon, 4),
                    "current": "temperature_2m,relative_humidity_2m,apparent_temperature,precipitation,weather_code,wind_speed_10m,wind_direction_10m,surface_pressure",
                    "timezone": "UTC",
                },
            )
            weather_records.append(
                {
                    "event_id": event_id,
                    "requested_latitude": lat,
                    "requested_longitude": lon,
                    "fetched_at_utc": datetime.now(timezone.utc).isoformat(),
                    "observation_note": "Open-Meteo current weather snapshot at ingestion time, not historical weather at earthquake event time.",
                    "payload": wx,
                }
            )
        except Exception as exc:
            logger.warning("Weather fetch failed for %s: %s", event_id, exc)

    wx_file = weather_dir / f"weather_{batch_id}.json"
    wx_file.write_text(
        json.dumps(
            {
                "source": "open_meteo_current_weather",
                "batch_id": batch_id,
                "ingestion_timestamp": datetime.now(timezone.utc).isoformat(),
                "observation_note": "Open-Meteo current weather is a snapshot at observation/ingestion time, not historical weather at the earthquake event time.",
                "record_count": len(weather_records),
                "records": weather_records,
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    logger.info("Saved %d Open-Meteo snapshots to %s", len(weather_records), wx_file)
