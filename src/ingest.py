"""API ingestion module for USGS Earthquake GeoJSON and Open-Meteo Weather APIs.

Fetches recent earthquake events from the USGS FDSN Event Web Service and
enriches each event's coordinates with a current weather snapshot from
Open-Meteo. Raw JSON payloads are persisted to ``landing_zone/`` with
batch metadata and ingestion timestamps.

Note:
    Open-Meteo ``current`` weather represents a snapshot at API observation /
    ingestion time, NOT historical weather at the exact earthquake event time.
"""

from __future__ import annotations

import argparse
import json
import logging
import random
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import requests

from src.config import (
    DEFAULT_BACKOFF_FACTOR,
    DEFAULT_DAYS_BACK,
    DEFAULT_MAX_EVENTS,
    DEFAULT_MAX_RETRIES,
    DEFAULT_MAX_WEATHER_CALLS,
    DEFAULT_MIN_MAGNITUDE,
    DEFAULT_TIMEOUT_SECONDS,
    OPEN_METEO_API_URL,
    USGS_API_URL,
    USGS_LANDING_DIR,
    WEATHER_LANDING_DIR,
)

LOGGER = logging.getLogger("earthquake_weather.ingest")

RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}


def configure_logging(level: int = logging.INFO) -> None:
    """Configure structured console logging."""
    logging.basicConfig(
        level=level,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%SZ",
    )


def request_with_retry(
    session: requests.Session,
    url: str,
    params: dict[str, Any],
    timeout: int = DEFAULT_TIMEOUT_SECONDS,
    max_retries: int = DEFAULT_MAX_RETRIES,
    backoff_factor: float = DEFAULT_BACKOFF_FACTOR,
) -> dict[str, Any]:
    """Execute an HTTP GET request with timeout and exponential backoff retries.

    Args:
        session: Reusable ``requests.Session`` instance.
        url: Target endpoint URL.
        params: Query parameters.
        timeout: Per-request timeout in seconds.
        max_retries: Maximum number of retry attempts after the initial call.
        backoff_factor: Base multiplier for exponential backoff (seconds).

    Returns:
        Parsed JSON response as a dictionary.

    Raises:
        requests.RequestException: If all attempts fail.
        ValueError: If response body is not valid JSON.
    """
    last_exc: Exception | None = None

    for attempt in range(max_retries + 1):
        try:
            response = session.get(url, params=params, timeout=timeout)
            if response.status_code in RETRYABLE_STATUS_CODES:
                raise requests.HTTPError(
                    f"Retryable HTTP {response.status_code} from {url}",
                    response=response,
                )
            response.raise_for_status()
            return response.json()
        except (requests.RequestException, ValueError) as exc:
            last_exc = exc
            if attempt >= max_retries:
                LOGGER.error(
                    "Request failed permanently after %d attempt(s) for %s: %s",
                    attempt + 1,
                    url,
                    exc,
                )
                raise
            sleep_seconds = backoff_factor * (2**attempt) + random.uniform(0.0, 0.4)
            LOGGER.warning(
                "Attempt %d/%d failed for %s (%s). Retrying in %.2fs...",
                attempt + 1,
                max_retries + 1,
                url,
                exc,
                sleep_seconds,
            )
            time.sleep(sleep_seconds)

    assert last_exc is not None  # pragma: no cover
    raise last_exc


def fetch_usgs_earthquakes(
    session: requests.Session,
    days_back: int = DEFAULT_DAYS_BACK,
    min_magnitude: float = DEFAULT_MIN_MAGNITUDE,
    limit: int = DEFAULT_MAX_EVENTS,
    timeout: int = DEFAULT_TIMEOUT_SECONDS,
    max_retries: int = DEFAULT_MAX_RETRIES,
    backoff_factor: float = DEFAULT_BACKOFF_FACTOR,
) -> dict[str, Any]:
    """Fetch earthquake GeoJSON FeatureCollection from the USGS API."""
    end_dt = datetime.now(timezone.utc)
    start_dt = end_dt - timedelta(days=days_back)

    params = {
        "format": "geojson",
        "starttime": start_dt.strftime("%Y-%m-%dT%H:%M:%S"),
        "endtime": end_dt.strftime("%Y-%m-%dT%H:%M:%S"),
        "minmagnitude": min_magnitude,
        "limit": limit,
        "orderby": "time",
    }
    LOGGER.info(
        "Fetching USGS earthquakes (days_back=%d, min_magnitude=%.1f, limit=%d)",
        days_back,
        min_magnitude,
        limit,
    )
    payload = request_with_retry(
        session=session,
        url=USGS_API_URL,
        params=params,
        timeout=timeout,
        max_retries=max_retries,
        backoff_factor=backoff_factor,
    )
    features = payload.get("features")
    if not isinstance(features, list):
        raise ValueError("Unexpected USGS GeoJSON response: missing 'features' list")

    LOGGER.info("Fetched %d earthquake features from USGS", len(features))
    return payload


def fetch_open_meteo_weather(
    session: requests.Session,
    latitude: float,
    longitude: float,
    event_id: str,
    timeout: int = DEFAULT_TIMEOUT_SECONDS,
    max_retries: int = DEFAULT_MAX_RETRIES,
    backoff_factor: float = DEFAULT_BACKOFF_FACTOR,
) -> dict[str, Any]:
    """Fetch current weather snapshot from Open-Meteo for a coordinate pair."""
    params = {
        "latitude": round(latitude, 4),
        "longitude": round(longitude, 4),
        "current": ",".join(
            [
                "temperature_2m",
                "relative_humidity_2m",
                "apparent_temperature",
                "precipitation",
                "weather_code",
                "wind_speed_10m",
                "wind_direction_10m",
                "surface_pressure",
            ]
        ),
        "timezone": "UTC",
    }
    weather_payload = request_with_retry(
        session=session,
        url=OPEN_METEO_API_URL,
        params=params,
        timeout=timeout,
        max_retries=max_retries,
        backoff_factor=backoff_factor,
    )
    return {
        "event_id": event_id,
        "requested_latitude": latitude,
        "requested_longitude": longitude,
        "fetched_at_utc": datetime.now(timezone.utc).isoformat(),
        "observation_note": (
            "Open-Meteo current weather snapshot at ingestion time, "
            "not historical weather at earthquake event time."
        ),
        "payload": weather_payload,
    }


def save_landing_json(
    data: dict[str, Any],
    output_dir: Path,
    filename: str,
) -> Path:
    """Persist raw JSON payload to the landing zone."""
    output_dir.mkdir(parents=True, exist_ok=True)
    output_path = output_dir / filename
    with output_path.open("w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)
    LOGGER.info("Saved raw JSON to %s", output_path)
    return output_path


def run_ingestion(
    days_back: int = DEFAULT_DAYS_BACK,
    min_magnitude: float = DEFAULT_MIN_MAGNITUDE,
    limit: int = DEFAULT_MAX_EVENTS,
    max_weather_calls: int = DEFAULT_MAX_WEATHER_CALLS,
    timeout: int = DEFAULT_TIMEOUT_SECONDS,
    max_retries: int = DEFAULT_MAX_RETRIES,
    backoff_factor: float = DEFAULT_BACKOFF_FACTOR,
    usgs_dir: Path = USGS_LANDING_DIR,
    weather_dir: Path = WEATHER_LANDING_DIR,
) -> tuple[Path, Path]:
    """Run end-to-end API ingestion for USGS earthquakes and Open-Meteo weather.

    Returns:
        Tuple of ``(usgs_landing_file_path, weather_landing_file_path)``.
    """
    ingestion_ts = datetime.now(timezone.utc)
    batch_id = ingestion_ts.strftime("%Y%m%dT%H%M%SZ")

    with requests.Session() as session:
        session.headers.update({"User-Agent": "EarthquakeWeatherPlatform/1.0"})

        usgs_raw = fetch_usgs_earthquakes(
            session=session,
            days_back=days_back,
            min_magnitude=min_magnitude,
            limit=limit,
            timeout=timeout,
            max_retries=max_retries,
            backoff_factor=backoff_factor,
        )
        usgs_envelope = {
            "source": "usgs_fdsn_geojson",
            "batch_id": batch_id,
            "ingestion_timestamp": ingestion_ts.isoformat(),
            "payload": usgs_raw,
        }
        usgs_path = save_landing_json(
            usgs_envelope, usgs_dir, f"earthquakes_{batch_id}.json"
        )

        features = usgs_raw.get("features", [])
        weather_records: list[dict[str, Any]] = []
        failed_weather_count = 0

        for feature in features[:max_weather_calls]:
            event_id = feature.get("id")
            coords = (feature.get("geometry") or {}).get("coordinates") or []
            if not event_id or len(coords) < 2:
                LOGGER.warning("Skipping weather lookup for malformed feature: %s", event_id)
                continue

            lon, lat = float(coords[0]), float(coords[1])
            try:
                record = fetch_open_meteo_weather(
                    session=session,
                    latitude=lat,
                    longitude=lon,
                    event_id=str(event_id),
                    timeout=timeout,
                    max_retries=max_retries,
                    backoff_factor=backoff_factor,
                )
                weather_records.append(record)
            except (requests.RequestException, ValueError) as exc:
                failed_weather_count += 1
                LOGGER.warning(
                    "Weather fetch failed for event_id=%s (lat=%.4f, lon=%.4f): %s",
                    event_id,
                    lat,
                    lon,
                    exc,
                )

        weather_envelope = {
            "source": "open_meteo_current_weather",
            "batch_id": batch_id,
            "ingestion_timestamp": datetime.now(timezone.utc).isoformat(),
            "observation_note": (
                "Open-Meteo current weather is a snapshot at observation/ingestion time, "
                "not historical weather at the earthquake event time."
            ),
            "record_count": len(weather_records),
            "failed_count": failed_weather_count,
            "records": weather_records,
        }
        weather_path = save_landing_json(
            weather_envelope, weather_dir, f"weather_{batch_id}.json"
        )

    LOGGER.info(
        "Ingestion batch %s complete: %d earthquakes, %d weather snapshots (%d failed)",
        batch_id,
        len(features),
        len(weather_records),
        failed_weather_count,
    )
    return usgs_path, weather_path


def parse_args() -> argparse.Namespace:
    """Parse CLI arguments for ingestion."""
    parser = argparse.ArgumentParser(
        description="Ingest USGS earthquake events and Open-Meteo weather snapshots."
    )
    parser.add_argument("--days-back", type=int, default=DEFAULT_DAYS_BACK)
    parser.add_argument("--min-magnitude", type=float, default=DEFAULT_MIN_MAGNITUDE)
    parser.add_argument("--limit", type=int, default=DEFAULT_MAX_EVENTS)
    parser.add_argument("--max-weather-calls", type=int, default=DEFAULT_MAX_WEATHER_CALLS)
    parser.add_argument("--timeout", type=int, default=DEFAULT_TIMEOUT_SECONDS)
    parser.add_argument("--max-retries", type=int, default=DEFAULT_MAX_RETRIES)
    return parser.parse_args()


if __name__ == "__main__":
    configure_logging()
    args = parse_args()
    run_ingestion(
        days_back=args.days_back,
        min_magnitude=args.min_magnitude,
        limit=args.limit,
        max_weather_calls=args.max_weather_calls,
        timeout=args.timeout,
        max_retries=args.max_retries,
    )
