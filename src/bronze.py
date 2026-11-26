"""Bronze layer: preserve raw USGS and Open-Meteo API responses in Delta Lake.

Each raw JSON file from ``landing_zone/`` is ingested with source metadata,
batch ID, ingestion timestamp, and the raw JSON payload preserved intact.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from src.config import (
    BRONZE_EARTHQUAKES_PATH,
    BRONZE_WEATHER_PATH,
    USGS_LANDING_DIR,
    WEATHER_LANDING_DIR,
)

LOGGER = logging.getLogger("earthquake_weather.bronze")

BRONZE_EARTHQUAKE_SCHEMA = StructType(
    [
        StructField("source", StringType(), False),
        StructField("batch_id", StringType(), False),
        StructField("ingestion_timestamp", StringType(), False),
        StructField("source_file", StringType(), False),
        StructField("event_id", StringType(), True),
        StructField("raw_feature_json", StringType(), False),
    ]
)

BRONZE_WEATHER_SCHEMA = StructType(
    [
        StructField("source", StringType(), False),
        StructField("batch_id", StringType(), False),
        StructField("ingestion_timestamp", StringType(), False),
        StructField("source_file", StringType(), False),
        StructField("event_id", StringType(), True),
        StructField("observation_note", StringType(), True),
        StructField("raw_record_json", StringType(), False),
    ]
)


def _list_json_files(directory: Path) -> list[Path]:
    if not directory.exists():
        return []
    return sorted(p for p in directory.glob("*.json") if p.is_file())


def _extract_bronze_earthquake_rows(files: list[Path]) -> list[tuple[Any, ...]]:
    rows: list[tuple[Any, ...]] = []
    for path in files:
        with path.open("r", encoding="utf-8") as f:
            envelope = json.load(f)
        source = str(envelope.get("source", "usgs_fdsn_geojson"))
        batch_id = str(envelope.get("batch_id", path.stem))
        ingestion_ts = str(envelope.get("ingestion_timestamp", ""))
        features = (envelope.get("payload") or {}).get("features", [])
        for feat in features:
            rows.append(
                (
                    source,
                    batch_id,
                    ingestion_ts,
                    path.name,
                    feat.get("id"),
                    json.dumps(feat, ensure_ascii=False),
                )
            )
    return rows


def _extract_bronze_weather_rows(files: list[Path]) -> list[tuple[Any, ...]]:
    rows: list[tuple[Any, ...]] = []
    for path in files:
        with path.open("r", encoding="utf-8") as f:
            envelope = json.load(f)
        source = str(envelope.get("source", "open_meteo_current_weather"))
        batch_id = str(envelope.get("batch_id", path.stem))
        ingestion_ts = str(envelope.get("ingestion_timestamp", ""))
        note = str(envelope.get("observation_note", ""))
        records = envelope.get("records", [])
        for rec in records:
            rows.append(
                (
                    source,
                    batch_id,
                    ingestion_ts,
                    path.name,
                    rec.get("event_id"),
                    rec.get("observation_note", note),
                    json.dumps(rec, ensure_ascii=False),
                )
            )
    return rows


def build_bronze_earthquakes(
    spark: SparkSession,
    landing_dir: Path = USGS_LANDING_DIR,
    output_path: Path = BRONZE_EARTHQUAKES_PATH,
    mode: str = "overwrite",
) -> int:
    """Ingest raw USGS landing JSON files into the Bronze Delta table."""
    files = _list_json_files(landing_dir)
    if not files:
        LOGGER.warning("No USGS JSON files found in %s", landing_dir)
        return 0

    rows = _extract_bronze_earthquake_rows(files)
    df = spark.createDataFrame(rows, schema=BRONZE_EARTHQUAKE_SCHEMA).withColumn(
        "bronze_loaded_at_utc", F.current_timestamp()
    )
    output_path.parent.mkdir(parents=True, exist_ok=True)
    df.write.format("delta").mode(mode).option("overwriteSchema", "true").save(
        str(output_path)
    )
    count = df.count()
    LOGGER.info("Wrote %d raw earthquake records to Bronze Delta table %s", count, output_path)
    return count


def build_bronze_weather(
    spark: SparkSession,
    landing_dir: Path = WEATHER_LANDING_DIR,
    output_path: Path = BRONZE_WEATHER_PATH,
    mode: str = "overwrite",
) -> int:
    """Ingest raw Open-Meteo landing JSON files into the Bronze Delta table."""
    files = _list_json_files(landing_dir)
    if not files:
        LOGGER.warning("No Open-Meteo JSON files found in %s", landing_dir)
        return 0

    rows = _extract_bronze_weather_rows(files)
    df = spark.createDataFrame(rows, schema=BRONZE_WEATHER_SCHEMA).withColumn(
        "bronze_loaded_at_utc", F.current_timestamp()
    )
    output_path.parent.mkdir(parents=True, exist_ok=True)
    df.write.format("delta").mode(mode).option("overwriteSchema", "true").save(
        str(output_path)
    )
    count = df.count()
    LOGGER.info("Wrote %d raw weather records to Bronze Delta table %s", count, output_path)
    return count


def run_bronze_layer(
    spark: SparkSession,
    usgs_landing_dir: Path = USGS_LANDING_DIR,
    weather_landing_dir: Path = WEATHER_LANDING_DIR,
    bronze_earthquakes_path: Path = BRONZE_EARTHQUAKES_PATH,
    bronze_weather_path: Path = BRONZE_WEATHER_PATH,
) -> dict[str, int]:
    """Execute Bronze layer ingestion for both USGS and Open-Meteo sources."""
    eq_count = build_bronze_earthquakes(
        spark, landing_dir=usgs_landing_dir, output_path=bronze_earthquakes_path
    )
    wx_count = build_bronze_weather(
        spark, landing_dir=weather_landing_dir, output_path=bronze_weather_path
    )
    return {"bronze_earthquakes": eq_count, "bronze_weather": wx_count}
