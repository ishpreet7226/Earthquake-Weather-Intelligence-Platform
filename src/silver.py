"""Silver layer: flatten, validate, quarantine, and deduplicate Bronze data.

Uses PySpark to parse raw JSON payloads from Bronze Delta tables, enforces
domain-level data quality rules, quarantines invalid records with reasons,
and deduplicates earthquakes by USGS ``event_id`` keeping the latest
``updated`` event version.
"""

from __future__ import annotations

import logging
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from src.config import (
    BRONZE_EARTHQUAKES_PATH,
    BRONZE_WEATHER_PATH,
    SILVER_EARTHQUAKES_PATH,
    SILVER_EARTHQUAKES_QUARANTINE_PATH,
    SILVER_WEATHER_PATH,
)

LOGGER = logging.getLogger("earthquake_weather.silver")

USGS_FEATURE_SCHEMA = StructType(
    [
        StructField("type", StringType(), True),
        StructField("id", StringType(), True),
        StructField(
            "properties",
            StructType(
                [
                    StructField("mag", DoubleType(), True),
                    StructField("place", StringType(), True),
                    StructField("time", LongType(), True),
                    StructField("updated", LongType(), True),
                    StructField("url", StringType(), True),
                    StructField("felt", IntegerType(), True),
                    StructField("cdi", DoubleType(), True),
                    StructField("mmi", DoubleType(), True),
                    StructField("alert", StringType(), True),
                    StructField("status", StringType(), True),
                    StructField("tsunami", IntegerType(), True),
                    StructField("sig", IntegerType(), True),
                    StructField("net", StringType(), True),
                    StructField("code", StringType(), True),
                    StructField("magType", StringType(), True),
                    StructField("type", StringType(), True),
                    StructField("title", StringType(), True),
                ]
            ),
            True,
        ),
        StructField(
            "geometry",
            StructType(
                [
                    StructField("type", StringType(), True),
                    StructField("coordinates", ArrayType(DoubleType()), True),
                ]
            ),
            True,
        ),
    ]
)

OPEN_METEO_RECORD_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("requested_latitude", DoubleType(), True),
        StructField("requested_longitude", DoubleType(), True),
        StructField("fetched_at_utc", StringType(), True),
        StructField("observation_note", StringType(), True),
        StructField(
            "payload",
            StructType(
                [
                    StructField("latitude", DoubleType(), True),
                    StructField("longitude", DoubleType(), True),
                    StructField("timezone", StringType(), True),
                    StructField("elevation", DoubleType(), True),
                    StructField(
                        "current",
                        StructType(
                            [
                                StructField("time", StringType(), True),
                                StructField("temperature_2m", DoubleType(), True),
                                StructField("relative_humidity_2m", DoubleType(), True),
                                StructField("apparent_temperature", DoubleType(), True),
                                StructField("precipitation", DoubleType(), True),
                                StructField("weather_code", IntegerType(), True),
                                StructField("wind_speed_10m", DoubleType(), True),
                                StructField("wind_direction_10m", DoubleType(), True),
                                StructField("surface_pressure", DoubleType(), True),
                            ]
                        ),
                        True,
                    ),
                ]
            ),
            True,
        ),
    ]
)


def _weather_code_to_condition(col: F.Column) -> F.Column:
    """Map WMO weather interpretation codes to readable descriptions."""
    return (
        F.when(col == 0, F.lit("Clear sky"))
        .when(col.isin(1, 2, 3), F.lit("Partly cloudy / Overcast"))
        .when(col.isin(45, 48), F.lit("Fog"))
        .when(col.isin(51, 53, 55, 56, 57), F.lit("Drizzle"))
        .when(col.isin(61, 63, 65, 66, 67), F.lit("Rain"))
        .when(col.isin(71, 73, 75, 77), F.lit("Snow"))
        .when(col.isin(80, 81, 82), F.lit("Rain showers"))
        .when(col.isin(85, 86), F.lit("Snow showers"))
        .when(col.isin(95, 96, 99), F.lit("Thunderstorm"))
        .otherwise(F.lit("Unknown"))
    )


def transform_silver_earthquakes(bronze_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Flatten, validate, quarantine, and deduplicate USGS earthquake records.

    Returns:
        Tuple of ``(valid_deduped_df, quarantined_df)``.
    """
    parsed = bronze_df.withColumn(
        "feature", F.from_json(F.col("raw_feature_json"), USGS_FEATURE_SCHEMA)
    )

    flattened = parsed.select(
        F.coalesce(F.col("feature.id"), F.col("event_id")).alias("event_id"),
        F.col("source"),
        F.col("batch_id"),
        F.col("ingestion_timestamp"),
        F.col("feature.properties.mag").alias("magnitude"),
        F.coalesce(F.col("feature.properties.magType"), F.lit("unknown")).alias("mag_type"),
        F.coalesce(F.col("feature.properties.place"), F.lit("Unknown Location")).alias("place"),
        (F.col("feature.properties.time") / F.lit(1000.0)).cast("timestamp").alias(
            "event_timestamp_utc"
        ),
        (F.col("feature.properties.updated") / F.lit(1000.0)).cast("timestamp").alias(
            "updated_timestamp_utc"
        ),
        F.col("feature.geometry.coordinates").getItem(0).alias("longitude"),
        F.col("feature.geometry.coordinates").getItem(1).alias("latitude"),
        F.col("feature.geometry.coordinates").getItem(2).alias("depth_km"),
        F.coalesce(F.col("feature.properties.felt"), F.lit(0)).alias("felt_reports"),
        F.col("feature.properties.cdi").alias("cdi"),
        F.col("feature.properties.mmi").alias("mmi"),
        F.coalesce(F.col("feature.properties.alert"), F.lit("none")).alias("alert_level"),
        F.coalesce(F.col("feature.properties.status"), F.lit("unknown")).alias("status"),
        F.coalesce(F.col("feature.properties.tsunami"), F.lit(0)).alias("tsunami_flag"),
        F.coalesce(F.col("feature.properties.sig"), F.lit(0)).alias("significance"),
        F.col("feature.properties.net").alias("network"),
        F.col("feature.properties.type").alias("event_type"),
        F.col("feature.properties.url").alias("event_url"),
        F.col("feature.properties.title").alias("title"),
    )

    reasons = F.array_compact(
        F.array(
            F.when(
                F.col("event_id").isNull() | (F.trim(F.col("event_id")) == ""),
                F.lit("missing_event_id"),
            ),
            F.when(
                F.col("latitude").isNull() | ~F.col("latitude").between(-90.0, 90.0),
                F.lit("invalid_latitude"),
            ),
            F.when(
                F.col("longitude").isNull() | ~F.col("longitude").between(-180.0, 180.0),
                F.lit("invalid_longitude"),
            ),
            F.when(
                F.col("magnitude").isNull() | ~F.col("magnitude").between(-2.0, 10.0),
                F.lit("invalid_magnitude"),
            ),
            F.when(
                F.col("depth_km").isNull() | ~F.col("depth_km").between(-10.0, 1000.0),
                F.lit("invalid_depth"),
            ),
            F.when(
                F.col("event_timestamp_utc").isNull(),
                F.lit("missing_event_timestamp"),
            ),
        )
    )

    flagged = flattened.withColumn("quarantine_reasons", reasons)

    quarantined = (
        flagged.filter(F.size("quarantine_reasons") > 0)
        .withColumn("quarantine_reason", F.concat_ws(";", F.col("quarantine_reasons")))
        .drop("quarantine_reasons")
        .withColumn("silver_processed_at_utc", F.current_timestamp())
    )

    valid = flagged.filter(F.size("quarantine_reasons") == 0).drop("quarantine_reasons")

    # Deduplicate by USGS event_id, keeping the latest updated event version.
    dedup_window = Window.partitionBy("event_id").orderBy(
        F.col("updated_timestamp_utc").desc_nulls_last(),
        F.col("ingestion_timestamp").desc_nulls_last(),
        F.col("event_timestamp_utc").desc_nulls_last(),
    )

    deduped = (
        valid.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .withColumn("silver_processed_at_utc", F.current_timestamp())
    )

    return deduped, quarantined


def transform_silver_weather(bronze_weather_df: DataFrame) -> DataFrame:
    """Flatten, validate, and deduplicate Open-Meteo weather snapshots."""
    parsed = bronze_weather_df.withColumn(
        "rec", F.from_json(F.col("raw_record_json"), OPEN_METEO_RECORD_SCHEMA)
    )

    flattened = parsed.select(
        F.coalesce(F.col("rec.event_id"), F.col("event_id")).alias("event_id"),
        F.col("source"),
        F.col("batch_id"),
        F.col("ingestion_timestamp"),
        F.coalesce(
            F.col("rec.requested_latitude"), F.col("rec.payload.latitude")
        ).alias("latitude"),
        F.coalesce(
            F.col("rec.requested_longitude"), F.col("rec.payload.longitude")
        ).alias("longitude"),
        F.col("rec.payload.elevation").alias("elevation_m"),
        F.to_timestamp(F.col("rec.payload.current.time")).alias("observation_time_utc"),
        F.to_timestamp(F.col("rec.fetched_at_utc")).alias("fetched_at_utc"),
        F.col("rec.payload.current.temperature_2m").alias("temperature_c"),
        F.col("rec.payload.current.apparent_temperature").alias("apparent_temperature_c"),
        F.col("rec.payload.current.relative_humidity_2m").alias("relative_humidity_pct"),
        F.col("rec.payload.current.precipitation").alias("precipitation_mm"),
        F.col("rec.payload.current.wind_speed_10m").alias("wind_speed_kmh"),
        F.col("rec.payload.current.wind_direction_10m").alias("wind_direction_deg"),
        F.col("rec.payload.current.surface_pressure").alias("surface_pressure_hpa"),
        F.col("rec.payload.current.weather_code").alias("weather_code"),
        _weather_code_to_condition(F.col("rec.payload.current.weather_code")).alias(
            "weather_condition"
        ),
        F.lit(True).alias("is_snapshot_at_ingestion"),
        F.coalesce(F.col("rec.observation_note"), F.col("observation_note")).alias(
            "observation_note"
        ),
    ).filter(
        F.col("event_id").isNotNull()
        & F.col("latitude").between(-90.0, 90.0)
        & F.col("longitude").between(-180.0, 180.0)
    )

    dedup_window = Window.partitionBy("event_id").orderBy(
        F.col("fetched_at_utc").desc_nulls_last(),
        F.col("ingestion_timestamp").desc_nulls_last(),
    )

    return (
        flattened.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .withColumn("silver_processed_at_utc", F.current_timestamp())
    )


def run_silver_layer(
    spark: SparkSession,
    bronze_earthquakes_path: Path = BRONZE_EARTHQUAKES_PATH,
    bronze_weather_path: Path = BRONZE_WEATHER_PATH,
    silver_earthquakes_path: Path = SILVER_EARTHQUAKES_PATH,
    silver_quarantine_path: Path = SILVER_EARTHQUAKES_QUARANTINE_PATH,
    silver_weather_path: Path = SILVER_WEATHER_PATH,
) -> dict[str, int]:
    """Execute Silver layer transformations and write Delta tables."""
    bronze_eq = spark.read.format("delta").load(str(bronze_earthquakes_path))
    valid_eq, quarantined_eq = transform_silver_earthquakes(bronze_eq)

    silver_earthquakes_path.parent.mkdir(parents=True, exist_ok=True)
    valid_eq.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).save(str(silver_earthquakes_path))
    quarantined_eq.write.format("delta").mode("overwrite").option(
        "overwriteSchema", "true"
    ).save(str(silver_quarantine_path))

    valid_count = valid_eq.count()
    quarantine_count = quarantined_eq.count()
    LOGGER.info(
        "Silver earthquakes: %d valid deduplicated, %d quarantined",
        valid_count,
        quarantine_count,
    )

    weather_count = 0
    if bronze_weather_path.exists():
        bronze_wx = spark.read.format("delta").load(str(bronze_weather_path))
        silver_wx = transform_silver_weather(bronze_wx)
        silver_wx.write.format("delta").mode("overwrite").option(
            "overwriteSchema", "true"
        ).save(str(silver_weather_path))
        weather_count = silver_wx.count()
        LOGGER.info("Silver weather: %d deduplicated snapshots", weather_count)

    return {
        "silver_earthquakes": valid_count,
        "silver_earthquakes_quarantine": quarantine_count,
        "silver_weather": weather_count,
    }
