"""Gold layer: analytical Star Schema built with Delta Lake.

Produces:
- ``DimDate``
- ``DimLocation``
- ``DimWeather``
- ``FactEarthquake``
"""

from __future__ import annotations

import logging
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.config import (
    GOLD_DIM_DATE_PATH,
    GOLD_DIM_LOCATION_PATH,
    GOLD_DIM_WEATHER_PATH,
    GOLD_FACT_EARTHQUAKE_PATH,
    SILVER_EARTHQUAKES_PATH,
    SILVER_WEATHER_PATH,
)

LOGGER = logging.getLogger("earthquake_weather.gold")


def build_dim_date(silver_eq_df: DataFrame) -> DataFrame:
    """Build DimDate from earthquake event timestamps."""
    dates = silver_eq_df.select(
        F.to_date("event_timestamp_utc").alias("full_date")
    ).distinct()

    return dates.select(
        F.date_format("full_date", "yyyyMMdd").cast("int").alias("date_key"),
        F.col("full_date"),
        F.year("full_date").alias("year"),
        F.quarter("full_date").alias("quarter"),
        F.month("full_date").alias("month"),
        F.date_format("full_date", "MMMM").alias("month_name"),
        F.dayofmonth("full_date").alias("day_of_month"),
        F.dayofweek("full_date").alias("day_of_week"),
        F.date_format("full_date", "EEEE").alias("day_name"),
        F.dayofweek("full_date").isin(1, 7).alias("is_weekend"),
    )


def build_dim_location(silver_eq_df: DataFrame) -> DataFrame:
    """Build DimLocation with parsed region and deterministic surrogate key."""
    locs = silver_eq_df.select(
        F.round("latitude", 4).alias("latitude"),
        F.round("longitude", 4).alias("longitude"),
        F.col("place"),
    ).distinct()

    region_col = F.when(
        F.col("place").contains(","),
        F.trim(F.element_at(F.split(F.col("place"), ","), -1)),
    ).otherwise(F.col("place"))

    return locs.select(
        F.sha2(
            F.concat_ws(
                "|",
                F.col("latitude").cast("string"),
                F.col("longitude").cast("string"),
                F.col("place"),
            ),
            256,
        ).alias("location_key"),
        F.col("latitude"),
        F.col("longitude"),
        F.col("place"),
        region_col.alias("region"),
        F.when(F.col("latitude") >= 0, F.lit("N")).otherwise(F.lit("S")).alias("hemisphere_ns"),
        F.when(F.col("longitude") >= 0, F.lit("E")).otherwise(F.lit("W")).alias("hemisphere_ew"),
    )


def build_dim_weather(
    spark: SparkSession, silver_wx_df: DataFrame | None
) -> DataFrame:
    """Build DimWeather including a sentinel 'UNKNOWN' row for unmatched events."""
    unknown_schema = StructType(
        [
            StructField("weather_key", StringType(), False),
            StructField("event_id", StringType(), True),
            StructField("observation_time_utc", TimestampType(), True),
            StructField("temperature_c", DoubleType(), True),
            StructField("apparent_temperature_c", DoubleType(), True),
            StructField("relative_humidity_pct", DoubleType(), True),
            StructField("precipitation_mm", DoubleType(), True),
            StructField("wind_speed_kmh", DoubleType(), True),
            StructField("wind_direction_deg", DoubleType(), True),
            StructField("surface_pressure_hpa", DoubleType(), True),
            StructField("weather_code", IntegerType(), True),
            StructField("weather_condition", StringType(), False),
            StructField("is_snapshot_at_ingestion", BooleanType(), False),
            StructField("observation_note", StringType(), True),
        ]
    )

    unknown_row = spark.createDataFrame(
        [
            (
                "UNKNOWN",
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                "No Weather Observation",
                False,
                "Sentinel row for earthquakes without an Open-Meteo snapshot.",
            )
        ],
        schema=unknown_schema,
    )

    if silver_wx_df is None:
        return unknown_row

    dim_wx = silver_wx_df.select(
        F.sha2(
            F.concat_ws(
                "|",
                F.col("event_id"),
                F.coalesce(F.col("observation_time_utc").cast("string"), F.lit("unknown")),
            ),
            256,
        ).alias("weather_key"),
        F.col("event_id"),
        F.col("observation_time_utc"),
        F.col("temperature_c"),
        F.col("apparent_temperature_c"),
        F.col("relative_humidity_pct"),
        F.col("precipitation_mm"),
        F.col("wind_speed_kmh"),
        F.col("wind_direction_deg"),
        F.col("surface_pressure_hpa"),
        F.col("weather_code"),
        F.col("weather_condition"),
        F.col("is_snapshot_at_ingestion"),
        F.col("observation_note"),
    )
    return dim_wx.unionByName(unknown_row)


def build_fact_earthquake(
    silver_eq_df: DataFrame,
    dim_location_df: DataFrame,
    dim_weather_df: DataFrame,
) -> DataFrame:
    """Build FactEarthquake joining dimension surrogate keys."""
    eq_prepared = (
        silver_eq_df.withColumn("date_key", F.date_format("event_timestamp_utc", "yyyyMMdd").cast("int"))
        .withColumn("lat_round", F.round("latitude", 4))
        .withColumn("lon_round", F.round("longitude", 4))
    )

    loc_lookup = dim_location_df.select(
        F.col("location_key"),
        F.col("latitude").alias("loc_lat"),
        F.col("longitude").alias("loc_lon"),
        F.col("place").alias("loc_place"),
    )

    wx_lookup = dim_weather_df.filter(F.col("event_id").isNotNull()).select(
        F.col("event_id").alias("wx_event_id"),
        F.col("weather_key"),
    )

    joined = eq_prepared.join(
        loc_lookup,
        (eq_prepared["lat_round"] == loc_lookup["loc_lat"])
        & (eq_prepared["lon_round"] == loc_lookup["loc_lon"])
        & (eq_prepared["place"] == loc_lookup["loc_place"]),
        "left",
    ).join(
        wx_lookup,
        eq_prepared["event_id"] == wx_lookup["wx_event_id"],
        "left",
    )

    mag_category = (
        F.when(F.col("magnitude") < 2.0, F.lit("Micro"))
        .when(F.col("magnitude") < 4.0, F.lit("Minor"))
        .when(F.col("magnitude") < 5.0, F.lit("Light"))
        .when(F.col("magnitude") < 6.0, F.lit("Moderate"))
        .when(F.col("magnitude") < 7.0, F.lit("Strong"))
        .when(F.col("magnitude") < 8.0, F.lit("Major"))
        .otherwise(F.lit("Great"))
    )

    depth_category = (
        F.when(F.col("depth_km") < 70.0, F.lit("Shallow"))
        .when(F.col("depth_km") <= 300.0, F.lit("Intermediate"))
        .otherwise(F.lit("Deep"))
    )

    return joined.select(
        F.sha2(F.col("event_id"), 256).alias("earthquake_key"),
        F.col("event_id"),
        F.col("date_key"),
        F.col("location_key"),
        F.coalesce(F.col("weather_key"), F.lit("UNKNOWN")).alias("weather_key"),
        F.col("magnitude"),
        F.col("mag_type"),
        mag_category.alias("magnitude_category"),
        F.col("depth_km"),
        depth_category.alias("depth_category"),
        F.col("significance"),
        F.col("felt_reports"),
        F.col("cdi"),
        F.col("mmi"),
        F.col("tsunami_flag"),
        F.col("alert_level"),
        F.col("status"),
        F.col("event_timestamp_utc"),
        F.col("updated_timestamp_utc"),
        F.current_timestamp().alias("gold_loaded_at_utc"),
    )


def run_gold_layer(
    spark: SparkSession,
    silver_earthquakes_path: Path = SILVER_EARTHQUAKES_PATH,
    silver_weather_path: Path = SILVER_WEATHER_PATH,
    dim_date_path: Path = GOLD_DIM_DATE_PATH,
    dim_location_path: Path = GOLD_DIM_LOCATION_PATH,
    dim_weather_path: Path = GOLD_DIM_WEATHER_PATH,
    fact_earthquake_path: Path = GOLD_FACT_EARTHQUAKE_PATH,
) -> dict[str, int]:
    """Execute Gold layer Star Schema build and persist Delta tables."""
    silver_eq = spark.read.format("delta").load(str(silver_earthquakes_path))
    silver_wx = (
        spark.read.format("delta").load(str(silver_weather_path))
        if silver_weather_path.exists()
        else None
    )

    dim_date = build_dim_date(silver_eq)
    dim_location = build_dim_location(silver_eq)
    dim_weather = build_dim_weather(spark, silver_wx)
    fact_earthquake = build_fact_earthquake(silver_eq, dim_location, dim_weather)

    outputs = {
        "dim_date": (dim_date, dim_date_path),
        "dim_location": (dim_location, dim_location_path),
        "dim_weather": (dim_weather, dim_weather_path),
        "fact_earthquake": (fact_earthquake, fact_earthquake_path),
    }

    counts: dict[str, int] = {}
    for name, (df, path) in outputs.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        df.write.format("delta").mode("overwrite").option(
            "overwriteSchema", "true"
        ).save(str(path))
        cnt = df.count()
        counts[name] = cnt
        LOGGER.info("Gold table %s: %d rows written to %s", name, cnt, path)

    return counts
