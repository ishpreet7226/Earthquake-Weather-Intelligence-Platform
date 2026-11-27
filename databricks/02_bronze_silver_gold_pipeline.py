# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Medallion Pipeline: Bronze -> Silver -> Gold (Delta Lake)
# MAGIC
# MAGIC Implements the full Databricks Lakehouse pipeline:
# MAGIC 1. **Bronze:** Preserves raw USGS & Open-Meteo JSON payloads with ingestion metadata.
# MAGIC 2. **Silver:** Flattens nested JSON, validates coordinates/magnitude/depth,
# MAGIC    quarantines invalid records, and deduplicates by USGS `event_id` keeping
# MAGIC    the latest `updated` version.
# MAGIC 3. **Gold:** Builds the Star Schema (`FactEarthquake`, `DimDate`, `DimLocation`, `DimWeather`)
# MAGIC    as Delta tables.

# COMMAND ----------

dbutils.widgets.text("catalog_schema", "earthquake_weather", "Target Database / Schema")
dbutils.widgets.text(
    "landing_base_path",
    "/dbfs/FileStore/earthquake_weather/landing_zone",
    "Landing Zone Base Path",
)
dbutils.widgets.text(
    "delta_base_path",
    "/dbfs/FileStore/earthquake_weather/delta",
    "Delta Lake Base Path",
)

catalog_schema = dbutils.widgets.get("catalog_schema")
landing_base_path = dbutils.widgets.get("landing_base_path")
delta_base_path = dbutils.widgets.get("delta_base_path")

spark.sql(f"CREATE DATABASE IF NOT EXISTS {catalog_schema}")
spark.sql(f"USE {catalog_schema}")

# COMMAND ----------

import json
from pathlib import Path
from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# MAGIC %md
# MAGIC ## 1. Bronze Layer

# COMMAND ----------

usgs_files = sorted(Path(landing_base_path, "usgs").glob("*.json"))
weather_files = sorted(Path(landing_base_path, "open_meteo").glob("*.json"))

bronze_eq_rows = []
for fpath in usgs_files:
    env = json.loads(fpath.read_text(encoding="utf-8"))
    for feat in (env.get("payload") or {}).get("features", []):
        bronze_eq_rows.append(
            (
                str(env.get("source", "usgs_fdsn_geojson")),
                str(env.get("batch_id", fpath.stem)),
                str(env.get("ingestion_timestamp", "")),
                fpath.name,
                feat.get("id"),
                json.dumps(feat),
            )
        )

bronze_eq_schema = StructType(
    [
        StructField("source", StringType(), False),
        StructField("batch_id", StringType(), False),
        StructField("ingestion_timestamp", StringType(), False),
        StructField("source_file", StringType(), False),
        StructField("event_id", StringType(), True),
        StructField("raw_feature_json", StringType(), False),
    ]
)

bronze_eq_df = spark.createDataFrame(bronze_eq_rows, schema=bronze_eq_schema).withColumn(
    "bronze_loaded_at_utc", F.current_timestamp()
)
bronze_eq_df.write.format("delta").mode("overwrite").option(
    "overwriteSchema", "true"
).save(f"{delta_base_path}/bronze/earthquakes")

bronze_wx_rows = []
for fpath in weather_files:
    env = json.loads(fpath.read_text(encoding="utf-8"))
    for rec in env.get("records", []):
        bronze_wx_rows.append(
            (
                str(env.get("source", "open_meteo_current_weather")),
                str(env.get("batch_id", fpath.stem)),
                str(env.get("ingestion_timestamp", "")),
                fpath.name,
                rec.get("event_id"),
                rec.get("observation_note", env.get("observation_note", "")),
                json.dumps(rec),
            )
        )

bronze_wx_schema = StructType(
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

bronze_wx_df = spark.createDataFrame(bronze_wx_rows, schema=bronze_wx_schema).withColumn(
    "bronze_loaded_at_utc", F.current_timestamp()
)
bronze_wx_df.write.format("delta").mode("overwrite").option(
    "overwriteSchema", "true"
).save(f"{delta_base_path}/bronze/weather")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Silver Layer (Flatten, Validate, Quarantine, Deduplicate)

# COMMAND ----------

usgs_feature_schema = StructType(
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

bronze_eq_loaded = spark.read.format("delta").load(f"{delta_base_path}/bronze/earthquakes")
parsed_eq = bronze_eq_loaded.withColumn(
    "feature", F.from_json(F.col("raw_feature_json"), usgs_feature_schema)
)

flat_eq = parsed_eq.select(
    F.coalesce(F.col("feature.id"), F.col("event_id")).alias("event_id"),
    F.col("source"),
    F.col("batch_id"),
    F.col("ingestion_timestamp"),
    F.col("feature.properties.mag").alias("magnitude"),
    F.coalesce(F.col("feature.properties.magType"), F.lit("unknown")).alias("mag_type"),
    F.coalesce(F.col("feature.properties.place"), F.lit("Unknown Location")).alias("place"),
    (F.col("feature.properties.time") / 1000.0).cast("timestamp").alias("event_timestamp_utc"),
    (F.col("feature.properties.updated") / 1000.0).cast("timestamp").alias("updated_timestamp_utc"),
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
    F.col("feature.properties.url").alias("event_url"),
)

reasons = F.array_compact(
    F.array(
        F.when(F.col("event_id").isNull(), F.lit("missing_event_id")),
        F.when(~F.col("latitude").between(-90.0, 90.0) | F.col("latitude").isNull(), F.lit("invalid_latitude")),
        F.when(~F.col("longitude").between(-180.0, 180.0) | F.col("longitude").isNull(), F.lit("invalid_longitude")),
        F.when(~F.col("magnitude").between(-2.0, 10.0) | F.col("magnitude").isNull(), F.lit("invalid_magnitude")),
        F.when(~F.col("depth_km").between(-10.0, 1000.0) | F.col("depth_km").isNull(), F.lit("invalid_depth")),
        F.when(F.col("event_timestamp_utc").isNull(), F.lit("missing_event_timestamp")),
    )
)

flagged_eq = flat_eq.withColumn("quarantine_reasons", reasons)
quarantined_eq = flagged_eq.filter(F.size("quarantine_reasons") > 0).withColumn(
    "quarantine_reason", F.concat_ws(";", "quarantine_reasons")
).drop("quarantine_reasons")

dedup_win = Window.partitionBy("event_id").orderBy(
    F.col("updated_timestamp_utc").desc_nulls_last(),
    F.col("ingestion_timestamp").desc_nulls_last(),
)
silver_eq = (
    flagged_eq.filter(F.size("quarantine_reasons") == 0)
    .drop("quarantine_reasons")
    .withColumn("_rn", F.row_number().over(dedup_win))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
    .withColumn("silver_processed_at_utc", F.current_timestamp())
)

silver_eq.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
    f"{delta_base_path}/silver/earthquakes"
)
quarantined_eq.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
    f"{delta_base_path}/silver/earthquakes_quarantine"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Gold Layer (Star Schema: FactEarthquake, DimDate, DimLocation, DimWeather)

# COMMAND ----------

dim_date = (
    silver_eq.select(F.to_date("event_timestamp_utc").alias("full_date"))
    .distinct()
    .select(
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
)

dim_location = (
    silver_eq.select(
        F.round("latitude", 4).alias("latitude"),
        F.round("longitude", 4).alias("longitude"),
        F.col("place"),
    )
    .distinct()
    .select(
        F.sha2(
            F.concat_ws("|", F.col("latitude").cast("string"), F.col("longitude").cast("string"), F.col("place")),
            256,
        ).alias("location_key"),
        F.col("latitude"),
        F.col("longitude"),
        F.col("place"),
        F.when(F.col("place").contains(","), F.trim(F.element_at(F.split("place", ","), -1)))
        .otherwise(F.col("place"))
        .alias("region"),
        F.when(F.col("latitude") >= 0, "N").otherwise("S").alias("hemisphere_ns"),
        F.when(F.col("longitude") >= 0, "E").otherwise("W").alias("hemisphere_ew"),
    )
)

dim_date.write.format("delta").mode("overwrite").save(f"{delta_base_path}/gold/dim_date")
dim_location.write.format("delta").mode("overwrite").save(f"{delta_base_path}/gold/dim_location")

fact_earthquake = (
    silver_eq.withColumn("date_key", F.date_format("event_timestamp_utc", "yyyyMMdd").cast("int"))
    .withColumn("lat_round", F.round("latitude", 4))
    .withColumn("lon_round", F.round("longitude", 4))
    .join(
        dim_location.select(
            "location_key",
            F.col("latitude").alias("loc_lat"),
            F.col("longitude").alias("loc_lon"),
            F.col("place").alias("loc_place"),
        ),
        (F.col("lat_round") == F.col("loc_lat"))
        & (F.col("lon_round") == F.col("loc_lon"))
        & (F.col("place") == F.col("loc_place")),
        "left",
    )
    .select(
        F.sha2(F.col("event_id"), 256).alias("earthquake_key"),
        F.col("event_id"),
        F.col("date_key"),
        F.col("location_key"),
        F.col("magnitude"),
        F.col("mag_type"),
        F.col("depth_km"),
        F.col("significance"),
        F.col("felt_reports"),
        F.col("tsunami_flag"),
        F.col("alert_level"),
        F.col("status"),
        F.col("event_timestamp_utc"),
        F.col("updated_timestamp_utc"),
        F.current_timestamp().alias("gold_loaded_at_utc"),
    )
)

fact_earthquake.write.format("delta").mode("overwrite").save(f"{delta_base_path}/gold/fact_earthquake")

# Register Delta tables in Hive/Unity Catalog metastore
for tbl, subpath in [
    ("dim_date", "gold/dim_date"),
    ("dim_location", "gold/dim_location"),
    ("fact_earthquake", "gold/fact_earthquake"),
]:
    spark.sql(f"CREATE TABLE IF NOT EXISTS {tbl} USING DELTA LOCATION '{delta_base_path}/{subpath}'")

display(fact_earthquake.limit(20))
