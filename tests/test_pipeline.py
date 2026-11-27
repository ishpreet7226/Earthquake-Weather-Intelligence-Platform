"""Integration tests for Bronze, Silver, and Gold PySpark + Delta Lake layers."""

from __future__ import annotations

import json
import shutil
from pathlib import Path

import pytest

from src.bronze import build_bronze_earthquakes, build_bronze_weather
from src.config import SAMPLE_DATA_DIR
from src.gold import run_gold_layer
from src.silver import run_silver_layer
from src.spark_session import get_spark_session


@pytest.fixture(scope="module")
def spark():
    session = get_spark_session("EarthquakeWeatherTests")
    yield session
    session.stop()


def test_medallion_pipeline_dedup_quarantine_and_star_schema(spark, tmp_path: Path):
    usgs_dir = tmp_path / "landing" / "usgs"
    wx_dir = tmp_path / "landing" / "open_meteo"
    usgs_dir.mkdir(parents=True)
    wx_dir.mkdir(parents=True)

    # Copy sample data and inject one invalid record to test quarantine routing
    eq_data = json.loads(
        (SAMPLE_DATA_DIR / "earthquakes_sample.json").read_text(encoding="utf-8")
    )
    eq_data["payload"]["features"].append(
        {
            "type": "Feature",
            "id": "invalid_eq_99",
            "properties": {
                "mag": 99.9,
                "place": "Invalid Coordinate Zone",
                "time": 1798448400000,
                "updated": 1798452000000,
            },
            "geometry": {"type": "Point", "coordinates": [250.0, 120.0, 10.0]},
        }
    )
    (usgs_dir / "earthquakes_test.json").write_text(
        json.dumps(eq_data), encoding="utf-8"
    )
    shutil.copy2(
        SAMPLE_DATA_DIR / "weather_sample.json", wx_dir / "weather_test.json"
    )

    delta_dir = tmp_path / "delta"
    b_eq = delta_dir / "bronze" / "earthquakes"
    b_wx = delta_dir / "bronze" / "weather"
    s_eq = delta_dir / "silver" / "earthquakes"
    s_q = delta_dir / "silver" / "earthquakes_quarantine"
    s_wx = delta_dir / "silver" / "weather"
    g_date = delta_dir / "gold" / "dim_date"
    g_loc = delta_dir / "gold" / "dim_location"
    g_wx = delta_dir / "gold" / "dim_weather"
    g_fact = delta_dir / "gold" / "fact_earthquake"

    # Bronze
    assert build_bronze_earthquakes(spark, landing_dir=usgs_dir, output_path=b_eq) == 7
    assert build_bronze_weather(spark, landing_dir=wx_dir, output_path=b_wx) == 5

    # Silver
    silver_counts = run_silver_layer(
        spark,
        bronze_earthquakes_path=b_eq,
        bronze_weather_path=b_wx,
        silver_earthquakes_path=s_eq,
        silver_quarantine_path=s_q,
        silver_weather_path=s_wx,
    )
    # 7 raw -> 1 quarantined, 6 valid -> 1 duplicate (us7000sample1) -> 5 deduped
    assert silver_counts["silver_earthquakes"] == 5
    assert silver_counts["silver_earthquakes_quarantine"] == 1
    assert silver_counts["silver_weather"] == 5

    # Verify latest updated version of us7000sample1 (mag 5.6, not 5.4) was kept
    silver_df = spark.read.format("delta").load(str(s_eq))
    kept = silver_df.filter("event_id = 'us7000sample1'").collect()[0]
    assert kept["magnitude"] == pytest.approx(5.6)

    # Verify quarantine reason
    q_df = spark.read.format("delta").load(str(s_q))
    q_row = q_df.collect()[0]
    assert q_row["event_id"] == "invalid_eq_99"
    assert "invalid_latitude" in q_row["quarantine_reason"]
    assert "invalid_magnitude" in q_row["quarantine_reason"]

    # Gold
    gold_counts = run_gold_layer(
        spark,
        silver_earthquakes_path=s_eq,
        silver_weather_path=s_wx,
        dim_date_path=g_date,
        dim_location_path=g_loc,
        dim_weather_path=g_wx,
        fact_earthquake_path=g_fact,
    )
    assert gold_counts["fact_earthquake"] == 5
    assert gold_counts["dim_location"] == 5
    assert gold_counts["dim_weather"] == 6  # 5 snapshots + UNKNOWN sentinel

    fact_df = spark.read.format("delta").load(str(g_fact))
    assert fact_df.filter("location_key IS NULL OR date_key IS NULL").count() == 0
    assert fact_df.filter("weather_key = 'UNKNOWN'").count() == 0
