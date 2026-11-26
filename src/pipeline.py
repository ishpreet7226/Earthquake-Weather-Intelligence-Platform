"""End-to-end local Medallion pipeline runner (Landing -> Bronze -> Silver -> Gold)."""

from __future__ import annotations

import argparse
import logging

from src.bronze import run_bronze_layer
from src.config import SAMPLE_DATA_DIR, USGS_LANDING_DIR, WEATHER_LANDING_DIR
from src.gold import run_gold_layer
from src.ingest import configure_logging, run_ingestion
from src.silver import run_silver_layer
from src.spark_session import get_spark_session

LOGGER = logging.getLogger("earthquake_weather.pipeline")


def run_pipeline(
    use_sample: bool = False,
    skip_ingest: bool = False,
    days_back: int = 7,
    min_magnitude: float = 2.5,
    limit: int = 100,
    max_weather_calls: int = 50,
) -> dict[str, dict[str, int]]:
    """Run the full Bronze -> Silver -> Gold pipeline."""
    if use_sample:
        usgs_dir = SAMPLE_DATA_DIR
        weather_dir = SAMPLE_DATA_DIR
        # Only pass matching files when sample dir holds both
        LOGGER.info("Running pipeline in SAMPLE mode from %s", SAMPLE_DATA_DIR)
    else:
        if not skip_ingest:
            run_ingestion(
                days_back=days_back,
                min_magnitude=min_magnitude,
                limit=limit,
                max_weather_calls=max_weather_calls,
            )
        usgs_dir = USGS_LANDING_DIR
        weather_dir = WEATHER_LANDING_DIR

    spark = get_spark_session()
    try:
        if use_sample:
            from src.bronze import build_bronze_earthquakes, build_bronze_weather
            from src.config import BRONZE_EARTHQUAKES_PATH, BRONZE_WEATHER_PATH

            # Load only the respective sample files
            eq_sample = SAMPLE_DATA_DIR / "earthquakes_sample.json"
            wx_sample = SAMPLE_DATA_DIR / "weather_sample.json"
            # Create temporary isolated dirs or filter by filename?
            # Even simpler: copy or use _extract helpers directly if needed,
            # or store samples in landing_zone/sample/usgs & open_meteo.
            # Let's handle sample files cleanly via a dedicated helper:
            import tempfile
            import shutil

            with tempfile.TemporaryDirectory() as tmpdir:
                tmp_usgs = Path(tmpdir) / "usgs"
                tmp_wx = Path(tmpdir) / "open_meteo"
                tmp_usgs.mkdir()
                tmp_wx.mkdir()
                shutil.copy2(eq_sample, tmp_usgs / eq_sample.name)
                shutil.copy2(wx_sample, tmp_wx / wx_sample.name)
                bronze_counts = {
                    "bronze_earthquakes": build_bronze_earthquakes(
                        spark, landing_dir=tmp_usgs, output_path=BRONZE_EARTHQUAKES_PATH
                    ),
                    "bronze_weather": build_bronze_weather(
                        spark, landing_dir=tmp_wx, output_path=BRONZE_WEATHER_PATH
                    ),
                }
        else:
            bronze_counts = run_bronze_layer(
                spark,
                usgs_landing_dir=usgs_dir,
                weather_landing_dir=weather_dir,
            )

        silver_counts = run_silver_layer(spark)
        gold_counts = run_gold_layer(spark)

        summary = {
            "bronze": bronze_counts,
            "silver": silver_counts,
            "gold": gold_counts,
        }
        LOGGER.info("Pipeline completed successfully: %s", summary)
        return summary
    finally:
        spark.stop()


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run the Earthquake & Weather Intelligence Medallion pipeline."
    )
    parser.add_argument(
        "--sample",
        action="store_true",
        help="Run pipeline using bundled sample data in landing_zone/sample/.",
    )
    parser.add_argument(
        "--skip-ingest",
        action="store_true",
        help="Skip live API ingestion and process existing landing_zone/ files.",
    )
    parser.add_argument("--days-back", type=int, default=7)
    parser.add_argument("--min-magnitude", type=float, default=2.5)
    parser.add_argument("--limit", type=int, default=100)
    parser.add_argument("--max-weather-calls", type=int, default=50)
    return parser.parse_args()


if __name__ == "__main__":
    from pathlib import Path

    configure_logging()
    args = parse_args()
    run_pipeline(
        use_sample=args.sample,
        skip_ingest=args.skip_ingest,
        days_back=args.days_back,
        min_magnitude=args.min_magnitude,
        limit=args.limit,
        max_weather_calls=args.max_weather_calls,
    )
