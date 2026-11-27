"""Unit tests for API ingestion, retry/backoff, and landing zone storage."""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
import requests

from src.ingest import request_with_retry, run_ingestion


def _make_response(status_code: int, payload: dict | None = None) -> MagicMock:
    resp = MagicMock()
    resp.status_code = status_code
    if payload is not None:
        resp.json.return_value = payload
    if status_code >= 400:
        resp.raise_for_status.side_effect = requests.HTTPError(
            f"HTTP {status_code}", response=resp
        )
    else:
        resp.raise_for_status.return_value = None
    return resp


def test_request_with_retry_recovers_from_transient_503():
    session = MagicMock(spec=requests.Session)
    session.get.side_effect = [
        _make_response(503),
        _make_response(200, {"ok": True}),
    ]

    with patch("src.ingest.time.sleep") as mock_sleep:
        result = request_with_retry(
            session=session,
            url="https://example.com/api",
            params={"q": 1},
            timeout=5,
            max_retries=2,
            backoff_factor=0.1,
        )

    assert result == {"ok": True}
    assert session.get.call_count == 2
    assert mock_sleep.call_count == 1


def test_request_with_retry_exhausts_and_raises():
    session = MagicMock(spec=requests.Session)
    session.get.side_effect = requests.Timeout("timed out")

    with patch("src.ingest.time.sleep"):
        with pytest.raises(requests.Timeout):
            request_with_retry(
                session=session,
                url="https://example.com/api",
                params={},
                timeout=1,
                max_retries=2,
                backoff_factor=0.1,
            )

    assert session.get.call_count == 3


def test_run_ingestion_persists_raw_json_envelopes(tmp_path: Path):
    usgs_sample = {
        "type": "FeatureCollection",
        "features": [
            {
                "type": "Feature",
                "id": "test_eq_1",
                "properties": {"mag": 4.2, "place": "Test Ridge, CA", "time": 1798448400000, "updated": 1798452000000},
                "geometry": {"type": "Point", "coordinates": [-120.5, 36.5, 10.0]},
            }
        ],
    }
    weather_sample = {
        "latitude": 36.5,
        "longitude": -120.5,
        "current": {
            "time": "2026-12-28T12:00",
            "temperature_2m": 15.0,
            "relative_humidity_2m": 50,
            "apparent_temperature": 14.0,
            "precipitation": 0.0,
            "weather_code": 0,
            "wind_speed_10m": 10.0,
            "wind_direction_10m": 180,
            "surface_pressure": 1013.0,
        },
    }

    with patch("src.ingest.requests.Session") as mock_session_cls:
        session_inst = mock_session_cls.return_value.__enter__.return_value
        session_inst.get.side_effect = [
            _make_response(200, usgs_sample),
            _make_response(200, weather_sample),
        ]

        usgs_dir = tmp_path / "usgs"
        wx_dir = tmp_path / "open_meteo"
        usgs_path, wx_path = run_ingestion(
            days_back=1,
            min_magnitude=2.0,
            limit=10,
            max_weather_calls=5,
            usgs_dir=usgs_dir,
            weather_dir=wx_dir,
        )

    assert usgs_path.exists()
    assert wx_path.exists()

    usgs_saved = json.loads(usgs_path.read_text(encoding="utf-8"))
    wx_saved = json.loads(wx_path.read_text(encoding="utf-8"))

    assert usgs_saved["source"] == "usgs_fdsn_geojson"
    assert len(usgs_saved["payload"]["features"]) == 1
    assert wx_saved["source"] == "open_meteo_current_weather"
    assert wx_saved["record_count"] == 1
    assert "not historical weather" in wx_saved["observation_note"]
