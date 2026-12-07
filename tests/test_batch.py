
"""Tests automatises de la transformation Batch."""

import json

import pytest

from batch.transform import transform_history


@pytest.fixture
def historical_payload():

    return {
        "location_id": 0,
        "utc_offset_seconds": 0,

        "hourly_units": {
            "time": "iso8601",
            "temperature_2m": "°C",
            "relative_humidity_2m": "%",
            "wind_speed_10m": "km/h",
            "precipitation": "mm",
            "surface_pressure": "hPa",
        },

        "hourly": {
            "time": [
                "2026-11-01T00:00",
                "2026-11-01T01:00",
            ],
            "temperature_2m": [10.5, 11.2],
            "relative_humidity_2m": [80, 82],
            "wind_speed_10m": [12.0, 14.0],
            "precipitation": [0.0, 0.2],
            "surface_pressure": [1015.0, 1016.0],
        },
    }


def write_history(tmp_path, payload):

    filepath = tmp_path / "history.jsonl"

    filepath.write_text(
        json.dumps(
            payload,
            ensure_ascii=False,
        ) + "\n",
        encoding="utf-8",
    )

    return filepath


def test_valid_history(
    tmp_path,
    historical_payload,
):

    filepath = write_history(
        tmp_path,
        historical_payload,
    )

    measurements, rejects = transform_history(
        filepath
    )

    assert len(measurements) == 2

    assert len(rejects) == 0

    assert measurements[0]["station_id"] == "LILLE"

    assert measurements[0]["source"] == "batch"

    assert measurements[0]["interval_seconds"] == 3600

    assert measurements[0]["observed_at"] == (
        "2026-11-01T00:00:00Z"
    )


def test_missing_temperature(
    tmp_path,
    historical_payload,
):

    historical_payload["hourly"][
        "temperature_2m"
    ][0] = None

    filepath = write_history(
        tmp_path,
        historical_payload,
    )

    measurements, rejects = transform_history(
        filepath
    )

    assert len(measurements) == 1

    assert len(rejects) == 1


def test_invalid_humidity(
    tmp_path,
    historical_payload,
):

    historical_payload["hourly"][
        "relative_humidity_2m"
    ][0] = 120

    filepath = write_history(
        tmp_path,
        historical_payload,
    )

    measurements, rejects = transform_history(
        filepath
    )

    assert len(measurements) == 1

    assert len(rejects) == 1


def test_duplicate_measurement(
    tmp_path,
    historical_payload,
):

    historical_payload["hourly"][
        "time"
    ][1] = "2026-11-01T00:00"

    filepath = write_history(
        tmp_path,
        historical_payload,
    )

    measurements, rejects = transform_history(
        filepath
    )

    assert len(measurements) == 1

    assert len(rejects) == 1
