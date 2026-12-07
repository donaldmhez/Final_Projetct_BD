
"""Tests de validation des mesures meteorologiques."""

import pytest

from common.validation import (
    validate_measurement,
    normalize_timestamp,
    ValidationError,
)


def valid_measurement():
    """Retourne une mesure valide pour les tests."""

    return {
        "station_id": "LILLE",
        "observed_at": "2026-12-06T10:45",
        "interval_seconds": 900,
        "temperature": 4.5,
        "humidity": 92,
        "wind_speed": 4.7,
        "precipitation": 0.0,
        "surface_pressure": 1037.5,
        "source": "streaming",
    }


def test_valid_measurement():
    result = validate_measurement(valid_measurement())

    assert result["station_id"] == "LILLE"
    assert result["temperature"] == 4.5
    assert result["humidity"] == 92.0
    assert result["observed_at"] == "2026-12-06T10:45:00Z"


@pytest.mark.parametrize(
    "field, value",
    [
        ("station_id", "UNKNOWN"),
        ("observed_at", "invalid-date"),
        ("interval_seconds", 300),
        ("temperature", None),
        ("temperature", "abc"),
        ("temperature", float("nan")),
        ("temperature", float("inf")),
        ("humidity", 120),
        ("humidity", -10),
        ("wind_speed", -5),
        ("precipitation", -1),
        ("surface_pressure", 0),
        ("source", "unknown"),
        ("interval_seconds", 3600),
    ],
)
def test_invalid_measurement(field, value):
    data = valid_measurement()
    data[field] = value

    with pytest.raises(ValidationError):
        validate_measurement(data)


def test_timestamp_conversion():
    result = normalize_timestamp(
        "2026-12-06T11:45:00+01:00"
    )

    assert result == "2026-12-06T10:45:00Z"


def test_valid_batch_measurement():
    data = valid_measurement()
    data["source"] = "batch"
    data["interval_seconds"] = 3600

    result = validate_measurement(data)

    assert result["source"] == "batch"
    assert result["interval_seconds"] == 3600
