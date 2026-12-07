
"""Tests automatises du mode simulation."""

from datetime import datetime, timedelta, timezone

from common.validation import validate_measurement

from streaming.simulation import (
    generate_measurements,
    simulation_batches,
)


def test_four_stations():

    observed_at = datetime(
        2026, 12, 6, 12, 0,
        tzinfo=timezone.utc,
    )

    measurements = generate_measurements(
        observed_at
    )

    assert len(measurements) == 4

    assert {
        measurement["station_id"]
        for measurement in measurements
    } == {
        "LILLE",
        "PARIS",
        "LOME",
        "TORONTO",
    }


def test_simulated_measurements_are_valid():

    observed_at = datetime(
        2026, 12, 6, 12, 0,
        tzinfo=timezone.utc,
    )

    measurements = generate_measurements(
        observed_at
    )

    for measurement in measurements:

        validated = validate_measurement(
            measurement
        )

        assert validated["source"] == "streaming"

        assert validated["interval_seconds"] == 900

        assert validated["observed_at"] == (
            "2026-12-06T12:00:00Z"
        )


def test_simulation_time_progression():

    batches = simulation_batches()

    first_batch = next(batches)

    second_batch = next(batches)

    first_time = datetime.fromisoformat(
        first_batch[0]["observed_at"]
    )

    second_time = datetime.fromisoformat(
        second_batch[0]["observed_at"]
    )

    assert second_time - first_time == (
        timedelta(minutes=15)
    )


def test_same_timestamp_for_all_stations():

    batch = next(simulation_batches())

    timestamps = {
        measurement["observed_at"]
        for measurement in batch
    }

    assert len(timestamps) == 1
