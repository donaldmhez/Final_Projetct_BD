
"""Generation de mesures meteorologiques simulees."""

import random

from datetime import datetime, timedelta, timezone

from common.stations import STATIONS


BASE_TEMPERATURES = {
    "LILLE": 5.0,
    "PARIS": 7.0,
    "LOME": 30.0,
    "TORONTO": 2.0,
}


def generate_measurements(observed_at):

    measurements = []

    for station in STATIONS:

        station_id = station["station_id"]

        measurement = {
            "station_id": station_id,

            "observed_at": observed_at.strftime(
                "%Y-%m-%dT%H:%M:%SZ"
            ),

            "interval_seconds": 900,

            "temperature": round(
                BASE_TEMPERATURES[station_id]
                + random.uniform(-3, 3),
                1,
            ),

            "humidity": round(
                random.uniform(50, 95),
                1,
            ),

            "wind_speed": round(
                random.uniform(0, 25),
                1,
            ),

            "precipitation": round(
                random.uniform(0, 2),
                2,
            ),

            "surface_pressure": round(
                random.uniform(1000, 1040),
                1,
            ),

            "source": "streaming",
        }

        measurements.append(measurement)

    return measurements


def simulation_batches():

    now = datetime.now(timezone.utc)

    observed_at = now.replace(
        minute=(now.minute // 15) * 15,
        second=0,
        microsecond=0,
    )

    while True:

        yield generate_measurements(observed_at)

        observed_at += timedelta(minutes=15)
