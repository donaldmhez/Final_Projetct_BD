
"""Transformation des donnees historiques Open-Meteo."""

import json
import logging

from common.stations import WEATHER_VARIABLES
from common.transform import get_station_id
from common.validation import (
    validate_measurement,
    ValidationError,
)


logger = logging.getLogger(__name__)


EXPECTED_HOURLY_UNITS = {
    "time": "iso8601",
    "temperature_2m": "°C",
    "relative_humidity_2m": "%",
    "wind_speed_10m": "km/h",
    "precipitation": "mm",
    "surface_pressure": "hPa",
}


def check_hourly_units(location):
    """Verifie les unites et le fuseau horaire."""

    units = location.get("hourly_units")

    if not isinstance(units, dict):
        raise ValidationError("Unites historiques manquantes")

    for field, expected in EXPECTED_HOURLY_UNITS.items():

        if units.get(field) != expected:
            raise ValidationError(
                f"Unite incorrecte : {field}"
            )

    if location.get("utc_offset_seconds") != 0:
        raise ValidationError("Fuseau horaire non UTC")


def transform_history(filepath):
    """Transforme un fichier JSON Lines historique."""

    measurements = []
    rejects = []
    seen_keys = set()

    with filepath.open("r", encoding="utf-8") as file:

        for index, line in enumerate(file):

            try:
                location = json.loads(line)

            except json.JSONDecodeError as error:

                rejects.append({
                    "raw_data": line,
                    "reason": str(error),
                })

                continue

            try:

                if not isinstance(location, dict):
                    raise ValidationError("Localisation invalide")

                station_id = get_station_id(location, index)

                check_hourly_units(location)

                hourly = location.get("hourly")

                if not isinstance(hourly, dict):
                    raise ValidationError(
                        "Donnees horaires manquantes"
                    )

                timestamps = hourly.get("time")

                if not isinstance(timestamps, list) or not timestamps:
                    raise ValidationError(
                        "Horodatages manquants ou invalides"
                    )

                for variable in WEATHER_VARIABLES:

                    values = hourly.get(variable)

                    if not isinstance(values, list):
                        raise ValidationError(
                            f"Tableau manquant : {variable}"
                        )

                    if len(values) != len(timestamps):
                        raise ValidationError(
                            f"Longueur incorrecte : {variable}"
                        )

            except ValidationError as error:

                rejects.append({
                    "raw_data": location,
                    "reason": str(error),
                })

                continue

            for position, timestamp in enumerate(timestamps):

                raw_measurement = {
                    "station_id": station_id,
                    "observed_at": timestamp,
                    "interval_seconds": 3600,
                    "temperature": hourly["temperature_2m"][position],
                    "humidity": hourly["relative_humidity_2m"][position],
                    "wind_speed": hourly["wind_speed_10m"][position],
                    "precipitation": hourly["precipitation"][position],
                    "surface_pressure": hourly["surface_pressure"][position],
                    "source": "batch",
                }

                try:

                    measurement = validate_measurement(
                        raw_measurement
                    )

                    key = (
                        measurement["station_id"],
                        measurement["observed_at"],
                        measurement["interval_seconds"],
                    )

                    if key in seen_keys:
                        raise ValidationError("Mesure dupliquee")

                    seen_keys.add(key)

                    measurements.append(measurement)

                except ValidationError as error:

                    rejects.append({
                        "raw_data": raw_measurement,
                        "reason": str(error),
                    })

    logger.info(
        "Transformation terminee | valides=%s | rejets=%s",
        len(measurements),
        len(rejects),
    )

    return measurements, rejects
